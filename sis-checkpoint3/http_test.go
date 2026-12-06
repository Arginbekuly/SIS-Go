package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const testWait = 3 * time.Second

func testManager(t *testing.T, workers, capacity int, timeout time.Duration, processor taskProcessor) *TaskManager {
	t.Helper()
	manager, err := newTaskManager(workers, capacity, timeout, processor)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		manager.cancel()
		manager.Stop()
	})
	return manager
}

func request(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(body)))
	return response
}

func expectTask(t *testing.T, response *httptest.ResponseRecorder, status int) taskResponse {
	t.Helper()
	if response.Code != status || response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("response = %d %v %s, want JSON with status %d", response.Code, response.Header(), response.Body, status)
	}
	var task taskResponse
	if err := json.Unmarshal(response.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	return task
}

func expectError(t *testing.T, response *httptest.ResponseRecorder, status int, message string) {
	t.Helper()
	payload := expectTask(t, response, status)
	if payload.Error != message || payload.ID != "" || payload.Result != nil {
		t.Fatalf("response = %+v, want error %q", payload, message)
	}
}

func awaitSignal(t *testing.T, ready <-chan struct{}) {
	t.Helper()
	select {
	case <-ready:
	case <-time.After(testWait):
		t.Fatal("timed out waiting for signal")
	}
}

func TestTaskHTTPFlowAndFullQueue(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	manager := testManager(t, 1, 1, time.Minute, func(ctx context.Context, text string) (TaskResult, error) {
		if text == "Hello Go world" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return TaskResult{}, ctx.Err()
			}
		}
		return analyzeText(ctx, text)
	})
	releaseWorker := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseWorker)
	handler := newHandler(manager)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	create := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"Hello Go world"}`)).WithContext(ctx)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, create)
	task := expectTask(t, response, http.StatusAccepted)
	path := "/tasks/" + task.ID
	if task.ID == "" || task.Status != Queued || task.Result != nil || response.Header().Get("Location") != path {
		t.Fatalf("unexpected accepted task: %+v", task)
	}
	cancel()
	awaitSignal(t, started)

	active := expectTask(t, request(handler, http.MethodGet, path, ""), http.StatusOK)
	if active.ID != task.ID || active.Status != Processing || active.Result != nil {
		t.Fatalf("unexpected active task: %+v", active)
	}
	queued := expectTask(t, request(handler, http.MethodPost, "/tasks", `{"text":"second"}`), http.StatusAccepted)
	if queued.ID == task.ID || queued.Status != Queued {
		t.Fatalf("unexpected queued task: %+v", queued)
	}
	expectError(t, request(handler, http.MethodPost, "/tasks", `{"text":"third"}`), http.StatusServiceUnavailable, ErrQueueFull.Error())
	manager.mu.Lock()
	taskCount := len(manager.tasks)
	manager.mu.Unlock()
	if taskCount != 2 {
		t.Fatalf("stored %d tasks, want 2 accepted tasks", taskCount)
	}

	releaseWorker()
	manager.Stop()
	completed := expectTask(t, request(handler, http.MethodGet, path, ""), http.StatusOK)
	want := TaskResult{WordCount: 3, RuneCount: 14, SpaceCount: 2}
	if completed.ID != task.ID || completed.Status != Completed || completed.Result == nil || *completed.Result != want || completed.Error != "" {
		t.Fatalf("unexpected completed task: %+v, want result %+v", completed, want)
	}
}

func TestHTTPValidationAndRouting(t *testing.T) {
	handler := newHandler(testManager(t, 1, 1, time.Second, analyzeText))
	for _, body := range []string{`{"text":`, `{"text":42}`, `{"txt":"hello"}`, `{"text":"first"} {}`, `[]`} {
		expectError(t, request(handler, http.MethodPost, "/tasks", body), http.StatusBadRequest, "expected a single JSON object with a text string")
	}
	for _, body := range []string{`{}`, `{"text":"  \t"}`} {
		expectError(t, request(handler, http.MethodPost, "/tasks", body), http.StatusBadRequest, ErrEmptyText.Error())
	}
	largeBody := `{"text":"` + strings.Repeat("a", maxTaskBody) + `"}`
	expectError(t, request(handler, http.MethodPost, "/tasks", largeBody), http.StatusRequestEntityTooLarge, "request body exceeds 1 MiB")
	expectError(t, request(handler, http.MethodGet, "/tasks/missing", ""), http.StatusNotFound, ErrTaskNotFound.Error())
	response := request(handler, http.MethodPut, "/tasks", "")
	if response.Code != http.StatusMethodNotAllowed || response.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("unexpected method response: %d %v", response.Code, response.Header())
	}
}

func TestConcurrentHTTPRequests(t *testing.T) {
	const count = 16
	manager := testManager(t, 2, count, time.Second, analyzeText)
	handler := newHandler(manager)
	var wg sync.WaitGroup
	ids := make(chan string, count)
	start := make(chan struct{})
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			create := request(handler, http.MethodPost, "/tasks", `{"text":"parallel request"}`)
			if create.Code != http.StatusAccepted {
				t.Errorf("POST = %d %s", create.Code, create.Body)
				return
			}
			var task taskResponse
			if err := json.Unmarshal(create.Body.Bytes(), &task); err != nil || task.ID == "" || task.Status != Queued {
				t.Errorf("invalid POST response %s: %v", create.Body, err)
				return
			}
			ids <- task.ID
			get := request(handler, http.MethodGet, "/tasks/"+task.ID, "")
			var retrieved taskResponse
			err := json.Unmarshal(get.Body.Bytes(), &retrieved)
			if get.Code != http.StatusOK || err != nil || retrieved.ID != task.ID {
				t.Errorf("GET = %d %s, want task %s", get.Code, get.Body, task.ID)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(ids)
	manager.Stop()
	seen := make(map[string]bool)
	for id := range ids {
		if seen[id] {
			t.Errorf("duplicate task ID %q", id)
		}
		seen[id] = true
		task := expectTask(t, request(handler, http.MethodGet, "/tasks/"+id, ""), http.StatusOK)
		if task.Status != Completed || task.Result == nil || task.Result.WordCount != 2 {
			t.Errorf("task %s did not complete with the expected result: %+v", id, task)
		}
	}
	if len(seen) != count {
		t.Errorf("got %d distinct IDs, want %d", len(seen), count)
	}
}

func TestCanceledHTTPSubmission(t *testing.T) {
	manager := testManager(t, 1, 1, time.Second, analyzeText)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"canceled"}`)).WithContext(ctx)
	response := httptest.NewRecorder()
	newHandler(manager).ServeHTTP(response, req)
	expectError(t, response, http.StatusRequestTimeout, context.Canceled.Error())
	if _, err := manager.GetTask("task-1"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("canceled submission created a task: %v", err)
	}
}

func TestProcessingTimeout(t *testing.T) {
	manager := testManager(t, 1, 1, 20*time.Millisecond, func(ctx context.Context, _ string) (TaskResult, error) {
		<-ctx.Done()
		return TaskResult{WordCount: 1}, nil
	})
	handler := newHandler(manager)
	task := expectTask(t, request(handler, http.MethodPost, "/tasks", `{"text":"slow"}`), http.StatusAccepted)
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	if err := manager.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	failed := expectTask(t, request(handler, http.MethodGet, "/tasks/"+task.ID, ""), http.StatusOK)
	if failed.Status != Failed || failed.Result != nil || failed.Error != context.DeadlineExceeded.Error() {
		t.Fatalf("unexpected timed-out task: %+v", failed)
	}
}

func TestGracefulShutdown(t *testing.T) {
	started := make(chan struct{})
	releaseWorker := make(chan struct{})
	manager := testManager(t, 1, 1, time.Minute, func(ctx context.Context, text string) (TaskResult, error) {
		if text == "first" {
			close(started)
			select {
			case <-releaseWorker:
			case <-ctx.Done():
				return TaskResult{}, ctx.Err()
			}
		}
		return analyzeText(ctx, text)
	})
	unblockWorker := sync.OnceFunc(func() { close(releaseWorker) })
	t.Cleanup(unblockWorker)
	handler := newHandler(manager)
	first := expectTask(t, request(handler, http.MethodPost, "/tasks", `{"text":"first"}`), http.StatusAccepted)
	awaitSignal(t, started)
	second := expectTask(t, request(handler, http.MethodPost, "/tasks", `{"text":"second"}`), http.StatusAccepted)

	requestStarted := make(chan struct{})
	releaseRequest := make(chan struct{})
	unblockRequest := sync.OnceFunc(func() { close(releaseRequest) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		<-releaseRequest
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(unblockRequest)
	shuttingDown := make(chan struct{})
	server.Config.RegisterOnShutdown(func() { close(shuttingDown) })

	responseCode := make(chan int, 1)
	go func() {
		response, err := server.Client().Get(server.URL + "/tasks/" + first.ID)
		if err != nil {
			responseCode <- 0
			return
		}
		defer response.Body.Close()
		responseCode <- response.StatusCode
	}()
	awaitSignal(t, requestStarted)
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	shutdownResult := make(chan error, 1)
	go func() { shutdownResult <- shutdown(ctx, server.Config, manager) }()
	awaitSignal(t, shuttingDown)

	expectError(t, request(handler, http.MethodPost, "/tasks", `{"text":"new task"}`), http.StatusServiceUnavailable, ErrManagerStopped.Error())
	select {
	case err := <-shutdownResult:
		t.Fatalf("shutdown returned before in-flight work completed: %v", err)
	default:
	}
	unblockRequest()
	select {
	case status := <-responseCode:
		if status != http.StatusOK {
			t.Errorf("in-flight request returned status %d, want 200", status)
		}
	case <-ctx.Done():
		t.Fatal("in-flight request did not finish")
	}
	unblockWorker()
	select {
	case err := <-shutdownResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("shutdown did not finish")
	}
	awaitSignal(t, manager.done)
	for _, id := range []string{first.ID, second.ID} {
		task, err := manager.GetTask(id)
		if err != nil || task.State != Completed {
			t.Errorf("task did not finish during shutdown: %+v, %v", task, err)
		}
	}
}

func TestShutdownTimeoutCancelsProcessing(t *testing.T) {
	started := make(chan struct{})
	manager := testManager(t, 1, 1, time.Minute, func(ctx context.Context, text string) (TaskResult, error) {
		if text != "first" {
			return TaskResult{}, errors.New("queued task ran after forced shutdown")
		}
		close(started)
		<-ctx.Done()
		return TaskResult{}, ctx.Err()
	})
	handler := newHandler(manager)
	first := expectTask(t, request(handler, http.MethodPost, "/tasks", `{"text":"first"}`), http.StatusAccepted)
	awaitSignal(t, started)
	second := expectTask(t, request(handler, http.MethodPost, "/tasks", `{"text":"second"}`), http.StatusAccepted)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := shutdown(ctx, &http.Server{}, manager); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v, want deadline exceeded", err)
	}
	awaitSignal(t, manager.done)
	for _, id := range []string{first.ID, second.ID} {
		task := expectTask(t, request(handler, http.MethodGet, "/tasks/"+id, ""), http.StatusOK)
		if task.Status != Failed || task.Error != context.Canceled.Error() || task.Result != nil {
			t.Errorf("unexpected canceled task: %+v", task)
		}
	}
}
