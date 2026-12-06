package main

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func newTestManager(t *testing.T, workers, capacity int) *TaskManager {
	t.Helper()
	manager, err := NewTaskManager(workers, capacity)
	if err != nil {
		t.Fatalf("NewTaskManager() error = %v", err)
	}
	t.Cleanup(manager.Stop)
	return manager
}

func waitForState(t *testing.T, manager *TaskManager, id, state string) Task {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		task, err := manager.GetTask(id)
		if err != nil {
			t.Fatalf("GetTask() error = %v", err)
		}
		if task.State == state {
			return task
		}
		select {
		case <-deadline:
			t.Fatalf("task %s did not reach state %s; current state: %s", id, state, task.State)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestCreateTaskAndValidation(t *testing.T) {
	manager := newTestManager(t, 2, 2)
	if _, err := manager.CreateTask("  "); !errors.Is(err, ErrEmptyText) {
		t.Fatalf("expected ErrEmptyText, got %v", err)
	}
	id, err := manager.CreateTask("Hello Go")
	if err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	task, err := manager.GetTask(id)
	if err != nil {
		t.Fatalf("GetTask() error = %v", err)
	}
	if task.State != Pending {
		t.Fatalf("state = %s, want %s", task.State, Pending)
	}
}

func TestTaskProcessingResult(t *testing.T) {
	manager := newTestManager(t, 2, 2)
	id, err := manager.CreateTask("Hello Go world")
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.SubmitTask(id); err != nil {
		t.Fatal(err)
	}
	task := waitForState(t, manager, id, Completed)
	if task.Result.WordCount != 3 || task.Result.RuneCount != 14 || task.Result.SpaceCount != 2 {
		t.Fatalf("unexpected result: %+v", task.Result)
	}
}

func TestSubmitUnknownAndDuplicate(t *testing.T) {
	manager := newTestManager(t, 2, 2)
	if err := manager.SubmitTask("missing"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got %v", err)
	}
	id, err := manager.CreateTask("duplicate test")
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.SubmitTask(id); err != nil {
		t.Fatal(err)
	}
	if err := manager.SubmitTask(id); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState, got %v", err)
	}
	waitForState(t, manager, id, Completed)
}

func TestQueueFull(t *testing.T) {
	manager := newTestManager(t, 1, 1)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	manager.mu.Lock()
	manager.processor = func(text string) TaskResult {
		entered <- struct{}{}
		<-release
		return AnalyzeText(text)
	}
	manager.mu.Unlock()

	first, _ := manager.CreateTask("first")
	second, _ := manager.CreateTask("second")
	third, _ := manager.CreateTask("third")
	if err := manager.SubmitTask(first); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start first task")
	}
	if err := manager.SubmitTask(second); err != nil {
		t.Fatal(err)
	}
	if err := manager.SubmitTask(third); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
	thirdTask, _ := manager.GetTask(third)
	if thirdTask.State != Pending {
		t.Fatalf("rejected task state = %s, want PENDING", thirdTask.State)
	}
	close(release)
	waitForState(t, manager, first, Completed)
	waitForState(t, manager, second, Completed)
}

func TestTwoTasksRunConcurrently(t *testing.T) {
	manager := newTestManager(t, 2, 2)
	entered := make(chan string, 2)
	release := make(chan struct{})
	manager.mu.Lock()
	manager.processor = func(text string) TaskResult {
		entered <- text
		<-release
		return AnalyzeText(text)
	}
	manager.mu.Unlock()

	id1, _ := manager.CreateTask("one")
	id2, _ := manager.CreateTask("two")
	if err := manager.SubmitTask(id1); err != nil {
		t.Fatal(err)
	}
	if err := manager.SubmitTask(id2); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case text := <-entered:
			seen[text] = true
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("both workers did not enter processing concurrently")
		}
	}
	if !seen["one"] || !seen["two"] {
		t.Fatalf("unexpected tasks started: %v", seen)
	}
	close(release)
	waitForState(t, manager, id1, Completed)
	waitForState(t, manager, id2, Completed)
}

func TestConcurrentGetTaskAndSubmissions(t *testing.T) {
	manager := newTestManager(t, 3, 20)
	var wg sync.WaitGroup
	ids := make([]string, 10)
	for i := range ids {
		id, err := manager.CreateTask("parallel text")
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	for _, id := range ids {
		wg.Add(1)
		go func(taskID string) {
			defer wg.Done()
			if err := manager.SubmitTask(taskID); err != nil {
				t.Errorf("SubmitTask(%s): %v", taskID, err)
				return
			}
			deadline := time.After(2 * time.Second)
			for {
				task, err := manager.GetTask(taskID)
				if err != nil {
					t.Errorf("GetTask(%s): %v", taskID, err)
					return
				}
				if task.State == Completed {
					return
				}
				select {
				case <-time.After(time.Millisecond):
				case <-deadline:
					t.Errorf("task %s timed out", taskID)
					return
				}
			}
		}(id)
	}
	wg.Wait()
}

func TestStopDrainsAcceptedTasksAndRejectsNewOnes(t *testing.T) {
	manager, err := NewTaskManager(2, 5)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 5)
	for i := range ids {
		id, err := manager.CreateTask("shutdown text")
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		if err := manager.SubmitTask(id); err != nil {
			t.Fatal(err)
		}
	}
	manager.Stop()
	manager.Stop() // Calling Stop again is safe.

	if _, err := manager.CreateTask("after stop"); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("CreateTask after Stop: expected ErrManagerStopped, got %v", err)
	}
	if err := manager.SubmitTask(ids[0]); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("SubmitTask after Stop: expected ErrManagerStopped, got %v", err)
	}
	for _, id := range ids {
		task, err := manager.GetTask(id)
		if err != nil {
			t.Fatal(err)
		}
		if task.State != Completed {
			t.Fatalf("task %s state after Stop = %s, want COMPLETED", id, task.State)
		}
	}
}

func TestInvalidManagerConfig(t *testing.T) {
	if _, err := NewTaskManager(0, 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for zero workers, got %v", err)
	}
	if _, err := NewTaskManager(1, 0); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for zero queue, got %v", err)
	}
}
func TestConcurrentSubmitAndStop(t *testing.T) {
	manager, err := NewTaskManager(3, 20)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 20)
	for i := range ids {
		id, err := manager.CreateTask("race-safe shutdown")
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}

	start := make(chan struct{})
	var submitWG sync.WaitGroup
	for _, id := range ids {
		submitWG.Add(1)
		go func(taskID string) {
			defer submitWG.Done()
			<-start
			if err := manager.SubmitTask(taskID); err != nil && !errors.Is(err, ErrManagerStopped) {
				t.Errorf("unexpected submit error for %s: %v", taskID, err)
			}
		}(id)
	}
	close(start)
	manager.Stop()
	submitWG.Wait()

	for _, id := range ids {
		task, err := manager.GetTask(id)
		if err != nil {
			t.Fatal(err)
		}
		if task.State == Queued || task.State == Processing {
			t.Errorf("task %s did not finish shutdown, state=%s", id, task.State)
		}
	}
}
