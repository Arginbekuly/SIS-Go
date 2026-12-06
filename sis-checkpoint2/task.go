package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	Pending    = "PENDING"
	Queued     = "QUEUED"
	Processing = "PROCESSING"
	Completed  = "COMPLETED"
	Failed     = "FAILED"
)

var (
	ErrEmptyText      = errors.New("task text cannot be empty")
	ErrTaskNotFound   = errors.New("task not found")
	ErrInvalidState   = errors.New("task is not pending")
	ErrQueueFull      = errors.New("task queue is full")
	ErrManagerStopped = errors.New("task manager is stopped")
	ErrInvalidConfig  = errors.New("workers and queue capacity must be positive")
)

type TaskInput struct {
	Text string
}

type TaskResult struct {
	WordCount  int
	RuneCount  int
	SpaceCount int
}

type Task struct {
	ID     string
	Input  TaskInput
	State  string
	Result TaskResult
	Error  string
}

type TaskManager struct {
	mu        sync.Mutex
	tasks     map[string]*Task
	queue     chan string
	workers   int
	nextID    int
	stopped   bool
	wg        sync.WaitGroup
	processor func(string) TaskResult
}

func NewTaskManager(workers, queueCapacity int) (*TaskManager, error) {
	if workers < 1 || queueCapacity < 1 {
		return nil, ErrInvalidConfig
	}
	manager := &TaskManager{
		tasks:     make(map[string]*Task),
		queue:     make(chan string, queueCapacity),
		workers:   workers,
		processor: AnalyzeText,
	}

	for i := 0; i < workers; i++ {
		manager.wg.Add(1)
		go manager.worker()
	}
	return manager, nil
}

// AnalyzeText preserves the Checkpoint 1 text-analysis functionality.
func AnalyzeText(text string) TaskResult {
	return TaskResult{
		WordCount:  len(strings.Fields(text)),
		RuneCount:  utf8.RuneCountInString(text),
		SpaceCount: strings.Count(text, " "),
	}
}

func (m *TaskManager) CreateTask(text string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", ErrEmptyText
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return "", ErrManagerStopped
	}
	m.nextID++
	id := "task-" + strconv.Itoa(m.nextID)
	task := &Task{ID: id, Input: TaskInput{Text: text}, State: Pending}
	m.tasks[id] = task
	return id, nil
}

func (m *TaskManager) SubmitTask(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return ErrManagerStopped
	}
	task, ok := m.tasks[id]
	if !ok {
		return ErrTaskNotFound
	}
	if task.State != Pending {
		return ErrInvalidState
	}
	task.State = Queued
	select {
	case m.queue <- id:
		return nil
	default:
		task.State = Pending
		return ErrQueueFull
	}
}

func (m *TaskManager) worker() {
	defer m.wg.Done()
	for id := range m.queue {
		m.processTask(id)
	}
}

func (m *TaskManager) processTask(id string) {
	m.mu.Lock()
	task, ok := m.tasks[id]
	if !ok || task.State != Queued {
		m.mu.Unlock()
		return
	}
	task.State = Processing
	text := task.Input.Text
	processor := m.processor
	m.mu.Unlock()

	result := processor(text)

	m.mu.Lock()
	defer m.mu.Unlock()
	task.Result = result
	task.State = Completed
}

func (m *TaskManager) GetTask(id string) (Task, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.tasks[id]
	if !ok {
		return Task{}, ErrTaskNotFound
	}
	return *task, nil
}

func (m *TaskManager) Stop() {
	m.mu.Lock()
	if !m.stopped {
		m.stopped = true
		close(m.queue)
	}
	m.mu.Unlock()
	m.wg.Wait()
}

func (m *TaskManager) WorkerCount() int {
	return m.workers
}

func main() {
	manager, err := NewTaskManager(2, 3)
	if err != nil {
		println("Error:", err.Error())
		return
	}
	texts := []string{"Hello Go world", "Channels and goroutines", "Concurrent text analyzer"}
	ids := make([]string, 0, len(texts))
	for _, text := range texts {
		id, err := manager.CreateTask(text)
		if err != nil {
			println("Create task error:", err.Error())
			continue
		}
		ids = append(ids, id)
		if err := manager.SubmitTask(id); err != nil {
			println("Submit task error:", err.Error())
		}
	}

	manager.Stop()
	for _, id := range ids {
		task, err := manager.GetTask(id)
		if err != nil {
			println("Get task error:", err.Error())
			continue
		}
		fmt.Printf("%s | %s | words: %d | runes: %d | spaces: %d | text: %q\n",
			task.ID, task.State, task.Result.WordCount, task.Result.RuneCount, task.Result.SpaceCount, task.Input.Text)
	}
	fmt.Println("All workers stopped.")
}
