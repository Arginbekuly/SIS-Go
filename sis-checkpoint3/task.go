package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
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
	ErrInvalidConfig  = errors.New("workers, queue capacity, and task timeout must be positive")
)

type TaskInput struct {
	Text string `json:"text"`
}

type TaskResult struct {
	WordCount  int `json:"wordCount"`
	RuneCount  int `json:"runeCount"`
	SpaceCount int `json:"spaceCount"`
}

type Task struct {
	ID     string
	Input  TaskInput
	State  string
	Result TaskResult
	Error  string
}

type taskProcessor func(context.Context, string) (TaskResult, error)

type TaskManager struct {
	mu        sync.Mutex
	tasks     map[string]*Task
	queue     chan *Task
	workers   int
	nextID    int
	stopped   bool
	wg        sync.WaitGroup
	done      chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc
	timeout   time.Duration
	processor taskProcessor
}

const defaultTaskTimeout = 2 * time.Second

func NewTaskManager(workers, queueCapacity int) (*TaskManager, error) {
	return newTaskManager(workers, queueCapacity, defaultTaskTimeout, analyzeText)
}

func newTaskManager(workers, queueCapacity int, timeout time.Duration, processor taskProcessor) (*TaskManager, error) {
	if workers < 1 || queueCapacity < 1 || timeout <= 0 {
		return nil, ErrInvalidConfig
	}
	ctx, cancel := context.WithCancel(context.Background())
	manager := &TaskManager{
		tasks:     make(map[string]*Task),
		queue:     make(chan *Task, queueCapacity),
		workers:   workers,
		done:      make(chan struct{}),
		ctx:       ctx,
		cancel:    cancel,
		timeout:   timeout,
		processor: processor,
	}

	manager.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go manager.worker()
	}
	return manager, nil
}

func AnalyzeText(text string) TaskResult {
	result, _ := analyzeText(context.Background(), text)
	return result
}

func analyzeText(ctx context.Context, text string) (TaskResult, error) {
	var result TaskResult
	inWord := false
	for _, char := range text {
		if result.RuneCount%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return TaskResult{}, err
			}
		}
		result.RuneCount++
		if char == ' ' {
			result.SpaceCount++
		}
		isSpace := unicode.IsSpace(char)
		if !isSpace && !inWord {
			result.WordCount++
		}
		inWord = !isSpace
	}
	if err := ctx.Err(); err != nil {
		return TaskResult{}, err
	}
	return result, nil
}

// newTask is called with mu held.
func (m *TaskManager) newTask(text string) *Task {
	m.nextID++
	return &Task{ID: "task-" + strconv.Itoa(m.nextID), Input: TaskInput{Text: text}, State: Pending}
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
	task := m.newTask(text)
	m.tasks[task.ID] = task
	return task.ID, nil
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
	return m.enqueue(task)
}

// CreateAndSubmit records HTTP tasks only when the queue accepts them.
func (m *TaskManager) CreateAndSubmit(ctx context.Context, text string) (Task, error) {
	if strings.TrimSpace(text) == "" {
		return Task{}, ErrEmptyText
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return Task{}, ErrManagerStopped
	}
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	task := m.newTask(text)
	if err := m.enqueue(task); err != nil {
		return Task{}, err
	}
	m.tasks[task.ID] = task
	return *task, nil
}

// enqueue is called with mu held, so the queue cannot close during a send.
func (m *TaskManager) enqueue(task *Task) error {
	select {
	case m.queue <- task:
		task.State = Queued
		return nil
	default:
		return ErrQueueFull
	}
}

func (m *TaskManager) worker() {
	defer m.wg.Done()
	for task := range m.queue {
		m.processTask(task)
	}
}

func (m *TaskManager) processTask(task *Task) {
	m.mu.Lock()
	task.State = Processing
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(m.ctx, m.timeout)
	defer cancel()
	var result TaskResult
	err := ctx.Err()
	if err == nil {
		result, err = m.processor(ctx, task.Input.Text)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		task.State = Failed
		task.Error = err.Error()
		return
	}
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

func (m *TaskManager) beginStop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return
	}
	m.stopped = true
	close(m.queue)
	go func() {
		m.wg.Wait()
		m.cancel()
		close(m.done)
	}()
}

func (m *TaskManager) Shutdown(ctx context.Context) error {
	m.beginStop()
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		m.cancel()
		return ctx.Err()
	}
}

func (m *TaskManager) Stop() {
	_ = m.Shutdown(context.Background())
}

func (m *TaskManager) WorkerCount() int {
	return m.workers
}
