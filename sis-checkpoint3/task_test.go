package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCheckpoint2TaskLifecycle(t *testing.T) {
	manager := testManager(t, 2, 2, time.Second, analyzeText)
	if manager.WorkerCount() != 2 {
		t.Fatalf("worker count = %d, want 2", manager.WorkerCount())
	}
	if _, err := manager.CreateTask(" \t "); !errors.Is(err, ErrEmptyText) {
		t.Fatalf("blank task: %v", err)
	}
	if err := manager.SubmitTask("missing"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown task: %v", err)
	}

	const text = " Go\u00a0әлем\t🙂 "
	id, err := manager.CreateTask(text)
	if err != nil {
		t.Fatal(err)
	}
	task, err := manager.GetTask(id)
	if err != nil || task.State != Pending || task.Input.Text != text {
		t.Fatalf("unexpected pending task: %+v, %v", task, err)
	}
	if err := manager.SubmitTask(id); err != nil {
		t.Fatal(err)
	}
	if err := manager.SubmitTask(id); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("duplicate submission: %v", err)
	}
	manager.Stop()
	manager.Stop()
	task, err = manager.GetTask(id)
	want := TaskResult{WordCount: 3, RuneCount: 11, SpaceCount: 2}
	if err != nil || task.State != Completed || task.Result != want {
		t.Fatalf("task = %+v, %v, want completed task with result %+v", task, err, want)
	}
	if _, err := manager.CreateTask("after stop"); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("create after stop: %v", err)
	}
	if err := manager.SubmitTask(id); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("submit after stop: %v", err)
	}
}

func TestAnalyzeTextHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := analyzeText(ctx, "Hello Go")
	if !errors.Is(err, context.Canceled) || result != (TaskResult{}) {
		t.Fatalf("analyzeText = %+v, %v, want cancellation without a result", result, err)
	}
}
