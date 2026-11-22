# SIS Checkpoint 2 — Concurrent Task Processing


## Overview
This project extends Checkpoint 1, a simple text analyzer, with concurrent processing using a worker pool. Each task analyzes text and stores the word count, rune count, and number of ordinary spaces.

## Features
- Task creation and validation (empty text is rejected).
- In-memory task storage.
- Two or more worker goroutines (configured at startup).
- Bounded channel queue (configured at startup).
- Asynchronous submission; the caller does not wait for processing to finish.
- Task states: `PENDING -> QUEUED -> PROCESSING -> COMPLETED`.
- Duplicate submission is rejected.
- Full queue is handled by returning an error; rejected task remains `PENDING`.
- `sync.Mutex` protects shared task data and submission/shutdown operations.
- `sync.WaitGroup` waits for workers during shutdown.
- `Stop()` closes the queue, lets workers finish queued tasks, and waits for all workers. It is safe to call more than once. New task creation/submission is rejected after stopping.

## Text analysis
- Word count: `len(strings.Fields(text))`
- Rune count: `utf8.RuneCountInString(text)` (counts Unicode characters)
- Space count: `strings.Count(text, " ")` (counts ordinary space characters)


## Run
```bash
go run .
```


## Tests and checks
```bash
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
```

## Queue configuration
The example in `main.go` starts 2 workers and a queue with capacity 3. If the queue is full, submission is rejected immediately with an error.
