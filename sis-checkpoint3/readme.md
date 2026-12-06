# SIS Checkpoint 3 — Text Analyzer HTTP API

This checkpoint adds an HTTP API to the concurrent text analyzer from Checkpoint 2. Each task counts words separated by Unicode whitespace, Unicode code points, and ordinary spaces (U+0020).

## Build and run

Run the commands from the repository root with Go 1.22 or newer.

```bash
cd sis-checkpoint3
go build .
go run .
```

The server listens on port 8080 and starts two workers with a queue that holds three waiting tasks. Tasks and results are stored in memory and cleared on restart.

## Create a task

Send `POST /tasks` with a JSON object containing a nonblank `text` string. The entire request body can be up to 1 MiB. The examples use PowerShell.

```powershell
Invoke-RestMethod -Method Post -Uri 'http://localhost:8080/tasks' -ContentType 'application/json' -Body '{"text":"Hello Go world"}'
```

The server responds with `202 Accepted` and a `Location` header pointing to the task.

```json
{"id":"task-1","status":"QUEUED"}
```

## Retrieve a task

Send `GET /tasks/{id}` using the ID returned by the POST request.

```powershell
Invoke-RestMethod -Method Get -Uri 'http://localhost:8080/tasks/task-1'
```

The server responds with `200 OK`. While a task is waiting or running, the response includes its ID and status (`QUEUED` or `PROCESSING`). A completed task includes its result.

```json
{"id":"task-1","status":"COMPLETED","result":{"wordCount":3,"runeCount":14,"spaceCount":2}}
```

A failed task has status `FAILED` and an `error` field.

| HTTP status | When it is returned |
| --- | --- |
| `400 Bad Request` | The JSON is invalid or the text is missing or blank. |
| `404 Not Found` | The task ID is unknown. |
| `405 Method Not Allowed` | The route does not support the request method. |
| `408 Request Timeout` | The request context was canceled or expired before submission. |
| `413 Content Too Large` | The request body exceeds 1 MiB. |
| `503 Service Unavailable` | The queue is full or shutdown has started. |

Task and input errors have the JSON shape `{"error":"task queue is full"}`.

## Worker pool and contexts

The POST handler validates the input and puts a task into the bounded channel. If the queue is full, the manager rejects the request immediately and stores no task for it. The workers consume the channel and update task states and results under a mutex. The GET handler reads a snapshot under the same mutex.

The request context is checked before the task is accepted. After acceptance, the worker uses the application context with a two-second processing timeout that starts when the worker takes the task. The text analyzer checks that context as it scans the input. If processing expires or is canceled, the task becomes `FAILED` and exposes the error.

## Graceful shutdown

Press Ctrl+C to stop the server. Shutdown first closes the queue to new submissions and then lets active HTTP requests finish. Workers drain the closed queue and the application waits for them to exit. Both the HTTP server and the worker pool share a five-second shutdown deadline. If the deadline expires, the application closes any remaining HTTP connections, cancels unfinished processing, and reports the timeout.

## Tests and checks

Run these from `sis-checkpoint3`.

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

The race check requires CGO. On Windows, use a recent MinGW-w64 compiler such as GCC from MSYS2 UCRT64.
