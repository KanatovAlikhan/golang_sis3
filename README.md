# SIS Checkpoint 3 — Statistics Calculator API

**Course:** Golang Application Development  
**Checkpoint:** 3 — Application Integration

This is the cumulative version of the Checkpoint 1/2 Statistics Calculator. A task contains a list of finite numbers; processing computes the count, minimum, maximum, sum and arithmetic mean. The original in-memory store, synchronous API, fixed worker pool, bounded queue, task states and previous tests are preserved. The HTTP interface now provides asynchronous access to the same worker pool.

## Build and run

Requires Go 1.23 or newer. No third-party dependencies, database or external services are needed. The original module name `sis-statistics-checkpoint1` is retained. The minimum Go version was changed from 1.27 to 1.23 to support the verification toolchain; the source uses only features available in Go 1.23.

```bash
go build -o statistics-api .
./statistics-api
```

Alternatively:

```bash
go run .
go run . -addr 127.0.0.1:8081 
```

The default HTTP address is `:8080`. The original interactive Checkpoint 2 CLI is still available using `go run . -cli`.

## HTTP endpoints

### POST /tasks — create and enqueue

```bash
curl -i -X POST http://localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"numbers":[10,20,30]}'
```

Response: `202 Accepted`, `Content-Type: application/json; charset=utf-8`, `Location: /tasks/1`.

```json
{"id":1,"status":"Queued"}
```

This is the state at acceptance. Processing can start or finish before the response reaches the client. IDs are unique within a running application. A rejected POST does not leave an unsubmitted task in the store.

### GET /tasks/{id} — retrieve current state

```bash
curl -i http://localhost:8080/tasks/1
```

Example response: `200 OK`.

```json
{
  "id": 1,
  "numbers": [10,20,30],
  "status": "Completed",
  "result": {"count":3,"min":10,"max":30,"sum":60,"average":20}
}
```

For `Queued` or `Processing`, `result` is omitted. A failed task has `status: "Failed"` and an `error` string, with no result. GET does not initiate processing. The existing capitalized status values are retained for compatibility.

Example error: `GET /tasks/999` returns `404 Not Found` with JSON `{"error":"task not found: ID 999"}`.

| Status | Meaning |
|---|---|
| 202 | Task accepted asynchronously |
| 200 | Existing task retrieved (including failed tasks) |
| 400 | Invalid input, malformed JSON, unknown fields, extra JSON or invalid ID |
| 404 | Task or route not found |
| 405 | Method not supported; `Allow` header identifies valid method |
| 408 | Submission context canceled or expired before acceptance (if client still connected) |
| 413 | JSON request body exceeds 1 MiB |
| 503 | Bounded queue is full or shutdown has started |

Inputs must contain at least one finite number; null elements, non-numeric values and empty arrays are rejected. Arithmetic overflow during calculation is recorded asynchronously as `Failed`. When the queue is full, retry later. A request disconnected after acceptance can still create a task; there is no idempotency key or persistent storage in this project.

## How HTTP and the worker pool interact

```text
POST /tasks -> decode and validate JSON -> CreateAndSubmit
                                             |
                            store task + enqueue ID atomically
                                             |
                    return 202         buffered channel (3 IDs)
                                          /          \
                                     Worker 1      Worker 2
                                          \          /
                                     update task in store
                                             |
GET /tasks/{id} ----------------------> read snapshot
```

The server uses `net/http`. The fixed pool starts two workers; its channel holds three waiting tasks, separate from the two tasks potentially being processed. The queue never grows and submission does not wait for a worker to finish. `CreateAndSubmit` holds the pool mutex and then the store mutex, checks the request context, stopped state and queue capacity, creates a unique task and enqueues its ID. Workers may receive the ID but cannot change its state until the store lock is released. Other producers cannot consume the reserved queue space because all submissions use the same pool mutex. HTTP handlers never calculate statistics.

Task lifecycle: `Pending -> Queued -> Processing -> Completed` or `Failed`. HTTP creation atomically combines Pending and Queued; CLI users may still explicitly create a Pending task, then submit it. Legacy `Submit` leaves rejected Pending tasks unchanged. The old synchronous `ProcessTask` API can process only Pending tasks, not queued or completed tasks.

`TaskStore` uses `sync.RWMutex` for the map, ID counter and task fields. Inputs and results are copied to prevent callers modifying the store. Workers reserve the task under the lock, calculate outside the lock and commit the outcome under the lock. The lock order is always pool then store, never the reverse.

## Context cancellation and deadlines

- The HTTP request context is checked before admission; an already canceled request cannot create a task. After acceptance the task is owned by the pool, not by the client request.
- The pool has its own `context.WithCancel(context.Background())`. Each worker creates a child `context.WithTimeout` for each task (default 5 seconds, starting when the worker takes the task, not while it waits in the queue).
- `StatisticsProcessor.CalculateContext` checks cancellation during validation and calculation. The store checks the context again before committing the result. Cancellation or timeout results in `Failed`, no result, and a meaningful error. The worker always releases the child context with `cancel()`.
- The original `Calculate` interface is retained for compatibility with earlier tests and custom processors. A legacy custom processor cannot be forcibly interrupted; to support cooperative cancellation, implement `CalculateContext` as well. No goroutine is created per task to simulate interruption.

## Graceful shutdown

Press Ctrl+C or send SIGTERM to the built process. `signal.NotifyContext` notifies the server coordinator. The shutdown signal is deliberately separate from the pool's processing context.

1. `BeginShutdown` stops new admissions and closes the queue under the same mutex used by submissions, preventing sends on a closed channel. It is safe to call repeatedly.
2. `http.Server.Shutdown` closes listeners and waits for active HTTP handlers. Already accepted tasks continue running in parallel.
3. Workers range over the closed queue, drain previously accepted tasks, and exit. A `sync.WaitGroup` joins the workers; a shared `Done` channel notifies all shutdown callers.
4. The coordinator uses a shared 10-second shutdown deadline. If it expires, it reports an error, closes HTTP connections if needed, cancels pool work, and gives workers up to one additional second for bounded cooperative cleanup. Queued work is marked Failed as workers drain it; canceled running work cannot be marked successfully completed. The application exits with nonzero status when shutdown fails. Legacy processors ignoring cancellation may not finish within the cleanup window.

Normal shutdown waits for the HTTP serve goroutine and the workers. The CLI's original blocking shutdown is preserved. In-memory task data is lost when the application exits.

## Automated tests and final verification

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

The first command should print nothing. The race detector requires a supported Go platform with CGO and a C compiler. For detailed test output use `go test -v ./...`.

Original tests are unchanged. Added tests check HTTP JSON/status/headers, successful asynchronous submission and retrieval, invalid/malformed/oversized input, missing tasks, concurrent HTTP requests, exact queue saturation, rejection after shutdown begins, request cancellation isolation, cancellation before admission, processing deadline and failure, shutdown deadline and actual TCP server termination. Test workers coordinate using channels, not arbitrary sleeps. Timers bound tests or intentionally exercise deadlines.

## Files

| File | Responsibility |
|---|---|
| `main.go` | HTTP startup, signals, shutdown coordination |
| `cli.go` | Original interactive CLI and parsing |
| `http_api.go` | HTTP handlers, validation, JSON responses |
| `worker_pool.go` | Bounded queue, worker lifecycle, timeout and admission |
| `store.go` | Thread-safe task storage, transitions and processing |
| `processor.go` | Original statistics calculation with context support |
| `task.go` | Domain types, statuses, validation and errors |
| `store_test.go`, `worker_pool_test.go` | Original Checkpoint 1/2 tests |
| `http_api_test.go`, `shutdown_test.go` | Checkpoint 3 integration tests |
| `DEFENSE_GUIDE.md` | Individual defense study guide |
| `VALIDATION.md` | Actual verification results |

## Submission

Copy the updated files into the existing individual GitHub repository, retaining its `.git` directory and previous history. Run the verification commands again, commit and push, then submit the repository URL and exact commit URL or tag through Teams. This ZIP does not contain Git metadata and does not represent a pushed commit.
