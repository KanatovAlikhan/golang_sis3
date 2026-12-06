# Checkpoint 3 — Individual code defense

Study your actual code and be prepared to demonstrate it. There are no slides. The following is a guide, not a script you need to memorize.

## 1. Short explanation in English

My project is an asynchronous statistics calculator written in Go. In Checkpoint 1 I implemented validation, in-memory storage and the statistics calculation. In Checkpoint 2 I added a fixed worker pool and a bounded queue. In Checkpoint 3 I integrated the same processing logic with an HTTP API, context cancellation, task deadlines and graceful shutdown. A POST request creates and queues a task and immediately returns its ID with HTTP 202. A GET request returns the current task state and the result if available. The worker pool performs the calculation independently of the HTTP request.

## 2. Demonstration

1. Start the program with `go run .`.
2. In another terminal, execute `curl -i -X POST http://localhost:8080/tasks -H 'Content-Type: application/json' -d '{"numbers":[10,20,30]}'`.
3. Explain why 202 means accepted, not completed. Copy the returned ID into `curl -i http://localhost:8080/tasks/1`.
4. Demonstrate invalid input (`{"numbers":[]}`), malformed JSON (`{"numbers":[`), and nonexistent ID (`GET /tasks/999`).
5. Show `go test -v ./...` and `go test -race ./...`. The controlled tests demonstrate the full queue and deadlines more reliably than manually attempting to overload fast statistics calculations.
6. Stop the server with Ctrl+C and show the graceful shutdown message.

## 3. Likely questions and answers

**What happens after POST /tasks?**  
`taskAPI.create` decodes JSON, checks the input, and invokes `pool.CreateAndSubmit` with the request context. The pool locks admission and the store, checks capacity, assigns an ID and queues the task. The handler returns 202 and Location. A worker, not the handler, calculates the result.

**Why is the API asynchronous?**  
The handler returns an acceptance snapshot without waiting for the calculation. The queue transfers IDs to reusable worker goroutines. The result can be retrieved later.

**Why 202 rather than 200 or 201?**  
The task was accepted for processing, but processing is not guaranteed to have completed. GET uses 200 because it successfully retrieves a snapshot.

**Why can the response show Queued when GET already shows Completed?**  
POST returns the state at the instant of acceptance. Workers run concurrently and may finish quickly.

**What happens when the queue fills?**  
The two workers may be busy while three tasks wait. POST returns 503 immediately and creates no orphan task. The queue remains bounded and a later request may retry.

**How are duplicate IDs and data races prevented?**  
The store mutex protects the map, task fields and nextID. The pool mutex serializes admission and closing the queue. Snapshots are deep copies. Workers calculate outside locks. The only combined lock order is pool then store.

**Why not use the HTTP request context for processing?**  
The request ends as soon as the HTTP response is sent. Its context can be canceled at that time. Accepted tasks must continue, so each worker derives a timeout from an independent pool context.

**Where are contexts used?**  
`CreateAndSubmit` checks the request context before admission. `WorkerPool.work` creates a five-second context per calculation. `StatisticsProcessor.CalculateContext` checks `ctx.Err()` during the loops. The store checks again before committing. `runHTTP` uses a separate shutdown context with a ten-second deadline.

**What happens on timeout?**  
A processing timeout becomes `Failed` with `context deadline exceeded` and no result. A canceled task similarly has `Failed` and an error. The worker releases its context and continues with other tasks.

**How is graceful shutdown implemented?**  
`signal.NotifyContext` detects SIGINT/SIGTERM. `BeginShutdown` closes admission and the queue under the pool mutex. HTTP Shutdown waits for requests. Workers drain accepted tasks, exit, and a WaitGroup signals Done. If the deadline expires, the pool context is canceled and the error is reported; a short bounded cleanup window follows.

**Why does closing the channel not immediately kill workers?**  
A range loop over a closed buffered channel still receives buffered elements before exiting.

**Why does shutdown not panic with send on closed channel?**  
All sends and channel closure use the same mutex and stopped flag. Shutdown does not hold either lock while waiting for workers.

**How do your tests prove asynchronous behavior?**  
A controlled processor waits on a channel. The POST must return before that channel is released. Tests query the Processing state, then release the worker and verify the correct Completed result. Queue tests occupy both workers before filling the waiting slot. Concurrent tests use actual HTTP clients.

**What does go test -race do?**  
It instruments execution to detect conflicting unsynchronized memory accesses in exercised code. Passing does not mathematically prove race freedom for all possible executions.

**What limitations remain?**  
All data is in memory. There is no authentication, persistence, idempotency key or endpoint to manually cancel an already accepted task. Timeouts are cooperative. Old custom processors using only Calculate may ignore cancellation; the production statistics processor supports it. A shutdown deadline can prevent accepted work from completing successfully.

## 4. Code map to review before defense

- `http_api.go`: `ServeHTTP`, `create`, `get`, JSON errors.
- `worker_pool.go`: `CreateAndSubmit`, `Submit`, `work`, `BeginShutdown`, `ShutdownContext`.
- `store.go`: `createTaskLocked`, `GetTask`, `processTask`.
- `processor.go`: `CalculateContext` and calculation loops.
- `main.go`: `runHTTP`, `shutdownHTTP` and signal handling.
- `http_api_test.go`: asynchronous request, full queue, concurrent requests, timeout and cancellation tests.
- `shutdown_test.go`: real server shutdown.
