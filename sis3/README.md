# SIS Project — Checkpoint 3: Integrated Concurrent Text Analyzer

This is the **same cumulative text analyzer** from Checkpoints 1 and 2, now with a standard-library HTTP API, context cancellation/timeouts and graceful shutdown.

## Requirements and run

Go **1.23 or newer**; no third-party packages. Module name remains `sis-checkpoint1`.

```bash
go run .
```

The server listens on `http://localhost:8080` until Ctrl+C / SIGTERM. Set `PORT=8081` (or another port) if 8080 is in use.

## HTTP endpoints

### `POST /tasks` — submit text for asynchronous processing

```bash
curl -i -X POST http://localhost:8080/tasks -H "Content-Type: application/json" -d '{"text":"Hello Go world"}'
```

Example response (202 Accepted; processing can already have started or finished):

```json
{"ID":1,"Input":"Hello Go world","Status":"queued","Result":null,"Error":""}
```

The `Location` response header is `/tasks/1`. JSON field names reflect the existing exported CP1 task struct. Input is validated: empty or whitespace-only text is rejected. A request may contain only one JSON object; unknown JSON fields are rejected. Maximum request body size: 1 MiB.

### `GET /tasks/{id}` — retrieve status and result

```bash
curl -i http://localhost:8080/tasks/1
```

Example response after processing (200 OK):

```json
{"ID":1,"Input":"Hello Go world","Status":"completed","Result":{"Words":3,"Characters":14},"Error":""}
```

### `DELETE /tasks/{id}` — optional cancellation endpoint

```bash
curl -i -X DELETE http://localhost:8080/tasks/1
```

Cancels a queued or processing task, returning its `cancelled` state (200 OK). Canceling a completed/cancelled/timed-out task returns 409 Conflict. A cancelled queued job is skipped when taken from the channel.

### HTTP error handling

| Condition | Status |
|---|---|
| Accepted asynchronous task | 202 Accepted |
| Valid retrieval/cancellation | 200 OK |
| Empty text, malformed JSON, wrong field type, invalid ID | 400 Bad Request |
| Missing task | 404 Not Found |
| Wrong HTTP method | 405 Method Not Allowed |
| Completed/otherwise noncancelable task | 409 Conflict |
| Body over 1 MiB | 413 Request Entity Too Large |
| Bounded queue full | 429 Too Many Requests |
| New submission after shutdown begins | 503 Service Unavailable |

Errors are JSON objects, e.g. `{"error":"task queue is full"}`.

## Architecture: request to worker pool

```
POST /tasks
   -> JSON parse + input validation
   -> TaskService.Create() [Pending]
   -> WorkerPool.SubmitContext(requestCtx, ID)
        -> bounded buffered channel (capacity 5)
        -> fixed 3 worker goroutines
            -> TaskService.processQueuedContext(poolCtx, ID)
               -> original TextAnalyzer.Process() counting words and Unicode code points
               -> Completed / Failed / Cancelled / TimedOut
GET /tasks/{id} -> TaskService.Get(id) immutable snapshot
```

**HTTP handlers never perform text analysis.** `POST` returns as soon as a queue slot is reserved, without waiting for processing. Pool capacity is bounded and Submit does not block. `sync.Mutex` serializes admission and queue close; `sync.RWMutex` protects the task map, status, results and per-task cancellation functions. Processor execution happens outside the task map lock. A failed HTTP submission deletes its newly-created Pending task; no inaccessible orphan is left behind.

The request context is used **only for admission**. Once accepted, task work uses a **pool-owned background context**, so disconnecting the HTTP client cannot unexpectedly cancel a background job.

## Cancellation and timeouts

- `WorkerPool.SubmitContext(ctx, id)` honors cancellation *before* queue admission, leaving the task Pending if rejected.
- Every worker creates `context.WithTimeout(poolCtx, 5*time.Second)` for each job.
- `DELETE /tasks/{id}` cancels a queued or processing task. The task becomes `cancelled`; a late processor result cannot overwrite it.
- If processing exceeds its deadline, the task is marked `timed_out`, with the error in its `Error` field and no successful result.
- An optional `ContextProcessor` interface allows long-running processors to respond immediately to `ctx.Done()`. The original `Processor.Process(input)` interface remains intact for CP1/CP2 compatibility. The built-in `TextAnalyzer` implements the new interface; legacy third-party processors that ignore contexts cannot be forcibly interrupted mid-call, but late results are never committed after cancellation/deadline.

## Graceful shutdown

1. Ctrl+C/SIGTERM initiates shutdown.
2. `api.StopAccepting()` stops HTTP admission and closes the worker queue under its mutex. Any already-admitted task is still accepted.
3. `http.Server.Shutdown(ctx)` drains in-flight HTTP requests.
4. `pool.ShutdownContext(ctx)` waits for workers to drain queued/running tasks and terminate.
5. The shared shutdown deadline is **10 seconds**. On timeout the application reports it, cancels the worker pool's run context and does not guarantee completion of all accepted tasks. Cooperative processors terminate promptly. `server.Close()` is used after an HTTP shutdown timeout.
6. Calling pool shutdown more than once is safe; submitting during/after queue closure returns `ErrStopped`, never panics.

## Tests

Old `task_test.go` (CP1) and `pool_test.go` (CP2) remain. New `http_test.go` verifies HTTP success/error status, invalid JSON/IDs/methods, asynchronous processing, Unicode, concurrent submissions, full queue behavior, queued and running cancellation, real timeout handling, cooperative deadline shutdown, worker exit and submission rejection during shutdown.

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

`gofmt -l .` should print nothing; the other commands must succeed. Concurrency tests synchronize via channels, not arbitrary sleeps. The only short test deadlines are explicit timeouts under test.

## Important limitations

- This is a **local in-memory API**, with no database and no persistence across process restarts. This is permitted by the specification.
- The bound on the waiting queue is 5; there are 3 additional worker slots for actively processing tasks.
- A task might complete before `POST` returns because workers operate concurrently. That is expected.
- The Go standard library cannot forcefully kill a blocking goroutine. Context cancellation must be honored by the underlying processor for prompt worker termination on shutdown timeout. The built-in analyzer does so at operation boundaries.
