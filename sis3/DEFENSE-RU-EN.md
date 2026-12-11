# Checkpoint 3: short individual defense

## Russian explanation

Это продолжение тех же Checkpoint 1 и 2. TextAnalyzer по-прежнему считает количество слов и Unicode-символов. В CP2 у нас были 3 постоянные горутины-воркера, ограниченный канал на 5 задач и Mutex для защиты общей памяти.

В CP3 я добавил HTTP API на стандартном `net/http`:
- `POST /tasks` принимает JSON, валидирует текст, создаёт Task и передаёт ID через `SubmitContext` в очередь. Возвращает HTTP 202, не дожидаясь результата.
- `GET /tasks/{id}` безопасно читает текущий статус и результат.
- Дополнительно `DELETE /tasks/{id}` позволяет отменить queued или processing задачу.

`http.go` отвечает только за HTTP. `pool.go` управляет каналом, воркерами, контекстами и завершением. `task.go` содержит исходную бизнес-логику и защищённые состояния.

**Context:** request context действует только на попытку поставить задачу в очередь. После HTTP 202 задача использует отдельный контекст пула, чтобы отключение клиента её не отменяло. В каждом воркере есть `context.WithTimeout(..., 5s)`. При отмене или таймауте результат не отмечается как completed. Дополнительный endpoint DELETE вызывает отмену задачи, в том числе работающей.

**Graceful shutdown:** по Ctrl+C мы сначала запрещаем новые отправки и закрываем очередь под mutex, затем останавливаем HTTP через `Server.Shutdown` и ждём worker pool через `ShutdownContext`. Уже принятые задачи завершаются. Если 10-секундный deadline истёк, логируем ошибку и отменяем контекст пула. Блокирующий чужой Processor, который игнорирует context, невозможно принудительно остановить.

**Tests:** старые тесты сохранил. Новые проверки HTTP, отмены, таймаута, параллельных запросов, полной очереди и graceful shutdown. Запускаю `go test -race ./...`.

## Simple English two-minute explanation

This is my cumulative SIS text analyzer project. Checkpoint 1 counted words and Unicode characters. Checkpoint 2 introduced three workers, a bounded channel with capacity five, and mutex protection.

For Checkpoint 3, I added an HTTP API using Go's standard net/http package. POST /tasks accepts JSON, validates the input, creates a task, and submits its ID into the existing worker pool. It returns HTTP 202 immediately, without waiting for processing. GET /tasks/{id} returns the current task state and result. I also added DELETE /tasks/{id} for cancellation.

I separate the HTTP layer from processing. The handlers call TaskService and WorkerPool; they never process text directly.

I use the HTTP request context only for admission into the queue. After acceptance, the job uses a separate pool context, so a client disconnect does not cancel background work. Every worker applies a five-second timeout. If a task is canceled or times out, its result cannot be marked completed.

On shutdown, the program stops new submissions, gracefully shuts down the HTTP server, drains accepted tasks and waits for workers. A ten-second deadline prevents indefinite waiting. I report a timeout if the deadline expires.

Finally, I preserved all old tests and added HTTP, concurrency, cancellation and shutdown tests. The project passes go vet, go test and the Go race detector.

## Defense questions

**Why HTTP 202?** Because work was accepted for background processing, but it may not be completed yet.

**Why not use r.Context() for processing?** The HTTP request might finish or disconnect immediately; accepted background work must outlive the request.

**What prevents duplicate submission and send on closed channel?** The pool mutex covers stopped checks, queued-state reservation and enqueue, as well as queue closure.

**How do you handle queue full?** Return HTTP 429. Undo the Pending-to-Queued reservation, and delete the unsubmitted HTTP task.

**What prevents a canceled job from becoming completed?** Status change and cancel function are protected by TaskService.mu. The worker checks cancellation and will not overwrite Cancelled.

**What is graceful shutdown?** Reject new submissions, finish accepted work, stop the HTTP server, then wait for worker goroutines. A deadline cancels workers if draining takes too long.

**What if a processor ignores context?** Go cannot forcibly interrupt it; the app reports the deadline, and the late result never gets committed as success.
