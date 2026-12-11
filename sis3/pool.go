package main

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrQueueFull  = errors.New("task queue is full")
	ErrStopped    = errors.New("worker pool has been stopped")
	ErrPoolConfig = errors.New("workers must be at least 2 and queue capacity must be positive")
)

// WorkerPool uses the same bounded channel and fixed workers as Checkpoint 2.
// The request context is intentionally NOT used to run accepted background jobs.
type WorkerPool struct {
	service     *TaskService
	jobs        chan int
	gate        sync.Mutex
	stopped     bool
	wg          sync.WaitGroup
	done        chan struct{}
	runCtx      context.Context
	cancel      context.CancelFunc
	taskTimeout time.Duration
}

func NewWorkerPool(service *TaskService, workers, queueCapacity int) (*WorkerPool, error) {
	return NewWorkerPoolWithTimeout(service, workers, queueCapacity, 5*time.Second)
}

func NewWorkerPoolWithTimeout(service *TaskService, workers, queueCapacity int, timeout time.Duration) (*WorkerPool, error) {
	if service == nil || workers < 2 || queueCapacity < 1 || timeout <= 0 {
		return nil, ErrPoolConfig
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &WorkerPool{service: service, jobs: make(chan int, queueCapacity), done: make(chan struct{}), runCtx: ctx, cancel: cancel, taskTimeout: timeout}
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	go func() { p.wg.Wait(); close(p.done); cancel() }()
	return p, nil
}

func (p *WorkerPool) worker() {
	defer p.wg.Done()
	for id := range p.jobs {
		ctx, cancel := context.WithTimeout(p.runCtx, p.taskTimeout)
		p.service.processQueuedContext(ctx, id, cancel)
		cancel()
	}
}

func (p *WorkerPool) Submit(id int) error { return p.SubmitContext(context.Background(), id) }

// SubmitContext checks cancellation before admission and never blocks on a full queue.
// Once admitted, the job belongs to the pool, NOT the HTTP request context.
func (p *WorkerPool) SubmitContext(ctx context.Context, id int) error {
	if ctx == nil {
		return errors.New("nil context")
	}
	p.gate.Lock()
	defer p.gate.Unlock()
	if p.stopped {
		return ErrStopped
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.service.reserveQueued(id); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		p.service.releaseQueued(id)
		return ctx.Err()
	default:
	}
	select {
	case p.jobs <- id:
		return nil
	default:
		p.service.releaseQueued(id)
		return ErrQueueFull
	}
}

func (p *WorkerPool) StopAccepting() {
	p.gate.Lock()
	if !p.stopped {
		p.stopped = true
		close(p.jobs)
	}
	p.gate.Unlock()
}

// ShutdownContext drains already accepted jobs. On deadline it cancels worker
// contexts, returns ctx.Err(), and lets cooperative workers terminate.
func (p *WorkerPool) ShutdownContext(ctx context.Context) error {
	p.StopAccepting()
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.cancel()
		return ctx.Err()
	}
}

// Checkpoint 2 compatibility: wait indefinitely for accepted tasks to drain.
func (p *WorkerPool) Shutdown() { _ = p.ShutdownContext(context.Background()) }

func (p *WorkerPool) Done() <-chan struct{} { return p.done }
