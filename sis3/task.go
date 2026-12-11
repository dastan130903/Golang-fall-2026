package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"
)

// The domain and the synchronous Process method come from Checkpoint 1.
type Status string

const (
	Pending    Status = "pending"
	Queued     Status = "queued"
	Processing Status = "processing"
	Completed  Status = "completed"
	Failed     Status = "failed"
	Cancelled  Status = "cancelled"
	TimedOut   Status = "timed_out"
)

var (
	ErrInvalidInput = errors.New("text must not be empty")
	ErrNotFound     = errors.New("task not found")
	ErrInvalidState = errors.New("task must be pending to process")
)

type Result struct {
	Words      int
	Characters int // Unicode code points, including spaces
}

type Task struct {
	ID     int
	Input  string
	Status Status
	Result *Result
	Error  string // Only used for failed asynchronous processing.
}

type Processor interface {
	Process(input string) (Result, error)
}

type TextAnalyzer struct{}

func (TextAnalyzer) Process(input string) (Result, error) {
	if strings.TrimSpace(input) == "" {
		return Result{}, ErrInvalidInput
	}
	return Result{
		Words:      len(strings.Fields(input)),
		Characters: utf8.RuneCountInString(input),
	}, nil
}

type ContextProcessor interface {
	ProcessContext(context.Context, string) (Result, error)
}

// TextAnalyzer is inexpensive but still respects an already canceled context.
func (t TextAnalyzer) ProcessContext(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	result, err := t.Process(input)
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	return result, err
}

type TaskService struct {
	cancels   map[int]context.CancelFunc
	mu        sync.RWMutex // protects the map, nextID, and every stored Task field
	tasks     map[int]*Task
	nextID    int
	processor Processor
}

func NewTaskService(processor Processor) *TaskService {
	return &TaskService{tasks: make(map[int]*Task), cancels: make(map[int]context.CancelFunc), processor: processor}
}

func (s *TaskService) Create(input string) (Task, error) {
	if strings.TrimSpace(input) == "" {
		return Task{}, ErrInvalidInput
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	task := &Task{ID: s.nextID, Input: input, Status: Pending}
	s.tasks[task.ID] = task
	return copyTask(task), nil
}

func copyTask(task *Task) Task {
	snapshot := *task
	if task.Result != nil {
		result := *task.Result
		snapshot.Result = &result
	}
	return snapshot
}

func (s *TaskService) Get(id int) (Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	task, ok := s.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	return copyTask(task), nil
}

// Process preserves Checkpoint 1's synchronous API and retry-on-error behavior.
// The slow processor call runs WITHOUT holding the shared-data lock.
func (s *TaskService) Process(id int) (Task, error) {
	s.mu.Lock()
	task, ok := s.tasks[id]
	if !ok {
		s.mu.Unlock()
		return Task{}, fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	if task.Status != Pending {
		s.mu.Unlock()
		return Task{}, fmt.Errorf("%w: task %d is %s", ErrInvalidState, id, task.Status)
	}
	task.Status = Processing
	input := task.Input
	s.mu.Unlock()

	result, err := s.processor.Process(input)

	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		task.Status = Pending // existing CP1 behavior
		return Task{}, fmt.Errorf("processing task %d: %w", id, err)
	}
	task.Result = &result
	task.Status = Completed
	return copyTask(task), nil
}

// reserveQueued marks a pending task as queued before the pool submits its ID.
// The pool's own mutex serializes reserveQueued, enqueue, and shutdown.
func (s *TaskService) reserveQueued(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[id]
	if !ok {
		return fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	if task.Status != Pending {
		return fmt.Errorf("%w: task %d is %s", ErrInvalidState, id, task.Status)
	}
	task.Status = Queued
	return nil
}

func (s *TaskService) releaseQueued(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if task, ok := s.tasks[id]; ok && task.Status == Queued {
		task.Status = Pending
	}
}

// processQueued keeps the original CP2 worker entry point for compatibility.
func (s *TaskService) processQueued(id int) {
	s.processQueuedContext(context.Background(), id, func() {})
}

// processQueuedContext binds cancellation atomically with the Processing transition.
// A late completion cannot overwrite a task already marked Cancelled.
func (s *TaskService) processQueuedContext(ctx context.Context, id int, cancel context.CancelFunc) {
	s.mu.Lock()
	task, ok := s.tasks[id]
	if !ok || task.Status != Queued {
		s.mu.Unlock()
		return
	}
	if err := ctx.Err(); err != nil {
		task.Status = Failed
		task.Error = err.Error()
		s.mu.Unlock()
		return
	}
	task.Status = Processing
	input := task.Input
	s.cancels[id] = cancel
	s.mu.Unlock()

	var result Result
	var err error
	if p, ok := s.processor.(ContextProcessor); ok {
		result, err = p.ProcessContext(ctx, input)
	} else {
		// Legacy CP1/CP2 processors remain usable. They cannot be preempted
		// mid-call, but their late results will never mark canceled jobs completed.
		result, err = s.processor.Process(input)
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.cancels, id)
	if task.Status == Cancelled {
		return
	}
	if err != nil {
		task.Result = nil
		task.Error = err.Error()
		if errors.Is(err, context.DeadlineExceeded) {
			task.Status = TimedOut
		} else {
			task.Status = Failed
		}
		return
	}
	task.Result = &result
	task.Error = ""
	task.Status = Completed
}

// Cancel handles both queued and running tasks. A cancelled queued ID remains
// in the channel until a worker picks it up, where it is ignored safely.
func (s *TaskService) Cancel(id int) (Task, error) {
	s.mu.Lock()
	task, ok := s.tasks[id]
	if !ok {
		s.mu.Unlock()
		return Task{}, fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	if task.Status != Queued && task.Status != Processing {
		s.mu.Unlock()
		return Task{}, fmt.Errorf("%w: task %d is %s", ErrInvalidState, id, task.Status)
	}
	task.Status = Cancelled
	task.Result = nil
	task.Error = "task canceled by user"
	cancel := s.cancels[id]
	snapshot := copyTask(task)
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return snapshot, nil
}

// RemovePending removes a failed HTTP submission so an inaccessible task is
// not left behind after an overloaded or cancelled request.
func (s *TaskService) RemovePending(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.tasks[id]; ok && t.Status == Pending {
		delete(s.tasks, id)
	}
}
