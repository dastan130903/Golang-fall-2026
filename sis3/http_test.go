package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func httpCall(t *testing.T, h http.Handler, method, path, body string) (int, Task, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var task Task
	_ = json.Unmarshal(rec.Body.Bytes(), &task)
	return rec.Code, task, rec.Body.String()
}
func TestHTTPCreateRetrieveAndValidation(t *testing.T) {
	service := NewTaskService(TextAnalyzer{})
	pool, _ := NewWorkerPool(service, 2, 4)
	defer pool.Shutdown()
	api := NewAPI(service, pool)
	h := api.Handler()
	code, created, body := httpCall(t, h, "POST", "/tasks", `{"text":"Привет мир"}`)
	if code != 202 || created.ID != 1 || created.Status == Pending || created.Status == Failed {
		t.Fatalf("create: %d %+v %s", code, created, body)
	}
	pool.Shutdown()
	code, got, body := httpCall(t, h, "GET", "/tasks/1", "")
	if code != 200 || got.Status != Completed || got.Result == nil || got.Result.Words != 2 || got.Result.Characters != 10 {
		t.Fatalf("retrieve: %d %+v %s", code, got, body)
	}
	cases := []struct {
		method, path, body string
		status             int
	}{
		{"POST", "/tasks", `{"text":"   "}`, 400},
		{"POST", "/tasks", `{"text":`, 400},
		{"POST", "/tasks", `{"text":42}`, 400},
		{"POST", "/tasks", `{"text":"ok"} {"text":"two"}`, 400},
		{"POST", "/tasks", `{"text":"ok","extra":123}`, 400},
		{"GET", "/tasks/987", "", 404},
		{"GET", "/tasks/abc", "", 400},
		{"PUT", "/tasks", "", 405},
		{"PATCH", "/tasks/1", "", 405},
		{"POST", "/tasks", `{"text":"after stopping"}`, 503},
	}
	for _, tc := range cases {
		code, _, body = httpCall(t, h, tc.method, tc.path, tc.body)
		if code != tc.status || body == "" {
			t.Errorf("%s %s: status=%d expected=%d body=%s", tc.method, tc.path, code, tc.status, body)
		}
	}
}

func TestHTTPFullQueueAndConcurrentRequests(t *testing.T) {
	proc := &controlledProcessor{started: make(chan string, 2), release: make(chan struct{})}
	s := NewTaskService(proc)
	pool, _ := NewWorkerPool(s, 2, 1)
	h := NewAPI(s, pool).Handler()
	for i := 0; i < 2; i++ {
		code, _, _ := httpCall(t, h, "POST", "/tasks", fmt.Sprintf(`{"text":"busy%d"}`, i))
		if code != 202 {
			t.Fatalf("busy %d: %d", i, code)
		}
		waitFor(t, proc.started)
	}
	if code, _, _ := httpCall(t, h, "POST", "/tasks", `{"text":"queued"}`); code != 202 {
		t.Fatalf("queue: %d", code)
	}
	// Concurrent requests must not corrupt the queue or panic.
	const n = 32
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted, full := 0, 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req := httptest.NewRequest("POST", "/tasks", bytes.NewBufferString(fmt.Sprintf(`{"text":"extra%d"}`, i)))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			mu.Lock()
			defer mu.Unlock()
			switch rec.Code {
			case 202:
				accepted++
			case 429:
				full++
			default:
				t.Errorf("unexpected status %d", rec.Code)
			}
		}(i)
	}
	wg.Wait()
	if accepted != 0 || full != n {
		t.Fatalf("accepted %d of %d while queue full", accepted, n)
	}
	close(proc.release)
	pool.Shutdown()
	if code, _, _ := httpCall(t, h, "GET", "/tasks/3", ""); code != 200 {
		t.Fatalf("queued task lost")
	}
}

type ctxControlledProcessor struct {
	started chan string
	release chan struct{}
	exited  chan string
}

func (p *ctxControlledProcessor) Process(input string) (Result, error) {
	return TextAnalyzer{}.Process(input)
}
func (p *ctxControlledProcessor) ProcessContext(ctx context.Context, input string) (Result, error) {
	p.started <- input
	defer func() { p.exited <- input }()
	select {
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case <-p.release:
		return TextAnalyzer{}.Process(input)
	}
}
func TestHTTPContextCancelAndTimeout(t *testing.T) {
	proc := &ctxControlledProcessor{started: make(chan string, 3), release: make(chan struct{}), exited: make(chan string, 3)}
	s := NewTaskService(proc)
	pool, _ := NewWorkerPoolWithTimeout(s, 2, 2, 60*time.Millisecond)
	h := NewAPI(s, pool).Handler()
	code, task, _ := httpCall(t, h, "POST", "/tasks", `{"text":"cancel me"}`)
	if code != 202 {
		t.Fatal(code)
	}
	waitFor(t, proc.started)
	code, canceled, _ := httpCall(t, h, "DELETE", fmt.Sprintf("/tasks/%d", task.ID), "")
	if code != 200 || canceled.Status != Cancelled {
		t.Fatalf("cancel: %+v code=%d", canceled, code)
	}
	waitFor(t, proc.exited)
	code, got, _ := httpCall(t, h, "GET", fmt.Sprintf("/tasks/%d", task.ID), "")
	if code != 200 || got.Status != Cancelled || got.Result != nil {
		t.Fatalf("late result overwrote cancel: %+v", got)
	}
	code, timed, _ := httpCall(t, h, "POST", "/tasks", `{"text":"timeout me"}`)
	if code != 202 {
		t.Fatal(code)
	}
	waitFor(t, proc.started)
	waitFor(t, proc.exited)
	got, _ = s.Get(timed.ID)
	if got.Status != TimedOut || got.Result != nil || got.Error == "" {
		t.Fatalf("timeout state: %+v", got)
	}
	// Submission context checked before admission and original task stays Pending.
	task2, _ := s.Create("context canceled")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.SubmitContext(ctx, task2.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancel, got %v", err)
	}
	after, _ := s.Get(task2.ID)
	if after.Status != Pending {
		t.Fatalf("canceled submission mutated task: %+v", after)
	}
	pool.Shutdown()
}
func TestHTTPQueuedCancel(t *testing.T) {
	proc := &ctxControlledProcessor{started: make(chan string, 2), release: make(chan struct{}), exited: make(chan string, 2)}
	s := NewTaskService(proc)
	pool, _ := NewWorkerPoolWithTimeout(s, 2, 2, time.Second)
	h := NewAPI(s, pool).Handler()
	for i := 0; i < 2; i++ {
		httpCall(t, h, "POST", "/tasks", `{"text":"busy"}`)
		waitFor(t, proc.started)
	}
	code, task, _ := httpCall(t, h, "POST", "/tasks", `{"text":"queued cancel"}`)
	if code != 202 {
		t.Fatal(code)
	}
	code, canceled, _ := httpCall(t, h, "DELETE", fmt.Sprintf("/tasks/%d", task.ID), "")
	if code != 200 || canceled.Status != Cancelled {
		t.Fatalf("queued cancel: %d %+v", code, canceled)
	}
	if code, _, _ := httpCall(t, h, "DELETE", fmt.Sprintf("/tasks/%d", task.ID), ""); code != 409 {
		t.Fatalf("repeat cancellation: %d", code)
	}
	close(proc.release)
	pool.Shutdown()
	got, _ := s.Get(task.ID)
	if got.Status != Cancelled || got.Result != nil {
		t.Fatalf("queued cancel overwritten: %+v", got)
	}
}

func TestGracefulShutdownAndDeadline(t *testing.T) {
	t.Run("drains and rejects", func(t *testing.T) {
		proc := &ctxControlledProcessor{started: make(chan string, 2), release: make(chan struct{}), exited: make(chan string, 2)}
		s := NewTaskService(proc)
		pool, _ := NewWorkerPoolWithTimeout(s, 2, 2, time.Second)
		api := NewAPI(s, pool)
		for i := 0; i < 2; i++ {
			httpCall(t, api.Handler(), "POST", "/tasks", `{"text":"in progress"}`)
			waitFor(t, proc.started)
		}
		api.StopAccepting()
		if code, _, _ := httpCall(t, api.Handler(), "POST", "/tasks", `{"text":"late"}`); code != 503 {
			t.Fatalf("shutdown admitted: %d", code)
		}
		done := make(chan error, 1)
		go func() { done <- pool.ShutdownContext(context.Background()) }()
		select {
		case err := <-done:
			t.Fatalf("shutdown returned too early: %v", err)
		default:
		}
		close(proc.release)
		if err := waitFor(t, done); err != nil {
			t.Fatal(err)
		}
		select {
		case <-pool.Done():
		default:
			t.Fatal("workers not stopped")
		}
		for _, id := range []int{1, 2} {
			got, _ := s.Get(id)
			if got.Status != Completed {
				t.Fatalf("task not completed: %+v", got)
			}
		}
	})
	t.Run("deadline aborts cooperatively", func(t *testing.T) {
		proc := &ctxControlledProcessor{started: make(chan string, 2), release: make(chan struct{}), exited: make(chan string, 2)}
		s := NewTaskService(proc)
		pool, _ := NewWorkerPoolWithTimeout(s, 2, 2, time.Second)
		task, _ := s.Create("takes too long")
		if err := pool.Submit(task.ID); err != nil {
			t.Fatal(err)
		}
		waitFor(t, proc.started)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err := pool.ShutdownContext(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline, got %v", err)
		}
		waitFor(t, proc.exited)
		waitFor(t, pool.Done())
		got, _ := s.Get(task.ID)
		if got.Status == Completed || got.Result != nil {
			t.Fatalf("timed out shutdown marked completed: %+v", got)
		}
	})
}

func TestHTTPServerShutdown(t *testing.T) {
	s := NewTaskService(TextAnalyzer{})
	pool, _ := NewWorkerPool(s, 2, 2)
	api := NewAPI(s, pool)
	server := httptest.NewServer(api.Handler())
	response, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"text":"web test"}`))
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 202 {
		t.Fatal(response.Status)
	}
	_ = response.Body.Close()
	api.StopAccepting()
	server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := pool.ShutdownContext(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(1)
	if got.Status != Completed {
		t.Fatalf("server close lost accepted task: %+v", got)
	}
}

func TestAcceptedJobSurvivesRequestCancellation(t *testing.T) {
	proc := &ctxControlledProcessor{started: make(chan string, 2), release: make(chan struct{}), exited: make(chan string, 2)}
	s := NewTaskService(proc)
	pool, _ := NewWorkerPoolWithTimeout(s, 2, 2, time.Second)
	api := NewAPI(s, pool)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/tasks", bytes.NewBufferString(`{"text":"accepted in background"}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	api.Handler().ServeHTTP(rec, req)
	if rec.Code != 202 {
		t.Fatalf("expected accepted: %d", rec.Code)
	}
	cancel() // request is gone, but accepted background task must continue
	waitFor(t, proc.started)
	task, _ := s.Get(1)
	if task.Status != Processing {
		t.Fatalf("request cancellation interrupted job: %+v", task)
	}
	close(proc.release)
	pool.Shutdown()
	task, _ = s.Get(1)
	if task.Status != Completed {
		t.Fatalf("background job not completed: %+v", task)
	}
}
