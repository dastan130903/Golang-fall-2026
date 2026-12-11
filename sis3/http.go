package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
)

type API struct {
	service  *TaskService
	pool     *WorkerPool
	stopping atomic.Bool
}

func NewAPI(service *TaskService, pool *WorkerPool) *API { return &API{service: service, pool: pool} }
func (api *API) StopAccepting()                          { api.stopping.Store(true); api.pool.StopAccepting() }
func (api *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/tasks", api.tasks)
	mux.HandleFunc("/tasks/", api.taskByID)
	return mux
}
func jsonResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
func jsonError(w http.ResponseWriter, status int, message string) {
	jsonResponse(w, status, map[string]string{"error": message})
}
func (api *API) tasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		jsonError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if api.stopping.Load() {
		jsonError(w, http.StatusServiceUnavailable, "server is shutting down")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var input struct {
		Text string `json:"text"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		if _, ok := err.(*http.MaxBytesError); ok {
			jsonError(w, http.StatusRequestEntityTooLarge, "request body too large")
		} else {
			jsonError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		}
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		jsonError(w, http.StatusBadRequest, "expected exactly one JSON object")
		return
	}
	task, err := api.service.Create(input.Text)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err = api.pool.SubmitContext(r.Context(), task.ID); err != nil {
		api.service.RemovePending(task.ID)
		switch {
		case errors.Is(err, ErrQueueFull):
			jsonError(w, http.StatusTooManyRequests, "task queue is full")
		case errors.Is(err, ErrStopped):
			jsonError(w, http.StatusServiceUnavailable, "server is shutting down")
		case errors.Is(err, r.Context().Err()):
			jsonError(w, http.StatusRequestTimeout, "request cancelled")
		default:
			jsonError(w, http.StatusInternalServerError, "failed to queue task")
		}
		return
	}
	current, _ := api.service.Get(task.ID)
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(task.ID))
	jsonResponse(w, http.StatusAccepted, current)
}
func (api *API) taskByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodDelete {
		w.Header().Set("Allow", "GET, DELETE")
		jsonError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	raw := strings.TrimPrefix(r.URL.Path, "/tasks/")
	id, err := strconv.Atoi(raw)
	if err != nil || id < 1 || strings.Contains(raw, "/") {
		jsonError(w, http.StatusBadRequest, "invalid task ID")
		return
	}
	if r.Method == http.MethodDelete {
		task, err := api.service.Cancel(id)
		if err != nil {
			api.taskError(w, err)
			return
		}
		jsonResponse(w, http.StatusOK, task)
		return
	}
	task, err := api.service.Get(id)
	if err != nil {
		api.taskError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, task)
}
func (api *API) taskError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		jsonError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrInvalidState):
		jsonError(w, http.StatusConflict, err.Error())
	default:
		jsonError(w, http.StatusInternalServerError, "internal error")
	}
}
