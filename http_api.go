package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

const maxRequestBytes = 1 << 20

type taskAPI struct{ pool *WorkerPool }

type createResponse struct {
	ID     int    `json:"id"`
	Status Status `json:"status"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func newHTTPHandler(pool *WorkerPool) http.Handler { return &taskAPI{pool: pool} }

func (api *taskAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/tasks":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "use POST /tasks")
			return
		}
		api.create(w, r)
	case strings.HasPrefix(r.URL.Path, "/tasks/"):
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed, "use GET /tasks/{id}")
			return
		}
		api.get(w, r)
	default:
		writeError(w, http.StatusNotFound, "endpoint not found")
	}
}

func (api *taskAPI) create(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	defer r.Body.Close()
	var input struct {
		Numbers []*float64 `json:"numbers"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeDecodeError(w, err)
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		if err == nil {
			writeError(w, http.StatusBadRequest, "expected exactly one JSON object")
		} else {
			writeDecodeError(w, err)
		}
		return
	}
	numbers := make([]float64, len(input.Numbers))
	for i, number := range input.Numbers {
		if number == nil {
			writeError(w, http.StatusBadRequest, "numbers must not contain null")
			return
		}
		numbers[i] = *number
	}
	task, err := api.pool.CreateAndSubmit(r.Context(), numbers)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidInput):
			writeError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, ErrQueueFull), errors.Is(err, ErrPoolStopped):
			writeError(w, http.StatusServiceUnavailable, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeError(w, http.StatusRequestTimeout, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, "task creation failed")
		}
		return
	}
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(task.ID))
	writeJSON(w, http.StatusAccepted, createResponse{task.ID, task.Status})
}

func (api *taskAPI) get(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/tasks/"))
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "task ID must be a positive integer")
		return
	}
	task, err := api.pool.store.GetTask(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		writeError(w, http.StatusRequestEntityTooLarge, "JSON body exceeds 1 MiB")
		return
	}
	writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{message})
}
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data) 
}
