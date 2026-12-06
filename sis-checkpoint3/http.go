package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

const maxTaskBody = 1 << 20

type taskResponse struct {
	ID     string      `json:"id"`
	Status string      `json:"status"`
	Result *TaskResult `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func newHandler(manager *TaskManager) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", manager.createTaskHTTP)
	mux.HandleFunc("GET /tasks/{id}", manager.getTaskHTTP)
	return mux
}

func (m *TaskManager) createTaskHTTP(w http.ResponseWriter, r *http.Request) {
	var input TaskInput
	r.Body = http.MaxBytesReader(w, r.Body, maxTaskBody)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(&input)
	if err == nil {
		if extra := decoder.Decode(new(json.RawMessage)); extra != io.EOF {
			err = extra
			if err == nil {
				err = errors.New("multiple JSON values")
			}
		}
	}
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, errorResponse{"request body exceeds 1 MiB"})
			return
		}
		writeJSON(w, http.StatusBadRequest, errorResponse{"expected a single JSON object with a text string"})
		return
	}

	task, err := m.CreateAndSubmit(r.Context(), input.Text)
	switch {
	case err == nil:
		w.Header().Set("Location", "/tasks/"+task.ID)
		writeJSON(w, http.StatusAccepted, taskResponse{ID: task.ID, Status: task.State})
	case errors.Is(err, ErrEmptyText):
		writeJSON(w, http.StatusBadRequest, errorResponse{err.Error()})
	case errors.Is(err, ErrQueueFull), errors.Is(err, ErrManagerStopped):
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{err.Error()})
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusRequestTimeout, errorResponse{err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, errorResponse{"could not submit task"})
	}
}

func (m *TaskManager) getTaskHTTP(w http.ResponseWriter, r *http.Request) {
	task, err := m.GetTask(r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusNotFound, errorResponse{err.Error()})
		return
	}
	response := taskResponse{ID: task.ID, Status: task.State, Error: task.Error}
	if task.State == Completed {
		response.Result = &task.Result
	}
	writeJSON(w, http.StatusOK, response)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
