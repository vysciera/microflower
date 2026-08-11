package runtime

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"microflower/internal/proto"
)

type HTTPServer struct {
	agent  *Agent
	logger *slog.Logger
	mux    *http.ServeMux
}

func NewHTTPServer(agent *Agent, logger *slog.Logger) *HTTPServer {
	if logger == nil {
		logger = slog.Default()
	}
	s := &HTTPServer{agent: agent, logger: logger, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /v1/health", s.health)
	s.mux.HandleFunc("POST /v1/reconcile", s.reconcile)
	s.mux.HandleFunc("GET /v1/applications/{id}/status", s.status)
	s.mux.HandleFunc("POST /v1/applications/{id}/restart", s.restart)
	s.mux.HandleFunc("GET /v1/applications/{id}/logs", s.logs)
	s.mux.HandleFunc("GET /v1/applications/{id}/storage", s.storage)
	s.mux.HandleFunc("POST /v1/applications/{id}/snapshots", s.snapshot)
	s.mux.HandleFunc("POST /v1/applications/{id}/snapshots/{snapshot}/restore", s.restoreSnapshot)
	s.mux.HandleFunc("POST /v1/applications/{id}/data/reset", s.resetData)
	s.mux.HandleFunc("GET /v1/applications/{id}/jobs", s.applicationJobs)
	s.mux.HandleFunc("GET /v1/jobs", s.jobs)
	s.mux.HandleFunc("GET /v1/jobs/{id}", s.job)
	s.mux.HandleFunc("GET /v1/jobs/{id}/events", s.jobEvents)
	s.mux.HandleFunc("POST /v1/jobs/{id}/cancel", s.cancelJob)
	s.mux.HandleFunc("POST /v1/cleanup", s.cleanup)
	return s
}

func (s *HTTPServer) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		s.mux.ServeHTTP(w, r)
	})
}

func (s *HTTPServer) health(w http.ResponseWriter, r *http.Request) {
	writeAgentJSON(w, http.StatusOK, s.agent.Health(r.Context()))
}

func (s *HTTPServer) reconcile(w http.ResponseWriter, r *http.Request) {
	var request proto.ReconcileRequest
	if err := decodeAgentJSON(r, &request); err != nil {
		writeAgentError(w, http.StatusBadRequest, err)
		return
	}
	job, err := s.agent.EnqueueReconcile(request)
	if err != nil {
		writeJobSubmitError(w, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": job})
}

func (s *HTTPServer) status(w http.ResponseWriter, r *http.Request) {
	value, err := s.agent.Status(r.Context(), r.PathValue("id"))
	if err != nil {
		writeAgentError(w, http.StatusNotFound, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, value)
}

func (s *HTTPServer) restart(w http.ResponseWriter, r *http.Request) {
	job, err := s.agent.EnqueueRestart(r.PathValue("id"))
	if err != nil {
		writeJobSubmitError(w, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": job})
}

func (s *HTTPServer) logs(w http.ResponseWriter, r *http.Request) {
	tail, _ := strconv.Atoi(r.URL.Query().Get("tail"))
	if tail < 1 {
		tail = 200
	}
	if tail > 2000 {
		tail = 2000
	}
	value, err := s.agent.Logs(r.Context(), r.PathValue("id"), tail)
	if err != nil {
		writeAgentError(w, http.StatusNotFound, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, proto.LogsResponse{ApplicationID: r.PathValue("id"), Logs: value})
}

func (s *HTTPServer) storage(w http.ResponseWriter, r *http.Request) {
	value, err := s.agent.Storage(r.PathValue("id"))
	if err != nil {
		writeAgentError(w, http.StatusNotFound, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, value)
}

func (s *HTTPServer) snapshot(w http.ResponseWriter, r *http.Request) {
	var request proto.SnapshotRequest
	if r.ContentLength != 0 {
		if err := decodeAgentJSON(r, &request); err != nil {
			writeAgentError(w, http.StatusBadRequest, err)
			return
		}
	}
	job, err := s.agent.EnqueueSnapshot(r.PathValue("id"), request.Reason)
	if err != nil {
		writeJobSubmitError(w, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": job})
}

func (s *HTTPServer) restoreSnapshot(w http.ResponseWriter, r *http.Request) {
	job, err := s.agent.EnqueueRestore(r.PathValue("id"), r.PathValue("snapshot"))
	if err != nil {
		writeJobSubmitError(w, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": job})
}

func (s *HTTPServer) resetData(w http.ResponseWriter, r *http.Request) {
	var request proto.DataResetRequest
	if r.ContentLength != 0 {
		if err := decodeAgentJSON(r, &request); err != nil {
			writeAgentError(w, http.StatusBadRequest, err)
			return
		}
	}
	job, err := s.agent.EnqueueResetData(r.PathValue("id"), request.SnapshotFirst)
	if err != nil {
		writeJobSubmitError(w, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": job})
}

func (s *HTTPServer) applicationJobs(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.agent.Jobs(r.PathValue("id"), limit)
	if err != nil {
		writeAgentError(w, http.StatusInternalServerError, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, map[string]any{"jobs": items})
}

func (s *HTTPServer) jobs(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.agent.Jobs("", limit)
	if err != nil {
		writeAgentError(w, http.StatusInternalServerError, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, map[string]any{"jobs": items})
}

func (s *HTTPServer) job(w http.ResponseWriter, r *http.Request) {
	item, err := s.agent.Job(r.PathValue("id"))
	if err != nil {
		writeAgentError(w, http.StatusNotFound, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, map[string]any{"job": item})
}

func (s *HTTPServer) jobEvents(w http.ResponseWriter, r *http.Request) {
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.agent.JobEvents(r.PathValue("id"), after, limit)
	if err != nil {
		writeAgentError(w, http.StatusNotFound, err)
		return
	}
	writeAgentJSON(w, http.StatusOK, map[string]any{"events": items})
}

func (s *HTTPServer) cancelJob(w http.ResponseWriter, r *http.Request) {
	item, err := s.agent.CancelJob(r.PathValue("id"))
	if err != nil {
		writeAgentError(w, http.StatusConflict, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": item})
}

func (s *HTTPServer) cleanup(w http.ResponseWriter, r *http.Request) {
	var request proto.CleanupRequest
	if err := decodeAgentJSON(r, &request); err != nil {
		writeAgentError(w, http.StatusBadRequest, err)
		return
	}
	job, err := s.agent.EnqueueCleanup(request.KnownImages)
	if err != nil {
		writeJobSubmitError(w, err)
		return
	}
	writeAgentJSON(w, http.StatusAccepted, map[string]any{"job": job})
}

func writeJobSubmitError(w http.ResponseWriter, err error) {
	message := err.Error()
	status := http.StatusUnprocessableEntity
	if strings.Contains(message, "active job") || strings.Contains(message, "already active") {
		status = http.StatusConflict
	}
	writeAgentError(w, status, err)
}

func decodeAgentJSON(r *http.Request, target any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(r.Body, 4<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain one JSON value")
		}
		return err
	}
	return nil
}

func writeAgentJSON(w http.ResponseWriter, status int, value any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeAgentError(w http.ResponseWriter, status int, err error) {
	message := strings.TrimSpace(err.Error())
	if message == "" {
		message = http.StatusText(status)
	}
	writeAgentJSON(w, status, map[string]string{"error": message})
}
