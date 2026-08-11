package infrastructure

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"
)

type HTTPServer struct {
	manager *Manager
	mux     *http.ServeMux
}

func NewHTTPServer(manager *Manager) *HTTPServer {
	s := &HTTPServer{manager: manager, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /v1/infrastructure/stacks", s.listStacks)
	s.mux.HandleFunc("POST /v1/infrastructure/stacks", s.createStack)
	s.mux.HandleFunc("GET /v1/infrastructure/stacks/{id}", s.getStack)
	s.mux.HandleFunc("PUT /v1/infrastructure/stacks/{id}/compose", s.saveCompose)
	s.mux.HandleFunc("POST /v1/infrastructure/stacks/{id}/apply", s.applyStack)
	s.mux.HandleFunc("POST /v1/infrastructure/stacks/{id}/stop", s.stopStack)
	s.mux.HandleFunc("POST /v1/infrastructure/stacks/{id}/restart", s.restartStack)
	s.mux.HandleFunc("GET /v1/infrastructure/stacks/{id}/logs", s.stackLogs)
	s.mux.HandleFunc("GET /v1/infrastructure/caddy", s.caddyFiles)
	s.mux.HandleFunc("PUT /v1/infrastructure/caddy", s.saveCaddyFile)
	s.mux.HandleFunc("POST /v1/infrastructure/caddy/reload", s.reloadCaddy)
	return s
}
func (s *HTTPServer) Handler() http.Handler { return s.mux }
func (s *HTTPServer) listStacks(w http.ResponseWriter, r *http.Request) {
	items, err := s.manager.ListStacks(r.Context())
	if err != nil {
		writeError(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"stacks": items, "apps_root": s.manager.AppsRoot()})
}
func (s *HTTPServer) getStack(w http.ResponseWriter, r *http.Request) {
	item, err := s.manager.Stack(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, 404, err)
		return
	}
	writeJSON(w, 200, map[string]any{"stack": item})
}

type stackPayload struct {
	ID      string `json:"id"`
	Content string `json:"content"`
}

func (s *HTTPServer) createStack(w http.ResponseWriter, r *http.Request) {
	var p stackPayload
	if err := decode(r, &p); err != nil {
		writeError(w, 400, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	item, err := s.manager.CreateStack(ctx, p.ID, p.Content)
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 201, map[string]any{"stack": item})
}
func (s *HTTPServer) saveCompose(w http.ResponseWriter, r *http.Request) {
	var p stackPayload
	if err := decode(r, &p); err != nil {
		writeError(w, 400, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	item, err := s.manager.SaveCompose(ctx, r.PathValue("id"), p.Content)
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, map[string]any{"stack": item})
}
func (s *HTTPServer) applyStack(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	v, err := s.manager.ApplyStack(ctx, r.PathValue("id"))
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *HTTPServer) stopStack(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	v, err := s.manager.StopStack(ctx, r.PathValue("id"))
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *HTTPServer) restartStack(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	v, err := s.manager.RestartStack(ctx, r.PathValue("id"))
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, v)
}
func (s *HTTPServer) stackLogs(w http.ResponseWriter, r *http.Request) {
	tail, _ := strconv.Atoi(r.URL.Query().Get("tail"))
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := s.manager.StackLogs(ctx, r.PathValue("id"), tail)
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, map[string]any{"logs": v.Output})
}
func (s *HTTPServer) caddyFiles(w http.ResponseWriter, r *http.Request) {
	items, err := s.manager.CaddyFiles()
	if err != nil {
		writeError(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"files": items, "root": s.manager.CaddyRoot()})
}

type caddyPayload struct {
	ID      string `json:"id"`
	Content string `json:"content"`
}

func (s *HTTPServer) saveCaddyFile(w http.ResponseWriter, r *http.Request) {
	var p caddyPayload
	if err := decode(r, &p); err != nil {
		writeError(w, 400, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	item, err := s.manager.SaveCaddyFile(ctx, p.ID, p.Content)
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, map[string]any{"file": item})
}
func (s *HTTPServer) reloadCaddy(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := s.manager.ReloadCaddy(ctx)
	if err != nil {
		writeError(w, 422, err)
		return
	}
	writeJSON(w, 200, v)
}
func decode(r *http.Request, target any) error {
	defer r.Body.Close()
	d := json.NewDecoder(io.LimitReader(r.Body, 3<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain one JSON value")
		}
		return err
	}
	return nil
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
