package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	root := env("SITE_ROOT", "/site")
	addr := env("ADDR", ":8080")
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	info, err := os.Stat(filepath.Join(root, "index.html"))
	if err != nil || info.IsDir() {
		logger.Error("static release is missing index.html", "root", root, "error", err)
		os.Exit(1)
	}

	files := http.FileServer(http.Dir(root))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		cleaned := path.Clean("/" + strings.TrimPrefix(r.URL.Path, "/"))
		relative := strings.TrimPrefix(cleaned, "/")
		target := filepath.Join(root, filepath.FromSlash(relative))
		if stat, statErr := os.Stat(target); statErr == nil {
			if !stat.IsDir() {
				files.ServeHTTP(w, r)
				return
			}
			if index, indexErr := os.Stat(filepath.Join(target, "index.html")); indexErr == nil && !index.IsDir() {
				files.ServeHTTP(w, r)
				return
			}
		}

		// Static releases are commonly Vue/SPA builds. Unknown paths fall back
		// to the immutable release's root index instead of exposing directory
		// listings or returning a server-generated page.
		r2 := r.Clone(r.Context())
		r2.URL.Path = "/"
		files.ServeHTTP(w, r2)
	})

	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       60 * time.Second,
	}

	errorsChannel := make(chan error, 1)
	go func() {
		logger.Info("microflower static runtime listening", "addr", addr, "root", root)
		errorsChannel <- server.ListenAndServe()
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	select {
	case signalValue := <-signals:
		logger.Info("shutdown requested", "signal", signalValue.String())
	case serveErr := <-errorsChannel:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("static runtime stopped", "error", serveErr)
			os.Exit(1)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
}

func env(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}
