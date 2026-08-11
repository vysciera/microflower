package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"microflower/internal/infrastructure"
	"microflower/internal/runtime"
)

var version = "0.3.0"

func main() {
	if len(os.Args) > 1 {
		if err := runCLI(os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, "microflower:", err)
			os.Exit(1)
		}
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	socket := env("MICROFLOWER_SOCKET", "/run/microflower/microflower.sock")
	if err := os.MkdirAll(filepath.Dir(socket), 0o750); err != nil {
		fatal(logger, "create socket directory", err)
	}
	_ = os.Remove(socket)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		fatal(logger, "listen on socket", err)
	}
	defer listener.Close()
	if err := os.Chmod(socket, 0o660); err != nil {
		fatal(logger, "set socket permissions", err)
	}
	if gid := intEnv("MICROFLOWER_SOCKET_GID", 10001); gid >= 0 {
		if err := os.Chown(socket, 0, gid); err != nil {
			fatal(logger, "set socket ownership", err)
		}
	}

	appsRoot := env("APPS_ROOT", "/srv/nvme/apps")
	caddyRoot := env("CADDY_ROOT", filepath.Join(appsRoot, "_system", "caddy"))
	infra, err := infrastructure.New(infrastructure.Config{
		AppsRoot: appsRoot, CaddyRoot: caddyRoot,
		CaddyContainer:   env("CADDY_CONTAINER", "microgarden-caddy"),
		CaddyImage:       env("CADDY_IMAGE", "caddy:2.11.4-alpine"),
		CaddyAdminSocket: env("CADDY_ADMIN_SOCKET", "/run/microflower/caddy/admin.sock"),
		DockerBinary:     env("DOCKER_BINARY", "docker"),
	})
	if err != nil {
		fatal(logger, "configure infrastructure manager", err)
	}

	agent, err := runtime.New(runtime.Config{
		DockerSocket:       env("DOCKER_SOCKET", "/var/run/docker.sock"),
		DockerBinary:       env("DOCKER_BINARY", "docker"),
		DataRoot:           env("DATA_ROOT", filepath.Join(appsRoot, "microgarden")),
		DockerDataRoot:     env("DOCKER_DATA_ROOT", env("DATA_ROOT", filepath.Join(appsRoot, "microgarden"))),
		StaticImage:        env("STATIC_IMAGE", "microflower-static:local"),
		GHCRUsername:       strings.TrimSpace(os.Getenv("GHCR_USERNAME")),
		GHCRTokenFile:      strings.TrimSpace(os.Getenv("GHCR_TOKEN_FILE")),
		CaddyAdminSocket:   env("CADDY_ADMIN_SOCKET", "/run/microflower/caddy/admin.sock"),
		CaddyFilePath:      infra.CaddyfilePath(),
		CaddyManagedPath:   infra.ManagedRoutesPath(),
		SiteAddress:        env("MANAGEMENT_HOSTNAME_FALLBACK", "apps.localhost"),
		ManagementUpstream: env("MANAGEMENT_UPSTREAM", "microgarden:8080"),
		CaddyContainer:     env("CADDY_CONTAINER", "microgarden-caddy"),
		MemoryLimitBytes:   int64Env("RUNTIME_MEMORY_BYTES", 512*1024*1024),
		NanoCPUs:           int64Env("RUNTIME_NANO_CPUS", 1_000_000_000),
		PidsLimit:          int64Env("RUNTIME_PIDS_LIMIT", 256),
		SnapshotRetention:  intEnv("RUNTIME_SNAPSHOT_RETENTION", 5),
		CleanupInterval:    durationEnv("RUNTIME_CLEANUP_INTERVAL", time.Hour),
		BuildTimeout:       durationEnv("RUNTIME_BUILD_TIMEOUT", 15*time.Minute),
		JobDBPath:          env("JOB_DB_PATH", filepath.Join(appsRoot, "_system", "microflower", "microflower.db")),
		JobWorkers:         intEnv("JOB_WORKERS", 2),
		Logger:             logger, Version: version,
	})
	if err != nil {
		fatal(logger, "configure runtime", err)
	}
	startup, cancelStartup := context.WithTimeout(context.Background(), 15*time.Second)
	if err := agent.Start(startup); err != nil {
		cancelStartup()
		fatal(logger, "connect to Docker", err)
	}
	cancelStartup()

	defer agent.CloseJobs()
	runtimeHandler := runtime.NewHTTPServer(agent, logger).Handler()
	infraHandler := infrastructure.NewHTTPServer(infra).Handler()
	mux := http.NewServeMux()
	mux.Handle("/v1/infrastructure/", infraHandler)
	mux.Handle("/", runtimeHandler)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}

	errorsChannel := make(chan error, 1)
	go func() {
		logger.Info("microflower listening", "socket", socket, "version", version, "apps_root", appsRoot)
		errorsChannel <- server.Serve(listener)
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	select {
	case signalValue := <-signals:
		logger.Info("shutdown requested", "signal", signalValue.String())
	case err := <-errorsChannel:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			fatal(logger, "microflower stopped", err)
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
	_ = os.Remove(socket)
}

func runCLI(args []string) error {
	socket := env("MICROFLOWER_SOCKET", "/run/microflower/microflower.sock")
	method, endpoint := http.MethodGet, ""
	switch args[0] {
	case "status":
		endpoint = "/v1/health"
	case "jobs":
		endpoint = "/v1/jobs?limit=100"
		if len(args) > 1 {
			endpoint = "/v1/applications/" + url.PathEscape(args[1]) + "/jobs?limit=100"
		}
	case "job":
		if len(args) < 2 {
			return errors.New("usage: microflower job <id> [events|cancel]")
		}
		endpoint = "/v1/jobs/" + url.PathEscape(args[1])
		if len(args) > 2 {
			switch args[2] {
			case "events":
				endpoint += "/events?limit=1000"
			case "cancel":
				method = http.MethodPost
				endpoint += "/cancel"
			default:
				return errors.New("job action must be events or cancel")
			}
		}
	case "stacks":
		endpoint = "/v1/infrastructure/stacks"
	case "stack":
		if len(args) < 2 {
			return errors.New("usage: microflower stack <id> [logs|apply|restart|stop]")
		}
		id := url.PathEscape(args[1])
		endpoint = "/v1/infrastructure/stacks/" + id
		if len(args) > 2 {
			switch args[2] {
			case "logs":
				endpoint += "/logs?tail=400"
			case "apply", "restart", "stop":
				method = http.MethodPost
				endpoint += "/" + args[2]
			default:
				return errors.New("stack action must be logs, apply, restart, or stop")
			}
		}
	case "caddy":
		if len(args) < 2 {
			return errors.New("usage: microflower caddy <files|reload>")
		}
		switch args[1] {
		case "files":
			endpoint = "/v1/infrastructure/caddy"
		case "reload":
			method, endpoint = http.MethodPost, "/v1/infrastructure/caddy/reload"
		default:
			return errors.New("caddy action must be files or reload")
		}
	case "version":
		fmt.Println(version)
		return nil
	default:
		return errors.New("usage: microflower <status|jobs|job|stacks|stack|caddy|version>")
	}

	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, "unix", socket)
	}}
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	req, err := http.NewRequest(method, "http://microflower"+endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(data)))
	}
	var value any
	if json.Unmarshal(data, &value) == nil {
		pretty, _ := json.MarshalIndent(value, "", "  ")
		fmt.Println(string(pretty))
	} else {
		fmt.Print(string(data))
	}
	return nil
}

func env(name, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return fallback
}
func intEnv(name string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
func int64Env(name string, fallback int64) int64 {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
func durationEnv(name string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}
func fatal(logger *slog.Logger, message string, err error) {
	logger.Error(message, "error", err)
	os.Exit(1)
}
