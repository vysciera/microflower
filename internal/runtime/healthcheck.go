package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

func normalizeHealthPath(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	if !strings.HasPrefix(value, "/") || strings.ContainsAny(value, "\r\n\t") || strings.Contains(value, "://") {
		return "", errors.New("health path must be empty or begin with /")
	}
	if len(value) > 240 {
		return "", errors.New("health path is too long")
	}
	return value, nil
}

func (a *Agent) probeContainer(ctx context.Context, applicationID, targetName, network, healthPath string, timeoutSeconds int) error {
	healthPath, err := normalizeHealthPath(healthPath)
	if err != nil {
		return err
	}
	if healthPath == "" {
		return nil
	}
	if timeoutSeconds < 2 {
		timeoutSeconds = 30
	}
	if timeoutSeconds > 120 {
		timeoutSeconds = 120
	}
	probeName := "mgprobe-" + strings.TrimPrefix(applicationID, "app_") + "-" + snapshotToken()
	targetURL := "http://" + targetName + ":8080" + healthPath
	if _, err := url.ParseRequestURI(targetURL); err != nil {
		return fmt.Errorf("invalid health URL: %w", err)
	}
	payload := map[string]any{
		"Image":      a.config.StaticImage,
		"Entrypoint": []string{"/usr/local/bin/microflower-probe"},
		"Cmd":        []string{targetURL, fmt.Sprintf("%d", timeoutSeconds)},
		"Labels": map[string]string{
			"io.microgarden.managed":     "true",
			"io.microgarden.ephemeral":   "true",
			"io.microgarden.application": applicationID,
			"io.microgarden.role":        "health-probe",
		},
		"HostConfig": map[string]any{
			"NetworkMode":    network,
			"ReadonlyRootfs": true,
			"CapDrop":        []string{"ALL"},
			"SecurityOpt":    []string{"no-new-privileges:true"},
			"Memory":         int64(32 * 1024 * 1024),
			"NanoCpus":       int64(100_000_000),
			"PidsLimit":      int64(32),
			"Tmpfs":          map[string]string{"/tmp": "rw,noexec,nosuid,size=8388608,mode=1777"},
			"RestartPolicy":  map[string]any{"Name": "no", "MaximumRetryCount": 0},
		},
	}
	_ = a.docker.removeContainer(ctx, probeName, true)
	if err := a.docker.createContainer(ctx, probeName, payload); err != nil {
		return fmt.Errorf("create health probe: %w", err)
	}
	defer a.docker.removeContainer(context.Background(), probeName, true)
	if err := a.docker.startContainer(ctx, probeName); err != nil {
		return fmt.Errorf("start health probe: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
	defer cancel()
	code, err := a.docker.waitContainer(waitCtx, probeName)
	if err != nil {
		return fmt.Errorf("health probe timed out or failed: %w", err)
	}
	if code != 0 {
		logs, _ := a.docker.logs(ctx, probeName, 20)
		logs = strings.TrimSpace(logs)
		if logs == "" {
			logs = fmt.Sprintf("probe exited %d", code)
		}
		return fmt.Errorf("health check failed: %s", logs)
	}
	return nil
}
