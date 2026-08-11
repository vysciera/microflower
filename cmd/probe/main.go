package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: microflower-probe URL [timeout-seconds]")
		os.Exit(2)
	}
	timeout := 30 * time.Second
	if len(os.Args) > 2 {
		if seconds, err := strconv.Atoi(os.Args[2]); err == nil && seconds > 0 && seconds <= 120 {
			timeout = time.Duration(seconds) * time.Second
		}
	}
	if err := probeUntilHealthy(strings.TrimSpace(os.Args[1]), timeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func probeUntilHealthy(target string, timeout time.Duration) error {
	if target == "" {
		return errors.New("health URL is empty")
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)
	requestTimeout := min(3*time.Second, timeout)
	client := &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	var lastErr error
	for {
		resp, err := client.Get(target)
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 400 {
				fmt.Printf("HTTP %d\n", resp.StatusCode)
				return nil
			}
			lastErr = fmt.Errorf("health endpoint returned HTTP %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if lastErr == nil {
				lastErr = errors.New("health check timed out")
			}
			return lastErr
		}
		time.Sleep(min(500*time.Millisecond, remaining))
	}
}
