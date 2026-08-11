package runtime

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"microflower/internal/proto"
)

type dockerClient struct {
	socket     string
	http       *http.Client
	apiVersion string
	version    string
}

type registryCredential struct {
	Username      string
	Password      string
	ServerAddress string
}

type dockerError struct {
	StatusCode int
	Message    string
}

func (e *dockerError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("docker API returned HTTP %d", e.StatusCode)
}

type dockerVersionResponse struct {
	Version    string `json:"Version"`
	APIVersion string `json:"ApiVersion"`
}

type dockerContainerInspect struct {
	ID           string `json:"Id"`
	Name         string `json:"Name"`
	RestartCount int    `json:"RestartCount"`
	Config       struct {
		Image   string            `json:"Image"`
		Labels  map[string]string `json:"Labels"`
		Volumes map[string]any    `json:"Volumes"`
	} `json:"Config"`
	State struct {
		Status    string `json:"Status"`
		Running   bool   `json:"Running"`
		StartedAt string `json:"StartedAt"`
		ExitCode  int    `json:"ExitCode"`
		Error     string `json:"Error"`
		Health    *struct {
			Status string `json:"Status"`
		} `json:"Health"`
	} `json:"State"`
}

type dockerContainerListItem struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	Labels map[string]string `json:"Labels"`
}

type dockerImageInspect struct {
	ID     string `json:"Id"`
	Config struct {
		Volumes map[string]any `json:"Volumes"`
	} `json:"Config"`
}

type dockerStats struct {
	CPUStats struct {
		CPUUsage struct {
			TotalUsage uint64 `json:"total_usage"`
		} `json:"cpu_usage"`
		SystemCPUUsage uint64 `json:"system_cpu_usage"`
		OnlineCPUs     uint64 `json:"online_cpus"`
	} `json:"cpu_stats"`
	PreCPUStats struct {
		CPUUsage struct {
			TotalUsage uint64 `json:"total_usage"`
		} `json:"cpu_usage"`
		SystemCPUUsage uint64 `json:"system_cpu_usage"`
	} `json:"precpu_stats"`
	MemoryStats struct {
		Usage uint64 `json:"usage"`
		Stats struct {
			Cache uint64 `json:"cache"`
		} `json:"stats"`
	} `json:"memory_stats"`
}

func newDockerClient(socket string) *dockerClient {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", socket)
		},
		DisableCompression: true,
	}
	return &dockerClient{socket: socket, http: &http.Client{Transport: transport, Timeout: 45 * time.Second}}
}

func (d *dockerClient) negotiate(ctx context.Context) error {
	var result dockerVersionResponse
	if err := d.do(ctx, http.MethodGet, "/version", nil, nil, &result, false); err != nil {
		return err
	}
	if result.APIVersion == "" {
		return errors.New("docker daemon did not report an API version")
	}
	d.apiVersion = result.APIVersion
	d.version = result.Version
	return nil
}

func (d *dockerClient) apiPath(endpoint string) string {
	if d.apiVersion == "" {
		return endpoint
	}
	return "/v" + d.apiVersion + endpoint
}

func (d *dockerClient) do(ctx context.Context, method, endpoint string, query url.Values, input, output any, versioned bool) error {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}
	if versioned {
		endpoint = d.apiPath(endpoint)
	}
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://docker"+endpoint, body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := d.http.Do(req)
	if err != nil {
		return fmt.Errorf("docker API: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		var payload struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(data, &payload)
		if payload.Message == "" {
			payload.Message = strings.TrimSpace(string(data))
		}
		return &dockerError{StatusCode: resp.StatusCode, Message: payload.Message}
	}
	if output == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(output)
}

func isDockerNotFound(err error) bool {
	var dockerErr *dockerError
	return errors.As(err, &dockerErr) && dockerErr.StatusCode == http.StatusNotFound
}

type dockerNetworkInspect struct {
	ID         string `json:"Id"`
	Name       string `json:"Name"`
	Containers map[string]struct {
		Name string `json:"Name"`
	} `json:"Containers"`
	Labels map[string]string `json:"Labels"`
}

type dockerNetworkListItem struct {
	ID     string            `json:"Id"`
	Name   string            `json:"Name"`
	Labels map[string]string `json:"Labels"`
}

func (d *dockerClient) inspectNetwork(ctx context.Context, name string) (dockerNetworkInspect, error) {
	var value dockerNetworkInspect
	err := d.do(ctx, http.MethodGet, "/networks/"+url.PathEscape(name), nil, nil, &value, true)
	return value, err
}

func (d *dockerClient) ensureApplicationNetwork(ctx context.Context, name, applicationID, caddyContainer string) error {
	network, err := d.inspectNetwork(ctx, name)
	if err != nil {
		if !isDockerNotFound(err) {
			return err
		}
		payload := map[string]any{
			"Name":           name,
			"CheckDuplicate": true,
			"Driver":         "bridge",
			"Attachable":     false,
			"Labels": map[string]string{
				"io.microgarden.managed":     "true",
				"io.microgarden.application": applicationID,
			},
		}
		if err := d.do(ctx, http.MethodPost, "/networks/create", nil, payload, nil, true); err != nil {
			return err
		}
		network, err = d.inspectNetwork(ctx, name)
		if err != nil {
			return err
		}
	}
	connected := false
	for _, endpoint := range network.Containers {
		if endpoint.Name == caddyContainer {
			connected = true
			break
		}
	}
	if !connected {
		payload := map[string]any{"Container": caddyContainer}
		if err := d.do(ctx, http.MethodPost, "/networks/"+url.PathEscape(name)+"/connect", nil, payload, nil, true); err != nil {
			return fmt.Errorf("connect Caddy to application network: %w", err)
		}
	}
	return nil
}

func (d *dockerClient) listManagedNetworks(ctx context.Context) ([]dockerNetworkListItem, error) {
	filters, _ := json.Marshal(map[string][]string{"label": {"io.microgarden.managed=true"}})
	query := url.Values{"filters": {string(filters)}}
	var items []dockerNetworkListItem
	err := d.do(ctx, http.MethodGet, "/networks", query, nil, &items, true)
	return items, err
}

func (d *dockerClient) removeApplicationNetwork(ctx context.Context, name, caddyContainer string) error {
	if caddyContainer != "" {
		payload := map[string]any{"Container": caddyContainer, "Force": true}
		err := d.do(ctx, http.MethodPost, "/networks/"+url.PathEscape(name)+"/disconnect", nil, payload, nil, true)
		if err != nil && !isDockerNotFound(err) && !strings.Contains(strings.ToLower(err.Error()), "not connected") {
			return err
		}
	}
	err := d.do(ctx, http.MethodDelete, "/networks/"+url.PathEscape(name), nil, nil, nil, true)
	if isDockerNotFound(err) {
		return nil
	}
	return err
}

func (d *dockerClient) inspectContainer(ctx context.Context, name string) (dockerContainerInspect, error) {
	var item dockerContainerInspect
	err := d.do(ctx, http.MethodGet, "/containers/"+url.PathEscape(name)+"/json", nil, nil, &item, true)
	return item, err
}

func (d *dockerClient) listManagedContainers(ctx context.Context) ([]dockerContainerListItem, error) {
	filters, _ := json.Marshal(map[string][]string{"label": {"io.microgarden.managed=true"}})
	query := url.Values{"all": {"true"}, "filters": {string(filters)}}
	var items []dockerContainerListItem
	err := d.do(ctx, http.MethodGet, "/containers/json", query, nil, &items, true)
	return items, err
}

func (d *dockerClient) pullImage(ctx context.Context, image string, credential *registryCredential) error {
	query := url.Values{"fromImage": {image}}
	endpoint := d.apiPath("/images/create") + "?" + query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://docker"+endpoint, nil)
	if err != nil {
		return err
	}
	if credential != nil {
		authHeader, err := registryAuthHeader(credential)
		if err != nil {
			return err
		}
		req.Header.Set("X-Registry-Auth", authHeader)
	}
	pullHTTP := *d.http
	pullHTTP.Timeout = 9 * time.Minute
	resp, err := pullHTTP.Do(req)
	if err != nil {
		return fmt.Errorf("pull image: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return fmt.Errorf("pull image: %s", strings.TrimSpace(string(data)))
	}
	scanner := bufio.NewScanner(io.LimitReader(resp.Body, 64<<20))
	buf := make([]byte, 64*1024)
	scanner.Buffer(buf, 2<<20)
	for scanner.Scan() {
		var event struct {
			Status      string `json:"status"`
			ID          string `json:"id"`
			Progress    string `json:"progress"`
			Error       string `json:"error"`
			ErrorDetail *struct {
				Message string `json:"message"`
			} `json:"errorDetail"`
		}
		if json.Unmarshal(scanner.Bytes(), &event) == nil {
			if event.Status != "" {
				message := strings.TrimSpace(strings.Join([]string{event.ID, event.Status, event.Progress}, " "))
				reportJobOutput(ctx, "pulling", message)
			}
			if event.Error != "" {
				return errors.New(event.Error)
			}
			if event.ErrorDetail != nil && event.ErrorDetail.Message != "" {
				return errors.New(event.ErrorDetail.Message)
			}
		}
	}
	return scanner.Err()
}

func registryAuthHeader(credential *registryCredential) (string, error) {
	if credential == nil {
		return "", nil
	}
	payload, err := json.Marshal(map[string]string{
		"username":      credential.Username,
		"password":      credential.Password,
		"serveraddress": credential.ServerAddress,
	})
	if err != nil {
		return "", fmt.Errorf("encode registry authentication: %w", err)
	}
	return base64.URLEncoding.EncodeToString(payload), nil
}

func (d *dockerClient) imageExists(ctx context.Context, image string) bool {
	return d.do(ctx, http.MethodGet, "/images/"+url.PathEscape(image)+"/json", nil, nil, nil, true) == nil
}

func (d *dockerClient) inspectImage(ctx context.Context, image string) (dockerImageInspect, error) {
	var item dockerImageInspect
	err := d.do(ctx, http.MethodGet, "/images/"+url.PathEscape(image)+"/json", nil, nil, &item, true)
	return item, err
}

func (d *dockerClient) createContainer(ctx context.Context, name string, payload map[string]any) error {
	query := url.Values{"name": {name}}
	return d.do(ctx, http.MethodPost, "/containers/create", query, payload, nil, true)
}

func (d *dockerClient) copySecretFiles(ctx context.Context, name string, secrets []proto.SecretFileSpec) error {
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if err := writer.WriteHeader(&tar.Header{Name: "run", Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
		return err
	}
	if err := writer.WriteHeader(&tar.Header{Name: "run/microgarden-secrets", Typeflag: tar.TypeDir, Mode: 0o555}); err != nil {
		return err
	}
	for _, secret := range secrets {
		contents := []byte(secret.Value)
		header := &tar.Header{Name: "run/microgarden-secrets/" + strings.ToLower(secret.Name), Mode: 0o444, Size: int64(len(contents)), Typeflag: tar.TypeReg}
		if err := writer.WriteHeader(header); err != nil {
			return err
		}
		if _, err := writer.Write(contents); err != nil {
			return err
		}
	}
	if err := writer.Close(); err != nil {
		return err
	}
	endpoint := d.apiPath("/containers/"+url.PathEscape(name)+"/archive") + "?path=/"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://docker"+endpoint, bytes.NewReader(archive.Bytes()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-tar")
	resp, err := d.http.Do(req)
	if err != nil {
		return fmt.Errorf("docker API: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return fmt.Errorf("docker secret archive: %s", strings.TrimSpace(string(data)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (d *dockerClient) startContainer(ctx context.Context, name string) error {
	err := d.do(ctx, http.MethodPost, "/containers/"+url.PathEscape(name)+"/start", nil, nil, nil, true)
	var dockerErr *dockerError
	if errors.As(err, &dockerErr) && dockerErr.StatusCode == http.StatusNotModified {
		return nil
	}
	return err
}

func (d *dockerClient) stopContainer(ctx context.Context, name string, timeoutSeconds int) error {
	query := url.Values{"t": {strconv.Itoa(timeoutSeconds)}}
	err := d.do(ctx, http.MethodPost, "/containers/"+url.PathEscape(name)+"/stop", query, nil, nil, true)
	var dockerErr *dockerError
	if errors.As(err, &dockerErr) && (dockerErr.StatusCode == http.StatusNotModified || dockerErr.StatusCode == http.StatusNotFound) {
		return nil
	}
	return err
}

func (d *dockerClient) restartContainer(ctx context.Context, name string, timeoutSeconds int) error {
	query := url.Values{"t": {strconv.Itoa(timeoutSeconds)}}
	return d.do(ctx, http.MethodPost, "/containers/"+url.PathEscape(name)+"/restart", query, nil, nil, true)
}

func (d *dockerClient) removeContainer(ctx context.Context, name string, force bool) error {
	query := url.Values{"force": {strconv.FormatBool(force)}, "v": {"false"}}
	err := d.do(ctx, http.MethodDelete, "/containers/"+url.PathEscape(name), query, nil, nil, true)
	if isDockerNotFound(err) {
		return nil
	}
	return err
}

func (d *dockerClient) stats(ctx context.Context, name string) (uint64, float64, error) {
	query := url.Values{"stream": {"false"}}
	var value dockerStats
	if err := d.do(ctx, http.MethodGet, "/containers/"+url.PathEscape(name)+"/stats", query, nil, &value, true); err != nil {
		return 0, 0, err
	}
	memory := value.MemoryStats.Usage
	if value.MemoryStats.Stats.Cache < memory {
		memory -= value.MemoryStats.Stats.Cache
	}
	cpuDelta := value.CPUStats.CPUUsage.TotalUsage - value.PreCPUStats.CPUUsage.TotalUsage
	systemDelta := value.CPUStats.SystemCPUUsage - value.PreCPUStats.SystemCPUUsage
	cpus := value.CPUStats.OnlineCPUs
	if cpus == 0 {
		cpus = 1
	}
	cpuPercent := 0.0
	if systemDelta > 0 && cpuDelta > 0 {
		cpuPercent = (float64(cpuDelta) / float64(systemDelta)) * float64(cpus) * 100
	}
	return memory, cpuPercent, nil
}

func (d *dockerClient) logs(ctx context.Context, name string, tail int) (string, error) {
	query := url.Values{
		"stdout":     {"true"},
		"stderr":     {"true"},
		"timestamps": {"true"},
		"tail":       {strconv.Itoa(tail)},
	}
	endpoint := d.apiPath("/containers/"+url.PathEscape(name)+"/logs") + "?" + query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+endpoint, nil)
	if err != nil {
		return "", err
	}
	resp, err := d.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return "", fmt.Errorf("container logs: %s", strings.TrimSpace(string(data)))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return "", err
	}
	return demuxDockerLogs(data), nil
}

func demuxDockerLogs(data []byte) string {
	var output bytes.Buffer
	for len(data) >= 8 {
		if data[1] != 0 || data[2] != 0 || data[3] != 0 {
			return string(data)
		}
		size := int(binary.BigEndian.Uint32(data[4:8]))
		if size < 0 || len(data) < 8+size {
			return string(data)
		}
		output.Write(data[8 : 8+size])
		data = data[8+size:]
	}
	if output.Len() == 0 {
		return string(data)
	}
	if len(data) > 0 {
		output.Write(data)
	}
	return output.String()
}

type dockerWaitResponse struct {
	StatusCode int64 `json:"StatusCode"`
	Error      *struct {
		Message string `json:"Message"`
	} `json:"Error"`
}

func (d *dockerClient) waitContainer(ctx context.Context, name string) (int64, error) {
	query := url.Values{"condition": {"not-running"}}
	var result dockerWaitResponse
	if err := d.do(ctx, http.MethodPost, "/containers/"+url.PathEscape(name)+"/wait", query, nil, &result, true); err != nil {
		return 0, err
	}
	if result.Error != nil && strings.TrimSpace(result.Error.Message) != "" {
		return result.StatusCode, errors.New(result.Error.Message)
	}
	return result.StatusCode, nil
}

func (d *dockerClient) renameContainer(ctx context.Context, name, newName string) error {
	query := url.Values{"name": {newName}}
	return d.do(ctx, http.MethodPost, "/containers/"+url.PathEscape(name)+"/rename", query, nil, nil, true)
}

func (d *dockerClient) removeImage(ctx context.Context, image string) error {
	query := url.Values{"force": {"false"}, "noprune": {"false"}}
	err := d.do(ctx, http.MethodDelete, "/images/"+url.PathEscape(image), query, nil, nil, true)
	if isDockerNotFound(err) {
		return nil
	}
	return err
}
