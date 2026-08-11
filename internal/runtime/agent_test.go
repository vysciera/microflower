package runtime

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"microflower/internal/proto"
)

func TestRenderCaddyfileRoutesPublicAndPrivateApplications(t *testing.T) {
	specs := []proto.ApplicationSpec{
		{ID: "app_aaaaaaaaaaaaaaaaaaaaaaaa", Name: "Garden", RuntimeType: "static", DesiredState: "running", Visibility: "public", Domains: []proto.DomainSpec{{Hostname: "garden.neworigami.com", Enabled: true}}},
		{ID: "app_bbbbbbbbbbbbbbbbbbbbbbbb", Name: "Private", RuntimeType: "container", DesiredState: "running", Visibility: "private", Domains: []proto.DomainSpec{{Hostname: "private.neworigami.com", Enabled: true}}},
	}
	statuses := map[string]proto.RuntimeStatus{
		specs[0].ID: {ApplicationID: specs[0].ID, State: "running"},
		specs[1].ID: {ApplicationID: specs[1].ID, State: "running"},
	}
	value := renderManagedCaddyfile("apps.survanity.com", "app:8080", specs, statuses)
	for _, expected := range []string{
		"apps.survanity.com {",
		"garden.neworigami.com {",
		"reverse_proxy microgarden-aaaaaaaaaaaaaaaaaaaaaaaa:8080",
		"private.neworigami.com {",
		"respond \"not found\" 404",
	} {
		if !strings.Contains(value, expected) {
			t.Fatalf("rendered Caddyfile missing %q:\n%s", expected, value)
		}
	}
}

func TestValidateSpecRejectsUnsafeInput(t *testing.T) {
	valid := proto.ApplicationSpec{ID: "app_aaaaaaaaaaaaaaaaaaaaaaaa", RuntimeType: "container", PersistentPath: "/data", DesiredState: "running", Visibility: "public", Domains: []proto.DomainSpec{{Hostname: "garden.neworigami.com", Enabled: true}}}
	if err := validateSpec(valid); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	invalid := valid
	invalid.Domains = []proto.DomainSpec{{Hostname: "https://garden.neworigami.com", Enabled: true}}
	if err := validateSpec(invalid); err == nil {
		t.Fatal("expected invalid hostname to be rejected")
	}
}

func TestSafeStaticPathIsScopedToApplication(t *testing.T) {
	root := t.TempDir()
	appID := "app_aaaaaaaaaaaaaaaaaaaaaaaa"
	site := filepath.Join(root, "releases", appID, "static-one", "site")
	if err := os.MkdirAll(site, 0o755); err != nil {
		t.Fatal(err)
	}
	agent := &Agent{config: Config{DataRoot: root}}
	resolved, err := agent.safeStaticPath(appID, site)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := filepath.EvalSymlinks(site)
	if err != nil {
		t.Fatal(err)
	}
	if resolved != expected {
		t.Fatalf("resolved path = %q, want %q", resolved, expected)
	}
	outside := filepath.Join(root, "elsewhere")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := agent.safeStaticPath(appID, outside); err == nil {
		t.Fatal("expected path outside release root to fail")
	}
}

func TestDockerHostPathMapsFromAgentRoot(t *testing.T) {
	agent := &Agent{config: Config{
		DataRoot:       "/srv/microgarden",
		DockerDataRoot: "/Users/test/microgarden/.microgarden-local",
	}}
	got, err := agent.dockerHostPath("/srv/microgarden/releases/app_aaaaaaaaaaaaaaaaaaaaaaaa/rel_test/site")
	if err != nil {
		t.Fatal(err)
	}
	want := "/Users/test/microgarden/.microgarden-local/releases/app_aaaaaaaaaaaaaaaaaaaaaaaa/rel_test/site"
	if got != want {
		t.Fatalf("docker path = %q, want %q", got, want)
	}
	if _, err := agent.dockerHostPath("/tmp/outside"); err == nil {
		t.Fatal("expected path outside data root to fail")
	}
}

func TestStaticRuntimeUsesDockerHostRootForBind(t *testing.T) {
	dataRoot := t.TempDir()
	appID := "app_aaaaaaaaaaaaaaaaaaaaaaaa"
	releaseID := "rel_bbbbbbbbbbbbbbbbbbbbbbbb"
	site := filepath.Join(dataRoot, "releases", appID, releaseID, "site")
	if err := os.MkdirAll(site, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(site, "index.html"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	agent := &Agent{config: Config{
		DataRoot:       dataRoot,
		DockerDataRoot: "/host/microgarden",
		StaticImage:    "microgarden:test",
	}}
	spec := proto.ApplicationSpec{
		ID:          appID,
		RuntimeType: "static",
		Release: &proto.ReleaseSpec{
			ID:           releaseID,
			Kind:         "static",
			ArtifactPath: site,
		},
	}
	_, binds, _, err := agent.runtimeDefinition(spec)
	if err != nil {
		t.Fatal(err)
	}
	want := "/host/microgarden/releases/" + appID + "/" + releaseID + "/site:/site:ro"
	if len(binds) != 1 || binds[0] != want {
		t.Fatalf("binds = %#v, want %q", binds, want)
	}
}

func TestGHCRCredentialIsReadOnlyAtPullTime(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "ghcr_token")
	if err := os.WriteFile(tokenFile, []byte("secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	agent := &Agent{config: Config{GHCRUsername: "octocat", GHCRTokenFile: tokenFile}}
	credential, err := agent.registryCredential("ghcr.io/example/private:v1")
	if err != nil {
		t.Fatal(err)
	}
	if credential == nil || credential.Username != "octocat" || credential.Password != "secret-token" || credential.ServerAddress != "ghcr.io" {
		t.Fatalf("unexpected credential: %#v", credential)
	}
	publicCredential, err := agent.registryCredential("docker.io/library/alpine:latest")
	if err != nil || publicCredential != nil {
		t.Fatalf("non-GHCR image should not receive GHCR credentials: %#v %v", publicCredential, err)
	}
}

func TestRegistryAuthHeaderUsesDockerFormat(t *testing.T) {
	header, err := registryAuthHeader(&registryCredential{Username: "octocat", Password: "secret", ServerAddress: "ghcr.io"})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.URLEncoding.DecodeString(header)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]string
	if err := json.Unmarshal(decoded, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["username"] != "octocat" || payload["password"] != "secret" || payload["serveraddress"] != "ghcr.io" {
		t.Fatalf("unexpected registry auth payload: %#v", payload)
	}
}

func TestDemuxDockerLogs(t *testing.T) {
	frame := func(stream byte, text string) []byte {
		payload := []byte(text)
		value := make([]byte, 8+len(payload))
		value[0] = stream
		value[4] = byte(len(payload) >> 24)
		value[5] = byte(len(payload) >> 16)
		value[6] = byte(len(payload) >> 8)
		value[7] = byte(len(payload))
		copy(value[8:], payload)
		return value
	}
	input := append(frame(1, "hello\n"), frame(2, "error\n")...)
	if got := demuxDockerLogs(input); got != "hello\nerror\n" {
		t.Fatalf("demux = %q", got)
	}
}

func TestStaticContainerPayloadUsesBundledRuntime(t *testing.T) {
	spec := proto.ApplicationSpec{
		ID:          "app_aaaaaaaaaaaaaaaaaaaaaaaa",
		RuntimeType: "static",
		Release:     &proto.ReleaseSpec{ID: "rel_bbbbbbbbbbbbbbbbbbbbbbbb", Kind: "static"},
	}
	agent := &Agent{config: Config{MemoryLimitBytes: 512 * 1024 * 1024, NanoCPUs: 1_000_000_000, PidsLimit: 256}}
	payload := agent.containerPayload(spec, "microgarden:test", "mgnet-test", []string{"/release:/site:ro"}, nil)
	entrypoint, ok := payload["Entrypoint"].([]string)
	if !ok || len(entrypoint) != 1 || entrypoint[0] != "/usr/local/bin/microflower-static" {
		t.Fatalf("unexpected static entrypoint: %#v", payload["Entrypoint"])
	}
	if _, ok := payload["Cmd"]; ok {
		t.Fatal("static runtime should rely on its explicit entrypoint, not image command")
	}
}

func TestContainerRuntimeUsesConfiguredPersistentPath(t *testing.T) {
	dataRoot := t.TempDir()
	appID := "app_aaaaaaaaaaaaaaaaaaaaaaaa"
	agent := &Agent{config: Config{
		DataRoot:       dataRoot,
		DockerDataRoot: "/host/microgarden",
	}}
	spec := proto.ApplicationSpec{
		ID:             appID,
		RuntimeType:    "container",
		PersistentPath: "/app/data",
		Release: &proto.ReleaseSpec{
			ID:       "rel_bbbbbbbbbbbbbbbbbbbbbbbb",
			Kind:     "container",
			ImageRef: "example.test/app:v1",
		},
	}
	_, binds, _, err := agent.runtimeDefinition(spec)
	if err != nil {
		t.Fatal(err)
	}
	want := "/host/microgarden/applications/" + appID + "/data:/app/data"
	if len(binds) != 1 || binds[0] != want {
		t.Fatalf("binds = %#v, want %q", binds, want)
	}
}

func TestAssessDeclaredVolumesRequiresManagedMatch(t *testing.T) {
	if warnings, err := assessDeclaredVolumes(map[string]any{"/app/data": map[string]any{}}, "/app/data"); err != nil || len(warnings) != 0 {
		t.Fatalf("matching declared volume rejected: warnings=%#v err=%v", warnings, err)
	}
	warnings, err := assessDeclaredVolumes(map[string]any{"/app/data": map[string]any{}}, "/data")
	if err == nil || len(warnings) < 1 || !strings.Contains(err.Error(), "/app/data") {
		t.Fatalf("expected actionable mismatch: warnings=%#v err=%v", warnings, err)
	}
	warnings, err = assessDeclaredVolumes(map[string]any{"/app/data": map[string]any{}, "/cache": map[string]any{}}, "/app/data")
	if err == nil || len(warnings) != 1 || !strings.Contains(err.Error(), "/cache") {
		t.Fatalf("expected unmanaged-volume rejection: warnings=%#v err=%v", warnings, err)
	}
}

func TestValidatePersistentMountPathRejectsReservedPaths(t *testing.T) {
	for _, value := range []string{"/run/secrets", "/proc/data", "/tmp/state", "/", "relative/data"} {
		if err := validatePersistentMountPath(value); err == nil {
			t.Fatalf("expected %q to be rejected", value)
		}
	}
	if err := validatePersistentMountPath("/var/lib/project"); err != nil {
		t.Fatalf("valid persistent path rejected: %v", err)
	}
}
