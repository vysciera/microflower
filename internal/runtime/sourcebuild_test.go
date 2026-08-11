package runtime

import (
	"archive/zip"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeSourceBuildZip(t *testing.T, entries map[string]string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.zip")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer := zip.NewWriter(file)
	for name, content := range entries {
		entry, err := writer.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestExtractContainerSourceArchiveDetectsWrappedContext(t *testing.T) {
	archive := writeSourceBuildZip(t, map[string]string{
		"project/Dockerfile": "FROM scratch\n",
		"project/bin/run.sh": "#!/bin/sh\n",
	})
	destination := t.TempDir()
	contextRoot, err := extractContainerSourceArchive(archive, destination)
	if err != nil {
		t.Fatal(err)
	}
	if contextRoot != filepath.Join(destination, "project") {
		t.Fatalf("context root = %q", contextRoot)
	}
	if _, err := os.Stat(filepath.Join(contextRoot, "Dockerfile")); err != nil {
		t.Fatal(err)
	}
}

func TestExtractContainerSourceArchiveRejectsTraversal(t *testing.T) {
	archive := writeSourceBuildZip(t, map[string]string{"../Dockerfile": "FROM scratch\n"})
	if _, err := extractContainerSourceArchive(archive, t.TempDir()); err == nil || !strings.Contains(err.Error(), "unsafe") {
		t.Fatalf("expected unsafe path rejection, got %v", err)
	}
}

func TestLocalBuildImageRefMatchesControlPlaneConvention(t *testing.T) {
	got := localBuildImageRef("app_aaaaaaaaaaaaaaaaaaaaaaaa", "rel_bbbbbbbbbbbbbbbbbbbbbbbb")
	want := "microgarden.local/aaaaaaaaaaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbbbbbbbbbb"
	if got != want {
		t.Fatalf("local image ref = %q, want %q", got, want)
	}
}

func TestRunContainerBuildUsesDockerCLIWithoutRuntimeSecrets(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	argsFile := filepath.Join(binDir, "args.txt")
	script := filepath.Join(binDir, "docker")
	body := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$ARGS_FILE\"\nprintf 'HOME=%s\\nDOCKER_CONFIG=%s\\nTMPDIR=%s\\n' \"$HOME\" \"$DOCKER_CONFIG\" \"$TMPDIR\" > \"$ENV_FILE\"\necho build-ok\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	envFile := filepath.Join(binDir, "env.txt")
	t.Setenv("ARGS_FILE", argsFile)
	t.Setenv("ENV_FILE", envFile)
	t.Setenv("HOME", "/root")
	agent := &Agent{config: Config{DockerBinary: script, BuildTimeout: time.Minute, DataRoot: root}}
	if err := os.MkdirAll(filepath.Join(root, "agent", "builds"), 0o700); err != nil {
		t.Fatal(err)
	}
	logTail, err := agent.runContainerBuild(context.Background(), root, "microgarden.local/test:one")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logTail, "build-ok") {
		t.Fatalf("unexpected build log %q", logTail)
	}
	args, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	value := string(args)
	for _, expected := range []string{"build", "--tag", "microgarden.local/test:one", "--file", "Dockerfile"} {
		if !strings.Contains(value, expected) {
			t.Fatalf("docker args missing %q: %s", expected, value)
		}
	}
	environment, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	envValue := string(environment)
	if strings.Contains(envValue, "HOME=/root") {
		t.Fatalf("Docker build inherited protected root HOME: %s", envValue)
	}
	for _, expected := range []string{"HOME=" + root + string(os.PathSeparator) + "agent" + string(os.PathSeparator) + "builds", "DOCKER_CONFIG=", "TMPDIR="} {
		if !strings.Contains(envValue, expected) {
			t.Fatalf("Docker build environment missing %q: %s", expected, envValue)
		}
	}
}

func TestExtractContainerSourceArchiveIgnoresMacOSMetadata(t *testing.T) {
	archive := writeSourceBuildZip(t, map[string]string{
		"project/Dockerfile":            "FROM scratch\n",
		"project/app.txt":               "ok",
		"project/.DS_Store":             "metadata",
		"__MACOSX/project/._Dockerfile": "metadata",
	})
	root, err := extractContainerSourceArchive(archive, t.TempDir())
	if err != nil {
		t.Fatalf("extract source with macOS metadata: %v", err)
	}
	if filepath.Base(root) != "project" {
		t.Fatalf("context root = %q, want project", root)
	}
	if _, err := os.Stat(filepath.Join(root, ".DS_Store")); !os.IsNotExist(err) {
		t.Fatalf(".DS_Store should not be extracted, stat err=%v", err)
	}
}
