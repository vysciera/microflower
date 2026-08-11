package runtime

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"microflower/internal/proto"
)

const (
	maxContainerSourceArchiveBytes = 256 << 20
	maxContainerSourceExtractBytes = 1 << 30
	maxContainerSourceFiles        = 50000
)

func localBuildImageRef(applicationID, releaseID string) string {
	applicationID = strings.TrimPrefix(strings.TrimSpace(applicationID), "app_")
	releaseID = strings.TrimPrefix(strings.TrimSpace(releaseID), "rel_")
	return "microgarden.local/" + applicationID + ":" + releaseID
}

func (a *Agent) safeContainerSourcePath(applicationID, raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", errors.New("container ZIP release has no source artifact path")
	}
	base := filepath.Join(a.config.DataRoot, "releases", applicationID)
	if !filepath.IsAbs(raw) {
		raw = filepath.Join(a.config.DataRoot, raw)
	}
	baseResolved, err := filepath.EvalSymlinks(base)
	if err != nil {
		return "", errors.New("application release directory does not exist")
	}
	targetResolved, err := filepath.EvalSymlinks(raw)
	if err != nil {
		return "", errors.New("container ZIP source artifact does not exist")
	}
	rel, err := filepath.Rel(baseResolved, targetResolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return "", errors.New("container ZIP source path escapes its application release directory")
	}
	info, err := os.Stat(targetResolved)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("container ZIP source artifact must be a regular file")
	}
	if info.Size() > maxContainerSourceArchiveBytes {
		return "", errors.New("container ZIP source archive is too large")
	}
	return targetResolved, nil
}

func verifySourceDigest(path, expected string) error {
	expected = strings.TrimSpace(expected)
	if expected == "" {
		return nil
	}
	if !strings.HasPrefix(expected, "sha256:") || len(expected) != len("sha256:")+64 {
		return errors.New("container ZIP source digest must use sha256:<digest>")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	hasher := sha256.New()
	if _, err := io.Copy(hasher, io.LimitReader(file, maxContainerSourceArchiveBytes+1)); err != nil {
		return err
	}
	actual := "sha256:" + hex.EncodeToString(hasher.Sum(nil))
	if actual != strings.ToLower(expected) {
		return errors.New("container ZIP source digest does not match uploaded artifact")
	}
	return nil
}

func (a *Agent) buildContainerSource(ctx context.Context, spec proto.ApplicationSpec, image string) (string, error) {
	archivePath, err := a.safeContainerSourcePath(spec.ID, spec.Release.ArtifactPath)
	if err != nil {
		return "", err
	}
	if err := verifySourceDigest(archivePath, spec.Release.Digest); err != nil {
		return "", err
	}
	buildRoot := filepath.Join(a.config.DataRoot, "agent", "builds")
	workDir, err := os.MkdirTemp(buildRoot, "build-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(workDir)
	reportJob(ctx, "extracting", "extracting container source archive")
	contextRoot, err := extractContainerSourceArchive(archivePath, workDir)
	if err != nil {
		return "", err
	}

	reportJob(ctx, "building", "building local container image")
	logTail, err := a.runContainerBuild(ctx, contextRoot, image)
	if err != nil {
		if strings.TrimSpace(logTail) != "" {
			return logTail, fmt.Errorf("build container ZIP: %w: %s", err, logTail)
		}
		return "", fmt.Errorf("build container ZIP: %w", err)
	}
	if !a.docker.imageExists(ctx, image) {
		return logTail, errors.New("container ZIP build completed without producing the expected image")
	}
	return logTail, nil
}

func extractContainerSourceArchive(archivePath, destination string) (string, error) {
	reader, err := zip.OpenReader(archivePath)
	if err != nil {
		return "", errors.New("container release must be a valid ZIP archive")
	}
	defer reader.Close()
	if len(reader.File) == 0 {
		return "", errors.New("container release archive is empty")
	}
	if len(reader.File) > maxContainerSourceFiles {
		return "", fmt.Errorf("container release contains more than %d files", maxContainerSourceFiles)
	}
	cleanDestination := filepath.Clean(destination)
	var total int64
	for _, entry := range reader.File {
		if strings.Contains(entry.Name, "\\") {
			return "", errors.New("container release contains an unsafe path")
		}
		name := filepath.Clean(filepath.FromSlash(entry.Name))
		if name == "." || filepath.IsAbs(name) || name == ".." || strings.HasPrefix(name, ".."+string(os.PathSeparator)) {
			return "", errors.New("container release contains an unsafe path")
		}
		if ignorableContainerArchiveEntry(name) {
			continue
		}
		mode := entry.FileInfo().Mode()
		if mode&os.ModeSymlink != 0 || (!entry.FileInfo().IsDir() && !mode.IsRegular()) {
			return "", errors.New("container release may contain only regular files and directories")
		}
		target := filepath.Join(cleanDestination, name)
		rel, err := filepath.Rel(cleanDestination, target)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
			return "", errors.New("container release contains a path outside its archive root")
		}
		if entry.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return "", err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return "", err
		}
		source, err := entry.Open()
		if err != nil {
			return "", err
		}
		perm := os.FileMode(0o644)
		if mode.Perm()&0o111 != 0 {
			perm = 0o755
		}
		output, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
		if err != nil {
			source.Close()
			return "", err
		}
		remaining := int64(maxContainerSourceExtractBytes) - total
		if remaining <= 0 {
			output.Close()
			source.Close()
			return "", errors.New("container release expands beyond the allowed size")
		}
		count, copyErr := io.Copy(output, io.LimitReader(source, remaining+1))
		closeErr := errors.Join(output.Close(), source.Close())
		if copyErr != nil || closeErr != nil {
			return "", errors.Join(copyErr, closeErr)
		}
		total += count
		if total > maxContainerSourceExtractBytes {
			return "", errors.New("container release expands beyond the allowed size")
		}
	}
	return detectBuildContextRoot(cleanDestination)
}

func ignorableContainerArchiveEntry(name string) bool {
	slash := filepath.ToSlash(filepath.Clean(name))
	return slash == "__MACOSX" || strings.HasPrefix(slash, "__MACOSX/") || filepath.Base(slash) == ".DS_Store"
}

func detectBuildContextRoot(root string) (string, error) {
	if info, err := os.Stat(filepath.Join(root, "Dockerfile")); err == nil && info.Mode().IsRegular() {
		return root, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	var candidate string
	for _, entry := range entries {
		if !entry.IsDir() {
			return "", errors.New("container release must contain Dockerfile at the ZIP root or inside one top-level directory")
		}
		if candidate != "" {
			return "", errors.New("container release must contain Dockerfile at the ZIP root or inside one top-level directory")
		}
		candidate = filepath.Join(root, entry.Name())
	}
	if candidate == "" {
		return "", errors.New("container release archive is empty")
	}
	info, err := os.Stat(filepath.Join(candidate, "Dockerfile"))
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("container release must contain Dockerfile at the ZIP root or inside one top-level directory")
	}
	return candidate, nil
}

type buildTail struct {
	value string
}

func (b *buildTail) Write(data []byte) (int, error) {
	b.value += string(data)
	if len(b.value) > 12000 {
		b.value = b.value[len(b.value)-12000:]
	}
	return len(data), nil
}

type buildOutputWriter struct {
	ctx  context.Context
	tail *buildTail
}

func (w *buildOutputWriter) Write(data []byte) (int, error) {
	n, err := w.tail.Write(data)
	text := strings.TrimSpace(strings.ReplaceAll(string(data), "\r", "\n"))
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if len(line) > 2000 {
			line = line[:2000]
		}
		reportJobOutput(w.ctx, "building", line)
	}
	return n, err
}

func environmentWithOverrides(base []string, overrides map[string]string) []string {
	result := make([]string, 0, len(base)+len(overrides))
	for _, item := range base {
		key, _, found := strings.Cut(item, "=")
		if found {
			if _, replace := overrides[key]; replace {
				continue
			}
		}
		result = append(result, item)
	}
	for key, value := range overrides {
		result = append(result, key+"="+value)
	}
	return result
}

func (a *Agent) runContainerBuild(ctx context.Context, contextRoot, image string) (string, error) {
	buildCtx, cancel := context.WithTimeout(ctx, a.config.BuildTimeout)
	defer cancel()
	tail := &buildTail{}
	command := exec.CommandContext(
		buildCtx,
		a.config.DockerBinary,
		"build",
		"--tag", image,
		"--label", "io.microgarden.managed=true",
		"--label", "io.microgarden.source=container-zip",
		"--file", "Dockerfile",
		".",
	)
	command.Dir = contextRoot
	output := &buildOutputWriter{ctx: buildCtx, tail: tail}
	command.Stdout = output
	command.Stderr = output

	// The systemd service intentionally protects /root. Docker's CLI normally
	// resolves its client configuration beneath $HOME/.docker, which makes a
	// source build fail before it reaches the daemon when HOME remains /root.
	// Give every source build an isolated writable client home/config under the
	// Microflower-managed build tree instead. Runtime application secrets are
	// never copied into this directory or passed to docker build.
	dockerStateRoot, err := os.MkdirTemp(filepath.Join(a.config.DataRoot, "agent", "builds"), "docker-state-")
	if err != nil {
		return "", fmt.Errorf("prepare Docker build client state: %w", err)
	}
	defer os.RemoveAll(dockerStateRoot)
	dockerConfig := filepath.Join(dockerStateRoot, ".docker")
	if err := os.MkdirAll(dockerConfig, 0o700); err != nil {
		return "", fmt.Errorf("prepare Docker build client config: %w", err)
	}
	command.Env = environmentWithOverrides(os.Environ(), map[string]string{
		"HOME":          dockerStateRoot,
		"DOCKER_CONFIG": dockerConfig,
		"TMPDIR":        dockerStateRoot,
	})

	if err := command.Run(); err != nil {
		if errors.Is(buildCtx.Err(), context.DeadlineExceeded) {
			return strings.TrimSpace(tail.value), fmt.Errorf("Docker build exceeded %s", a.config.BuildTimeout)
		}
		return strings.TrimSpace(tail.value), err
	}
	return strings.TrimSpace(tail.value), nil
}
