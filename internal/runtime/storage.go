package runtime

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"microflower/internal/proto"
)

func snapshotToken() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

func (a *Agent) applicationDataDir(applicationID string) string {
	return filepath.Join(a.config.DataRoot, "applications", applicationID, "data")
}

func (a *Agent) snapshotRoot(applicationID string) string {
	return filepath.Join(a.config.DataRoot, "applications", applicationID, "snapshots")
}

func directorySize(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		if info, infoErr := entry.Info(); infoErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func (a *Agent) createSnapshot(applicationID, reason, releaseID, configHash string) (proto.SnapshotInfo, error) {
	if !applicationIDPattern.MatchString(applicationID) {
		return proto.SnapshotInfo{}, errors.New("invalid application id")
	}
	dataDir := a.applicationDataDir(applicationID)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return proto.SnapshotInfo{}, err
	}
	root := a.snapshotRoot(applicationID)
	if err := os.MkdirAll(root, 0o700); err != nil {
		return proto.SnapshotInfo{}, err
	}
	created := time.Now().UTC()
	id := "snap_" + created.Format("20060102T150405Z") + "_" + snapshotToken()
	snapshotDir := filepath.Join(root, id)
	if err := os.Mkdir(snapshotDir, 0o700); err != nil {
		return proto.SnapshotInfo{}, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(snapshotDir)
		}
	}()
	archivePath := filepath.Join(snapshotDir, "data.tar.gz")
	file, err := os.OpenFile(archivePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return proto.SnapshotInfo{}, err
	}
	gzipWriter := gzip.NewWriter(file)
	tarWriter := tar.NewWriter(gzipWriter)
	walkErr := filepath.Walk(dataDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(dataDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		link := ""
		if info.Mode()&os.ModeSymlink != 0 {
			link, err = os.Readlink(path)
			if err != nil {
				return err
			}
			if filepath.IsAbs(link) {
				return errors.New("persistent data contains an absolute symlink; snapshot refused")
			}
			resolved := filepath.Clean(filepath.Join(filepath.Dir(path), link))
			relTarget, relErr := filepath.Rel(dataDir, resolved)
			if relErr != nil || relTarget == ".." || strings.HasPrefix(relTarget, ".."+string(os.PathSeparator)) {
				return errors.New("persistent data contains a symlink escaping the managed data directory; snapshot refused")
			}
		}
		header, err := tar.FileInfoHeader(info, link)
		if err != nil {
			return err
		}
		header.Name = filepath.ToSlash(rel)
		if err := tarWriter.WriteHeader(header); err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		source, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tarWriter, source)
		closeErr := source.Close()
		return errors.Join(copyErr, closeErr)
	})
	closeErr := errors.Join(tarWriter.Close(), gzipWriter.Close(), file.Close())
	if walkErr != nil || closeErr != nil {
		return proto.SnapshotInfo{}, errors.Join(walkErr, closeErr)
	}
	stat, err := os.Stat(archivePath)
	if err != nil {
		return proto.SnapshotInfo{}, err
	}
	info := proto.SnapshotInfo{ID: id, ApplicationID: applicationID, Reason: cleanSnapshotReason(reason), ReleaseID: releaseID, ConfigHash: configHash, SizeBytes: stat.Size(), CreatedAt: created}
	encoded, _ := json.MarshalIndent(info, "", "  ")
	if err := os.WriteFile(filepath.Join(snapshotDir, "manifest.json"), encoded, 0o600); err != nil {
		return proto.SnapshotInfo{}, err
	}
	cleanup = false
	_, _ = a.pruneSnapshots(applicationID)
	return info, nil
}

func cleanSnapshotReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return "manual"
	}
	if len(reason) > 200 {
		reason = reason[:200]
	}
	return reason
}

func (a *Agent) listSnapshots(applicationID string) ([]proto.SnapshotInfo, error) {
	root := a.snapshotRoot(applicationID)
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return []proto.SnapshotInfo{}, nil
	}
	if err != nil {
		return nil, err
	}
	items := []proto.SnapshotInfo{}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "snap_") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, entry.Name(), "manifest.json"))
		if err != nil {
			continue
		}
		var item proto.SnapshotInfo
		if json.Unmarshal(data, &item) == nil && item.ApplicationID == applicationID && item.ID == entry.Name() {
			items = append(items, item)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].CreatedAt.After(items[j].CreatedAt) })
	return items, nil
}

func (a *Agent) Storage(applicationID string) (proto.StorageInfo, error) {
	a.stateMu.RLock()
	spec, ok := a.specs[applicationID]
	a.stateMu.RUnlock()
	if !ok {
		return proto.StorageInfo{}, errors.New("application has not been reconciled")
	}
	snapshots, err := a.listSnapshots(applicationID)
	if err != nil {
		return proto.StorageInfo{}, err
	}
	var snapshotBytes int64
	for _, item := range snapshots {
		snapshotBytes += item.SizeBytes
	}
	hostPath, _ := a.dockerHostPath(a.applicationDataDir(applicationID))
	return proto.StorageInfo{
		ApplicationID: applicationID, ContainerPath: spec.PersistentPath, HostPath: hostPath,
		DataBytes: directorySize(a.applicationDataDir(applicationID)), SnapshotBytes: snapshotBytes,
		SnapshotRetention: a.config.SnapshotRetention, Snapshots: snapshots,
	}, nil
}

func (a *Agent) Snapshot(ctx context.Context, applicationID, reason string) (proto.SnapshotInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	spec, ok := a.specs[applicationID]
	if !ok {
		return proto.SnapshotInfo{}, errors.New("application has not been reconciled")
	}
	if spec.RuntimeType != "container" {
		return proto.SnapshotInfo{}, errors.New("snapshots are available only for container applications")
	}
	name := containerName(applicationID)
	container, inspectErr := a.docker.inspectContainer(ctx, name)
	wasRunning := inspectErr == nil && container.State.Running
	if wasRunning {
		reportJob(ctx, "stopping", "stopping runtime for consistent snapshot")
		if err := a.docker.stopContainer(ctx, name, 15); err != nil {
			return proto.SnapshotInfo{}, err
		}
	}
	releaseID := ""
	if spec.Release != nil {
		releaseID = spec.Release.ID
	}
	reportJob(ctx, "snapshotting", "writing application data snapshot")
	item, err := a.createSnapshot(applicationID, reason, releaseID, spec.ConfigHash)
	if wasRunning {
		if startErr := a.docker.startContainer(ctx, name); err == nil && startErr != nil {
			err = startErr
		}
	}
	return item, err
}

func (a *Agent) RestoreSnapshot(ctx context.Context, applicationID, snapshotID string) (proto.SnapshotInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	spec, ok := a.specs[applicationID]
	if !ok {
		return proto.SnapshotInfo{}, errors.New("application has not been reconciled")
	}
	if spec.RuntimeType != "container" {
		return proto.SnapshotInfo{}, errors.New("snapshot restore is available only for container applications")
	}
	container, err := a.docker.inspectContainer(ctx, containerName(applicationID))
	if err == nil && container.State.Running {
		return proto.SnapshotInfo{}, errors.New("stop the application before restoring a snapshot")
	}
	if err != nil && !isDockerNotFound(err) {
		return proto.SnapshotInfo{}, err
	}
	reportJob(ctx, "restoring", "restoring application data snapshot")
	return a.restoreSnapshotData(applicationID, snapshotID)
}

func (a *Agent) prepareSnapshotRestore(ctx context.Context, applicationID, snapshotID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	spec, ok := a.specs[applicationID]
	if !ok {
		return errors.New("application has not been reconciled")
	}
	if spec.RuntimeType != "container" {
		return errors.New("snapshot restore is available only for container applications")
	}
	name := containerName(applicationID)
	container, err := a.docker.inspectContainer(ctx, name)
	if err == nil && container.State.Running {
		reportJob(ctx, "stopping", "stopping current runtime for data rollback")
		if err := a.docker.stopContainer(ctx, name, 15); err != nil {
			return err
		}
	} else if err != nil && !isDockerNotFound(err) {
		return err
	}
	_, err = a.restoreSnapshotData(applicationID, snapshotID)
	return err
}

func (a *Agent) ResetData(ctx context.Context, applicationID string, snapshotFirst bool) (proto.DataResetResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	spec, ok := a.specs[applicationID]
	if !ok {
		return proto.DataResetResult{}, errors.New("application has not been reconciled")
	}
	if spec.RuntimeType != "container" {
		return proto.DataResetResult{}, errors.New("data reset is available only for container applications")
	}
	name := containerName(applicationID)
	container, inspectErr := a.docker.inspectContainer(ctx, name)
	wasRunning := inspectErr == nil && container.State.Running
	if inspectErr != nil && !isDockerNotFound(inspectErr) {
		return proto.DataResetResult{}, inspectErr
	}
	if wasRunning {
		reportJob(ctx, "stopping", "stopping runtime before data reset")
		if err := a.docker.stopContainer(ctx, name, 15); err != nil {
			return proto.DataResetResult{}, err
		}
	}
	snapshotID := ""
	if snapshotFirst {
		reportJob(ctx, "snapshotting", "creating pre-reset recovery snapshot")
		releaseID := ""
		if spec.Release != nil {
			releaseID = spec.Release.ID
		}
		item, err := a.createSnapshot(applicationID, "pre-reset", releaseID, spec.ConfigHash)
		if err != nil {
			if wasRunning {
				_ = a.docker.startContainer(ctx, name)
			}
			return proto.DataResetResult{}, err
		}
		snapshotID = item.ID
	}
	reportJob(ctx, "resetting", "clearing persistent application data")
	dataDir := a.applicationDataDir(applicationID)
	entries, err := os.ReadDir(dataDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		if wasRunning {
			_ = a.docker.startContainer(ctx, name)
		}
		return proto.DataResetResult{}, err
	}
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(dataDir, entry.Name())); err != nil {
			if wasRunning {
				_ = a.docker.startContainer(ctx, name)
			}
			return proto.DataResetResult{}, err
		}
	}
	if err := os.MkdirAll(dataDir, 0o777); err != nil {
		return proto.DataResetResult{}, err
	}
	if err := os.Chmod(dataDir, 0o777); err != nil {
		return proto.DataResetResult{}, err
	}
	if wasRunning {
		reportJob(ctx, "starting", "starting runtime with empty persistent data")
		if err := a.docker.startContainer(ctx, name); err != nil {
			return proto.DataResetResult{}, err
		}
		if spec.HealthPath != "" {
			reportJob(ctx, "probing", "waiting for application health after data reset")
			if err := a.probeContainer(ctx, spec.ID, name, networkName(spec.ID), spec.HealthPath, spec.HealthTimeoutSeconds); err != nil {
				return proto.DataResetResult{}, err
			}
		}
	}
	message := "persistent application data reset"
	if snapshotID != "" {
		message += "; recovery snapshot " + snapshotID
	}
	return proto.DataResetResult{SnapshotID: snapshotID, Message: message}, nil
}

func (a *Agent) restoreSnapshotData(applicationID, snapshotID string) (proto.SnapshotInfo, error) {
	items, err := a.listSnapshots(applicationID)
	if err != nil {
		return proto.SnapshotInfo{}, err
	}
	var selected *proto.SnapshotInfo
	for i := range items {
		if items[i].ID == snapshotID {
			selected = &items[i]
			break
		}
	}
	if selected == nil {
		return proto.SnapshotInfo{}, errors.New("snapshot not found")
	}
	archivePath := filepath.Join(a.snapshotRoot(applicationID), snapshotID, "data.tar.gz")
	appRoot := filepath.Join(a.config.DataRoot, "applications", applicationID)
	restoreDir := filepath.Join(appRoot, ".restore-"+snapshotToken())
	if err := os.MkdirAll(restoreDir, 0o700); err != nil {
		return proto.SnapshotInfo{}, err
	}
	defer os.RemoveAll(restoreDir)
	if err := extractSnapshotArchive(archivePath, restoreDir); err != nil {
		return proto.SnapshotInfo{}, err
	}
	dataDir := a.applicationDataDir(applicationID)
	oldDir := filepath.Join(appRoot, ".old-data-"+snapshotToken())
	if _, err := os.Stat(dataDir); err == nil {
		if err := os.Rename(dataDir, oldDir); err != nil {
			return proto.SnapshotInfo{}, err
		}
	}
	if err := os.Rename(restoreDir, dataDir); err != nil {
		_ = os.Rename(oldDir, dataDir)
		return proto.SnapshotInfo{}, err
	}
	_ = os.Chmod(dataDir, 0o777)
	_ = os.RemoveAll(oldDir)
	return *selected, nil
}

func extractSnapshotArchive(archivePath, destination string) error {
	file, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer file.Close()
	gzipReader, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gzipReader.Close()
	reader := tar.NewReader(gzipReader)
	cleanDestination := filepath.Clean(destination)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.Clean(filepath.FromSlash(header.Name))
		if name == "." || name == ".." || filepath.IsAbs(name) || strings.HasPrefix(name, ".."+string(os.PathSeparator)) {
			return errors.New("snapshot contains unsafe path")
		}
		target := filepath.Join(cleanDestination, name)
		rel, err := filepath.Rel(cleanDestination, target)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return errors.New("snapshot path escapes restore directory")
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, os.FileMode(header.Mode)&0o777); err != nil {
				return err
			}
			_ = os.Chown(target, header.Uid, header.Gid)
			_ = os.Chmod(target, os.FileMode(header.Mode)&0o777)
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				return err
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(header.Mode)&0o777)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(out, io.LimitReader(reader, header.Size))
			closeErr := out.Close()
			if copyErr != nil || closeErr != nil {
				return errors.Join(copyErr, closeErr)
			}
			_ = os.Chown(target, header.Uid, header.Gid)
			_ = os.Chmod(target, os.FileMode(header.Mode)&0o777)
		case tar.TypeSymlink:
			if filepath.IsAbs(header.Linkname) {
				return errors.New("snapshot contains absolute symlink")
			}
			linkTarget := filepath.Clean(filepath.Join(filepath.Dir(target), header.Linkname))
			relTarget, err := filepath.Rel(cleanDestination, linkTarget)
			if err != nil || relTarget == ".." || strings.HasPrefix(relTarget, ".."+string(os.PathSeparator)) {
				return errors.New("snapshot symlink escapes restore directory")
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				return err
			}
			if err := os.Symlink(header.Linkname, target); err != nil {
				return err
			}
			_ = os.Lchown(target, header.Uid, header.Gid)
		default:
			return fmt.Errorf("snapshot contains unsupported entry %q", header.Name)
		}
	}
}

func (a *Agent) pruneSnapshots(applicationID string) (int, error) {
	items, err := a.listSnapshots(applicationID)
	if err != nil {
		return 0, err
	}
	keep := a.config.SnapshotRetention
	if keep <= 0 || len(items) <= keep {
		return 0, nil
	}
	removed := 0
	for _, item := range items[keep:] {
		if err := os.RemoveAll(filepath.Join(a.snapshotRoot(applicationID), item.ID)); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}
