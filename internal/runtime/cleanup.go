package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"microflower/internal/proto"
)

type managedImageMarker struct {
	Image    string    `json:"image"`
	PulledAt time.Time `json:"pulled_at"`
}

func (a *Agent) imageMarkerDir() string {
	return filepath.Join(a.config.DataRoot, "agent", "images")
}

func (a *Agent) markManagedImage(image string) {
	image = strings.TrimSpace(image)
	if image == "" {
		return
	}
	sum := sha256.Sum256([]byte(image))
	path := filepath.Join(a.imageMarkerDir(), hex.EncodeToString(sum[:])+".json")
	data, _ := json.Marshal(managedImageMarker{Image: image, PulledAt: time.Now().UTC()})
	_ = os.WriteFile(path, data, 0o600)
}

func (a *Agent) cleanupManagedImages(ctx context.Context, knownImages map[string]bool) (int, error) {
	entries, err := os.ReadDir(a.imageMarkerDir())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		markerPath := filepath.Join(a.imageMarkerDir(), entry.Name())
		data, err := os.ReadFile(markerPath)
		if err != nil {
			continue
		}
		var marker managedImageMarker
		if json.Unmarshal(data, &marker) != nil || strings.TrimSpace(marker.Image) == "" {
			continue
		}
		if knownImages[marker.Image] {
			continue
		}
		if err := a.docker.removeImage(ctx, marker.Image); err != nil {
			// Docker refuses removal when another container still uses the image.
			// Keep the marker and try again during a later cleanup.
			continue
		}
		_ = os.Remove(markerPath)
		removed++
	}
	return removed, nil
}

func (a *Agent) cleanupEphemeralContainers(ctx context.Context) (int, error) {
	items, err := a.docker.listManagedContainers(ctx)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, item := range items {
		remove := item.Labels["io.microgarden.ephemeral"] == "true"
		for _, name := range item.Names {
			clean := strings.TrimPrefix(name, "/")
			if strings.HasSuffix(clean, "-candidate") {
				remove = true
			}
			if strings.HasSuffix(clean, "-previous") {
				applicationID := item.Labels["io.microgarden.application"]
				if applicationID != "" {
					if _, err := a.docker.inspectContainer(ctx, containerName(applicationID)); err == nil {
						remove = true
					}
				}
			}
		}
		if !remove {
			continue
		}
		_ = a.docker.stopContainer(ctx, item.ID, 2)
		if err := a.docker.removeContainer(ctx, item.ID, true); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

func (a *Agent) cleanupLocked(ctx context.Context, known []string, wanted map[string]bool) proto.CleanupReport {
	report := proto.CleanupReport{CompletedAt: time.Now().UTC()}
	knownSet := make(map[string]bool, len(known))
	for _, image := range known {
		if value := strings.TrimSpace(image); value != "" {
			knownSet[value] = true
		}
	}
	if count, err := a.cleanupEphemeralContainers(ctx); err == nil {
		report.RemovedContainers += count
	}
	if wanted != nil {
		beforeContainers, _ := a.docker.listManagedContainers(ctx)
		_ = a.pruneContainers(ctx, wanted)
		afterContainers, _ := a.docker.listManagedContainers(ctx)
		if len(beforeContainers) > len(afterContainers) {
			report.RemovedContainers += len(beforeContainers) - len(afterContainers)
		}
		beforeNetworks, _ := a.docker.listManagedNetworks(ctx)
		_ = a.pruneNetworks(ctx, wanted)
		afterNetworks, _ := a.docker.listManagedNetworks(ctx)
		if len(beforeNetworks) > len(afterNetworks) {
			report.RemovedNetworks += len(beforeNetworks) - len(afterNetworks)
		}
	}
	if count, err := a.cleanupManagedImages(ctx, knownSet); err == nil {
		report.RemovedImages = count
	}
	for applicationID := range wanted {
		if count, err := a.pruneSnapshots(applicationID); err == nil {
			report.RemovedSnapshots += count
		}
	}
	a.stateMu.Lock()
	a.lastCleanup = report.CompletedAt
	a.stateMu.Unlock()
	return report
}

func (a *Agent) Cleanup(ctx context.Context, known []string) proto.CleanupReport {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stateMu.RLock()
	wanted := make(map[string]bool, len(a.specs))
	for id := range a.specs {
		wanted[id] = true
	}
	a.stateMu.RUnlock()
	return a.cleanupLocked(ctx, known, wanted)
}
