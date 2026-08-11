package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCreateSnapshotArchivesManagedDataAndPrunesRetention(t *testing.T) {
	root := t.TempDir()
	appID := "app_aaaaaaaaaaaaaaaaaaaaaaaa"
	agent := &Agent{config: Config{DataRoot: root, SnapshotRetention: 2}}
	data := agent.applicationDataDir(appID)
	if err := os.MkdirAll(filepath.Join(data, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(data, "nested", "state.txt"), []byte("version one"), 0o640); err != nil {
		t.Fatal(err)
	}
	first, err := agent.createSnapshot(appID, "pre-deploy", "rel_one", "cfg_one")
	if err != nil {
		t.Fatal(err)
	}
	if first.ReleaseID != "rel_one" || first.ConfigHash != "cfg_one" || first.SizeBytes <= 0 {
		t.Fatalf("unexpected snapshot metadata: %#v", first)
	}
	for i := 0; i < 2; i++ {
		if _, err := agent.createSnapshot(appID, "manual", "rel_two", "cfg_two"); err != nil {
			t.Fatal(err)
		}
	}
	items, err := agent.listSnapshots(appID)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 {
		t.Fatalf("snapshot retention left %d snapshots, want 2", len(items))
	}
}

func TestSnapshotRefusesEscapingSymlink(t *testing.T) {
	root := t.TempDir()
	appID := "app_aaaaaaaaaaaaaaaaaaaaaaaa"
	agent := &Agent{config: Config{DataRoot: root, SnapshotRetention: 2}}
	data := agent.applicationDataDir(appID)
	if err := os.MkdirAll(data, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../../outside", filepath.Join(data, "escape")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err := agent.createSnapshot(appID, "manual", "", ""); err == nil {
		t.Fatal("expected escaping symlink to make snapshot fail")
	}
}

func TestRestoreSnapshotDataReplacesCandidateMutations(t *testing.T) {
	root := t.TempDir()
	appID := "app_aaaaaaaaaaaaaaaaaaaaaaaa"
	agent := &Agent{config: Config{DataRoot: root, SnapshotRetention: 5}}
	data := agent.applicationDataDir(appID)
	if err := os.MkdirAll(data, 0o755); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(data, "state.txt")
	if err := os.WriteFile(state, []byte("before"), 0o644); err != nil {
		t.Fatal(err)
	}
	snapshot, err := agent.createSnapshot(appID, "pre-deploy", "rel_old", "cfg_old")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(state, []byte("candidate mutation"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(data, "candidate-only.txt"), []byte("remove me"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := agent.restoreSnapshotData(appID, snapshot.ID); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != "before" {
		t.Fatalf("restored state = %q, want before", contents)
	}
	if _, err := os.Stat(filepath.Join(data, "candidate-only.txt")); !os.IsNotExist(err) {
		t.Fatalf("candidate-only file survived snapshot restore: %v", err)
	}
}
