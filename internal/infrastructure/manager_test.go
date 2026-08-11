package infrastructure

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func newTestManager(t *testing.T) *Manager {
	t.Helper()
	root := t.TempDir()
	m, err := New(Config{AppsRoot: filepath.Join(root, "apps"), CaddyRoot: filepath.Join(root, "apps", "_system", "caddy"), DockerBinary: "true"})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestLayoutCreatesSharedCaddyFiles(t *testing.T) {
	m := newTestManager(t)
	for _, path := range []string{m.CaddyfilePath(), m.ManagedRoutesPath()} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected %s: %v", path, err)
		}
	}
	files, err := m.CaddyFiles()
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("expected main and generated Caddy files, got %d", len(files))
	}
	for _, file := range files {
		if file.ID == "site/microgarden-managed.caddy" && !file.ReadOnly {
			t.Fatal("generated route file must be read-only")
		}
	}
}

func TestStackPathsStayInsideAppsRoot(t *testing.T) {
	m := newTestManager(t)
	for _, id := range []string{"../escape", "_../escape", "Bad Name", ""} {
		if _, _, err := m.stackDir(id, false); err == nil {
			t.Fatalf("expected invalid stack id %q to fail", id)
		}
	}
	dir, protected, err := m.stackDir("_caddy", false)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(m.AppsRoot(), "_system", "caddy")
	if dir != want || !protected {
		t.Fatalf("system stack resolution = %q protected=%v, want %q true", dir, protected, want)
	}
}

func TestCaddyPathsRejectTraversalAndProtectGeneratedFile(t *testing.T) {
	m := newTestManager(t)
	for _, id := range []string{"site/../bad.caddy", "site/not-caddy.txt", "other/foo.caddy"} {
		if _, _, err := m.caddyPath(id); err == nil {
			t.Fatalf("expected invalid Caddy id %q to fail", id)
		}
	}
	_, readOnly, err := m.caddyPath("site/microgarden-managed.caddy")
	if err != nil {
		t.Fatal(err)
	}
	if !readOnly {
		t.Fatal("managed route file must be protected")
	}
}

func TestComposeRevisionLivesWithStack(t *testing.T) {
	m := newTestManager(t)
	dir := filepath.Join(m.AppsRoot(), "demo")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "compose.yaml")
	if err := os.WriteFile(target, []byte("services: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := m.revision(target, "demo-compose", dir); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, ".microflower", "revisions"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected one revision, got %d", len(entries))
	}
}

func TestMainCaddyfileContractCannotBeRemoved(t *testing.T) {
	m := newTestManager(t)
	for _, content := range []string{
		"example.com { respond ok }\n",
		"{ admin unix//run/caddy-admin/admin.sock|0660 }\nexample.com { respond ok }\n",
		"import /etc/caddy/sites/*.caddy\n",
	} {
		if _, err := m.SaveCaddyFile(context.Background(), "main", content); err == nil {
			t.Fatalf("expected protected main Caddyfile contract to reject %q", content)
		}
	}
}
