package runtime

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"microflower/internal/proto"
)

func TestJobDBRecoversInterruptedJobsAndRetainsEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "microflower.db")
	db, err := openJobDB(path)
	if err != nil {
		t.Fatal(err)
	}
	job := proto.Job{
		ID: "job_test", Kind: "reconcile", ApplicationID: "app_test",
		Status: "queued", Stage: "queued", Message: "queued", CreatedAt: time.Now().UTC(),
	}
	if err := db.createJob(job); err != nil {
		t.Fatal(err)
	}
	if err := db.addEvent(job.ID, "info", "queued", "queued for execution"); err != nil {
		t.Fatal(err)
	}
	result := proto.JobResult{DeploymentEvents: []proto.DeploymentEvent{{ID: "dep_test", ApplicationID: "app_test", Action: "deploy", Status: "success"}}}
	if err := db.setResult(job.ID, result); err != nil {
		t.Fatal(err)
	}
	if err := db.startJob(job.ID, "building", "building image"); err != nil {
		t.Fatal(err)
	}
	if err := db.close(); err != nil {
		t.Fatal(err)
	}

	db, err = openJobDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.close()
	if err := db.recoverInterrupted(); err != nil {
		t.Fatal(err)
	}
	got, err := db.getJob(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "failed" || got.Stage != "interrupted" {
		t.Fatalf("unexpected recovered job: status=%q stage=%q", got.Status, got.Stage)
	}
	if !strings.Contains(got.Error, "restarted") {
		t.Fatalf("unexpected recovery error: %q", got.Error)
	}
	if got.Result == nil || len(got.Result.DeploymentEvents) != 1 || got.Result.DeploymentEvents[0].ID != "dep_test" {
		t.Fatalf("structured job result was not retained: %#v", got.Result)
	}
	events, err := db.listEvents(job.ID, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Message != "queued for execution" {
		t.Fatalf("job event history was not retained: %#v", events)
	}
}

func TestApplicationJobConflictAndQueuedCancellation(t *testing.T) {
	db, err := openJobDB(filepath.Join(t.TempDir(), "microflower.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.close()

	a := &Agent{
		jobDB:      db,
		jobQueue:   make(chan jobTask, 4),
		jobStop:    make(chan struct{}),
		jobCancels: map[string]context.CancelFunc{},
		jobLocks:   map[string]string{},
		heavyJobs:  make(chan struct{}, 1),
	}
	first, err := a.submitJob("snapshot", "app_a", "", false, func(context.Context) (string, error) { return "done", nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.submitJob("restart", "app_a", "", false, func(context.Context) (string, error) { return "done", nil }); err == nil {
		t.Fatal("expected a conflicting application mutation to be rejected")
	}
	cancelled, err := a.CancelJob(first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != "cancelled" {
		t.Fatalf("queued job not cancelled: %#v", cancelled)
	}
	if _, err := a.submitJob("restart", "app_a", "", false, func(context.Context) (string, error) { return "done", nil }); err != nil {
		t.Fatalf("application lock was not released after queued cancellation: %v", err)
	}
}

func TestJobDBPrunesOnlyCompletedHistory(t *testing.T) {
	db, err := openJobDB(filepath.Join(t.TempDir(), "microflower.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.close()
	for i := 0; i < 120; i++ {
		job := proto.Job{ID: "job_" + snapshotToken(), Kind: "test", Status: "succeeded", Stage: "complete", CreatedAt: time.Now().UTC().Add(time.Duration(i) * time.Millisecond)}
		if err := db.createJob(job); err != nil {
			t.Fatal(err)
		}
	}
	active := proto.Job{ID: "job_active", Kind: "test", Status: "running", Stage: "running", CreatedAt: time.Now().UTC().Add(time.Second)}
	if err := db.createJob(active); err != nil {
		t.Fatal(err)
	}
	if err := db.pruneCompleted(100); err != nil {
		t.Fatal(err)
	}
	items, err := db.listJobs("", 200)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 101 {
		t.Fatalf("expected 100 completed jobs plus active job, got %d", len(items))
	}
	if _, err := db.getJob(active.ID); err != nil {
		t.Fatalf("active job was pruned: %v", err)
	}
}
