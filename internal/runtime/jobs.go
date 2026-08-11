package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"microflower/internal/proto"
)

type jobRun func(context.Context) (string, error)
type jobTask struct {
	job proto.Job
	run jobRun
}

type jobReporterKey struct{}
type jobReporter struct {
	agent *Agent
	jobID string
}

func withJobReporter(ctx context.Context, a *Agent, jobID string) context.Context {
	return context.WithValue(ctx, jobReporterKey{}, jobReporter{agent: a, jobID: jobID})
}
func reportJob(ctx context.Context, stage, message string) {
	reporter, ok := ctx.Value(jobReporterKey{}).(jobReporter)
	if !ok || reporter.agent == nil {
		return
	}
	_ = reporter.agent.jobDB.updateStage(reporter.jobID, stage, message)
	_ = reporter.agent.jobDB.addEvent(reporter.jobID, "info", stage, message)
}
func reportJobError(ctx context.Context, stage, message string) {
	reporter, ok := ctx.Value(jobReporterKey{}).(jobReporter)
	if !ok || reporter.agent == nil {
		return
	}
	_ = reporter.agent.jobDB.addEvent(reporter.jobID, "error", stage, message)
}
func reportJobOutput(ctx context.Context, stage, message string) {
	reporter, ok := ctx.Value(jobReporterKey{}).(jobReporter)
	if !ok || reporter.agent == nil {
		return
	}
	_ = reporter.agent.jobDB.addEvent(reporter.jobID, "output", stage, message)
}

func setJobResult(ctx context.Context, result proto.JobResult) {
	reporter, ok := ctx.Value(jobReporterKey{}).(jobReporter)
	if !ok || reporter.agent == nil {
		return
	}
	_ = reporter.agent.jobDB.setResult(reporter.jobID, result)
}

func meaningfulJobResult(result *proto.JobResult) bool {
	if result == nil {
		return false
	}
	if len(result.DeploymentEvents) > 0 || result.Runtime != nil || result.Snapshot != nil || result.DataReset != nil {
		return true
	}
	if result.Cleanup != nil {
		return result.Cleanup.RemovedContainers > 0 || result.Cleanup.RemovedNetworks > 0 || result.Cleanup.RemovedImages > 0 || result.Cleanup.RemovedSnapshots > 0
	}
	return false
}

func (a *Agent) startJobWorkers() {
	for i := 0; i < a.config.JobWorkers; i++ {
		a.jobWG.Add(1)
		go a.jobWorker()
	}
}
func (a *Agent) jobWorker() {
	defer a.jobWG.Done()
	for {
		select {
		case <-a.jobStop:
			return
		case task := <-a.jobQueue:
			current, err := a.jobDB.getJob(task.job.ID)
			if err != nil || current.Status != "queued" {
				continue
			}
			if task.job.Heavy {
				select {
				case a.heavyJobs <- struct{}{}:
				case <-a.jobStop:
					return
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			a.jobMu.Lock()
			a.jobCancels[task.job.ID] = cancel
			a.jobMu.Unlock()
			_ = a.jobDB.startJob(task.job.ID, "starting", "job started")
			_ = a.jobDB.addEvent(task.job.ID, "info", "starting", "job started")
			ctx = withJobReporter(ctx, a, task.job.ID)
			message, runErr := task.run(ctx)
			cancel()
			if task.job.Heavy {
				<-a.heavyJobs
			}
			latest, _ := a.jobDB.getJob(task.job.ID)
			status, stage, errorText := "succeeded", "complete", ""
			if runErr != nil {
				if latest.CancelRequested || errors.Is(runErr, context.Canceled) {
					status, stage = "cancelled", "cancelled"
				} else {
					status, stage, errorText = "failed", "failed", runErr.Error()
				}
			}
			if strings.TrimSpace(message) == "" {
				if runErr != nil {
					message = runErr.Error()
				} else {
					message = "job completed"
				}
			}
			_ = a.jobDB.finishJob(task.job.ID, status, stage, message, errorText)
			level := "info"
			if status == "failed" {
				level = "error"
			}
			_ = a.jobDB.addEvent(task.job.ID, level, stage, message)
			completed, _ := a.jobDB.getJob(task.job.ID)
			if task.job.Kind == "reconcile-system" && status == "succeeded" && !meaningfulJobResult(completed.Result) {
				_ = a.jobDB.deleteJob(task.job.ID)
			} else {
				_ = a.jobDB.pruneCompleted(5000)
			}
			a.jobMu.Lock()
			delete(a.jobCancels, task.job.ID)
			if task.job.ApplicationID != "" && a.jobLocks[task.job.ApplicationID] == task.job.ID {
				delete(a.jobLocks, task.job.ApplicationID)
			}
			if a.globalJob == task.job.ID {
				a.globalJob = ""
			}
			a.jobMu.Unlock()
		}
	}
}

func (a *Agent) submitJob(kind, applicationID, releaseID string, heavy bool, run jobRun) (proto.Job, error) {
	applicationID = strings.TrimSpace(applicationID)
	a.jobMu.Lock()
	if applicationID == "" {
		if a.globalJob != "" || len(a.jobLocks) > 0 {
			a.jobMu.Unlock()
			return proto.Job{}, fmt.Errorf("another mutating job is already active")
		}
	} else {
		if a.globalJob != "" {
			a.jobMu.Unlock()
			return proto.Job{}, fmt.Errorf("global job %s is already active", a.globalJob)
		}
		if existing := a.jobLocks[applicationID]; existing != "" {
			a.jobMu.Unlock()
			return proto.Job{}, fmt.Errorf("application already has active job %s", existing)
		}
	}
	job := proto.Job{ID: "job_" + snapshotToken(), Kind: kind, ApplicationID: applicationID, ReleaseID: releaseID, Status: "queued", Stage: "queued", Message: "queued", Heavy: heavy, CreatedAt: time.Now().UTC()}
	if err := a.jobDB.createJob(job); err != nil {
		a.jobMu.Unlock()
		return proto.Job{}, err
	}
	if applicationID == "" {
		a.globalJob = job.ID
	} else {
		a.jobLocks[applicationID] = job.ID
	}
	a.jobMu.Unlock()
	_ = a.jobDB.addEvent(job.ID, "info", "queued", "queued")
	select {
	case a.jobQueue <- jobTask{job: job, run: run}:
		return job, nil
	case <-a.jobStop:
		return proto.Job{}, errors.New("microflower is shutting down")
	}
}

func (a *Agent) EnqueueReconcile(request proto.ReconcileRequest) (proto.Job, error) {
	releaseID := ""
	if request.TargetApplicationID != "" {
		for _, spec := range request.Applications {
			if spec.ID == request.TargetApplicationID && spec.Release != nil {
				releaseID = spec.Release.ID
				break
			}
		}
	}
	target := request.TargetApplicationID
	kind := "reconcile"
	if target == "" && request.RestoreSnapshotID == "" {
		kind = "reconcile-system"
	}
	return a.submitJob(kind, target, releaseID, true, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
		defer cancel()
		if request.RestoreSnapshotID != "" {
			if target == "" {
				return "rollback restore requires an application target", errors.New("rollback restore requires an application target")
			}
			reportJob(ctx, "restoring", "restoring pre-deploy data snapshot before rollback")
			if err := a.prepareSnapshotRestore(ctx, target, request.RestoreSnapshotID); err != nil {
				return "snapshot restore failed", err
			}
		}
		reportJob(ctx, "reconciling", "reconciling desired application state")
		result := a.Reconcile(ctx, request.Applications, request.KnownImages, request.ManagementHostname)
		setJobResult(ctx, proto.JobResult{DeploymentEvents: result.Events, Cleanup: result.Cleanup})
		for _, event := range result.Events {
			level := "info"
			if event.Status == "failed" {
				level = "error"
			}
			_ = a.jobDB.addEvent(jobIDFromContext(ctx), level, event.Action, event.Message)
		}
		if result.RouteError != "" {
			return "routing reconciliation failed", errors.New(result.RouteError)
		}
		if target != "" {
			for _, status := range result.Statuses {
				if status.ApplicationID == target && status.Error != "" {
					return status.Error, errors.New(status.Error)
				}
			}
		}
		return fmt.Sprintf("reconciled %d application(s)", len(result.Statuses)), nil
	})
}
func jobIDFromContext(ctx context.Context) string {
	reporter, _ := ctx.Value(jobReporterKey{}).(jobReporter)
	return reporter.jobID
}
func (a *Agent) EnqueueRestart(applicationID string) (proto.Job, error) {
	return a.submitJob("restart", applicationID, "", false, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		reportJob(ctx, "restarting", "restarting runtime")
		status, err := a.Restart(ctx, applicationID)
		if err != nil {
			return "restart failed", err
		}
		setJobResult(ctx, proto.JobResult{Runtime: &status})
		return "runtime restarted: " + status.State, nil
	})
}
func (a *Agent) EnqueueSnapshot(applicationID, reason string) (proto.Job, error) {
	return a.submitJob("snapshot", applicationID, "", false, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		reportJob(ctx, "snapshotting", "creating data snapshot")
		item, err := a.Snapshot(ctx, applicationID, reason)
		if err != nil {
			return "snapshot failed", err
		}
		setJobResult(ctx, proto.JobResult{Snapshot: &item})
		return "snapshot created: " + item.ID, nil
	})
}
func (a *Agent) EnqueueRestore(applicationID, snapshotID string) (proto.Job, error) {
	return a.submitJob("restore", applicationID, "", true, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		reportJob(ctx, "restoring", "restoring data snapshot")
		item, err := a.RestoreSnapshot(ctx, applicationID, snapshotID)
		if err != nil {
			return "restore failed", err
		}
		setJobResult(ctx, proto.JobResult{Snapshot: &item})
		return "snapshot restored: " + item.ID, nil
	})
}
func (a *Agent) EnqueueResetData(applicationID string, snapshotFirst bool) (proto.Job, error) {
	return a.submitJob("reset-data", applicationID, "", true, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		result, err := a.ResetData(ctx, applicationID, snapshotFirst)
		if err != nil {
			return "data reset failed", err
		}
		setJobResult(ctx, proto.JobResult{DataReset: &result})
		return result.Message, nil
	})
}
func (a *Agent) EnqueueCleanup(knownImages []string) (proto.Job, error) {
	return a.submitJob("cleanup", "", "", true, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		reportJob(ctx, "cleaning_up", "cleaning managed Docker resources")
		report := a.Cleanup(ctx, knownImages)
		setJobResult(ctx, proto.JobResult{Cleanup: &report})
		return fmt.Sprintf("cleanup complete: %d containers, %d networks, %d images, %d snapshots removed", report.RemovedContainers, report.RemovedNetworks, report.RemovedImages, report.RemovedSnapshots), nil
	})
}

func (a *Agent) Job(id string) (proto.Job, error) { return a.jobDB.getJob(id) }
func (a *Agent) Jobs(applicationID string, limit int) ([]proto.Job, error) {
	return a.jobDB.listJobs(applicationID, limit)
}
func (a *Agent) JobEvents(id string, after int64, limit int) ([]proto.JobEvent, error) {
	if _, err := a.jobDB.getJob(id); err != nil {
		return nil, err
	}
	return a.jobDB.listEvents(id, after, limit)
}
func (a *Agent) CancelJob(id string) (proto.Job, error) {
	job, err := a.jobDB.getJob(id)
	if err != nil {
		return job, err
	}
	if job.Status != "queued" && job.Status != "running" {
		return job, errors.New("job is already complete")
	}
	if err := a.jobDB.requestCancel(id); err != nil {
		return job, err
	}
	if job.Status == "queued" {
		cancelled, err := a.jobDB.cancelQueued(id)
		if err != nil {
			return job, err
		}
		if cancelled {
			a.jobMu.Lock()
			if job.ApplicationID != "" && a.jobLocks[job.ApplicationID] == id {
				delete(a.jobLocks, job.ApplicationID)
			}
			if a.globalJob == id {
				a.globalJob = ""
			}
			a.jobMu.Unlock()
			_ = a.jobDB.addEvent(id, "info", "cancelled", "cancelled before execution")
			return a.jobDB.getJob(id)
		}
	}
	a.jobMu.Lock()
	cancel := a.jobCancels[id]
	a.jobMu.Unlock()
	if cancel != nil {
		cancel()
	}
	return a.jobDB.getJob(id)
}
func (a *Agent) CloseJobs() {
	close(a.jobStop)
	a.jobMu.Lock()
	for _, cancel := range a.jobCancels {
		cancel()
	}
	a.jobMu.Unlock()
	a.jobWG.Wait()
	_ = a.jobDB.close()
}
