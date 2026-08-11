package proto

import "time"

type ReleaseSpec struct {
	ID           string `json:"id"`
	Kind         string `json:"kind"`
	ImageRef     string `json:"image_ref,omitempty"`
	ArtifactPath string `json:"artifact_path,omitempty"`
	Digest       string `json:"digest,omitempty"`
	Version      string `json:"version,omitempty"`
}

type DomainSpec struct {
	Hostname string `json:"hostname"`
	Primary  bool   `json:"primary"`
	Enabled  bool   `json:"enabled"`
}

type EnvironmentSpec struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type SecretFileSpec struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type ApplicationSpec struct {
	ID                   string            `json:"id"`
	Name                 string            `json:"name"`
	RuntimeType          string            `json:"runtime_type"`
	DesiredState         string            `json:"desired_state"`
	Visibility           string            `json:"visibility"`
	PersistentPath       string            `json:"persistent_path,omitempty"`
	HealthPath           string            `json:"health_path,omitempty"`
	HealthTimeoutSeconds int               `json:"health_timeout_seconds,omitempty"`
	Release              *ReleaseSpec      `json:"release,omitempty"`
	Domains              []DomainSpec      `json:"domains"`
	Environment          []EnvironmentSpec `json:"environment,omitempty"`
	SecretFiles          []SecretFileSpec  `json:"secret_files,omitempty"`
	ConfigHash           string            `json:"config_hash,omitempty"`
}

type ReconcileRequest struct {
	Applications        []ApplicationSpec `json:"applications"`
	KnownImages         []string          `json:"known_images,omitempty"`
	ManagementHostname  string            `json:"management_hostname,omitempty"`
	TargetApplicationID string            `json:"target_application_id,omitempty"`
	RestoreSnapshotID   string            `json:"restore_snapshot_id,omitempty"`
}

type DeploymentEvent struct {
	ID                 string    `json:"id"`
	ApplicationID      string    `json:"application_id"`
	Action             string    `json:"action"`
	Status             string    `json:"status"`
	ReleaseID          string    `json:"release_id,omitempty"`
	PreviousReleaseID  string    `json:"previous_release_id,omitempty"`
	SnapshotID         string    `json:"snapshot_id,omitempty"`
	ConfigHash         string    `json:"config_hash,omitempty"`
	PreviousConfigHash string    `json:"previous_config_hash,omitempty"`
	ContainerID        string    `json:"container_id,omitempty"`
	Message            string    `json:"message,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
}

type ReconcileResponse struct {
	Statuses     []RuntimeStatus   `json:"statuses"`
	Events       []DeploymentEvent `json:"events,omitempty"`
	ReconciledAt time.Time         `json:"reconciled_at"`
	RouteError   string            `json:"route_error,omitempty"`
	Cleanup      *CleanupReport    `json:"cleanup,omitempty"`
}

type RuntimeStatus struct {
	ApplicationID  string     `json:"application_id"`
	DesiredState   string     `json:"desired_state"`
	State          string     `json:"state"`
	Health         string     `json:"health,omitempty"`
	ContainerID    string     `json:"container_id,omitempty"`
	ReleaseID      string     `json:"release_id,omitempty"`
	Image          string     `json:"image,omitempty"`
	PersistentPath string     `json:"persistent_path,omitempty"`
	StartedAt      *time.Time `json:"started_at,omitempty"`
	RestartCount   int        `json:"restart_count,omitempty"`
	MemoryBytes    uint64     `json:"memory_bytes,omitempty"`
	CPUPercent     float64    `json:"cpu_percent,omitempty"`
	Error          string     `json:"error,omitempty"`
	Warnings       []string   `json:"warnings,omitempty"`
}

type AgentHealth struct {
	Status        string    `json:"status"`
	Version       string    `json:"version"`
	DockerVersion string    `json:"docker_version,omitempty"`
	DockerAPI     string    `json:"docker_api,omitempty"`
	Applications  int       `json:"applications"`
	ActiveJobs    int       `json:"active_jobs"`
	QueuedJobs    int       `json:"queued_jobs"`
	Registries    []string  `json:"registries,omitempty"`
	ReconciledAt  time.Time `json:"reconciled_at,omitempty"`
	LastCleanupAt time.Time `json:"last_cleanup_at,omitempty"`
	Error         string    `json:"error,omitempty"`
}

type LogsResponse struct {
	ApplicationID string `json:"application_id"`
	Logs          string `json:"logs"`
}

type SnapshotInfo struct {
	ID            string    `json:"id"`
	ApplicationID string    `json:"application_id"`
	Reason        string    `json:"reason"`
	ReleaseID     string    `json:"release_id,omitempty"`
	ConfigHash    string    `json:"config_hash,omitempty"`
	SizeBytes     int64     `json:"size_bytes"`
	CreatedAt     time.Time `json:"created_at"`
}

type StorageInfo struct {
	ApplicationID     string         `json:"application_id"`
	ContainerPath     string         `json:"container_path,omitempty"`
	HostPath          string         `json:"host_path,omitempty"`
	DataBytes         int64          `json:"data_bytes"`
	SnapshotBytes     int64          `json:"snapshot_bytes"`
	SnapshotRetention int            `json:"snapshot_retention"`
	Snapshots         []SnapshotInfo `json:"snapshots"`
}

type SnapshotRequest struct {
	Reason string `json:"reason,omitempty"`
}

type CleanupRequest struct {
	KnownImages []string `json:"known_images,omitempty"`
}

type CleanupReport struct {
	RemovedContainers int       `json:"removed_containers"`
	RemovedNetworks   int       `json:"removed_networks"`
	RemovedImages     int       `json:"removed_images"`
	RemovedSnapshots  int       `json:"removed_snapshots"`
	CompletedAt       time.Time `json:"completed_at"`
}

type JobResult struct {
	DeploymentEvents []DeploymentEvent `json:"deployment_events,omitempty"`
	Runtime          *RuntimeStatus    `json:"runtime,omitempty"`
	Snapshot         *SnapshotInfo     `json:"snapshot,omitempty"`
	Cleanup          *CleanupReport    `json:"cleanup,omitempty"`
	DataReset        *DataResetResult  `json:"data_reset,omitempty"`
}

type DataResetResult struct {
	SnapshotID string `json:"snapshot_id,omitempty"`
	Message    string `json:"message,omitempty"`
}

type Job struct {
	ID              string     `json:"id"`
	Kind            string     `json:"kind"`
	ApplicationID   string     `json:"application_id,omitempty"`
	ReleaseID       string     `json:"release_id,omitempty"`
	Status          string     `json:"status"`
	Stage           string     `json:"stage,omitempty"`
	Message         string     `json:"message,omitempty"`
	Error           string     `json:"error,omitempty"`
	CancelRequested bool       `json:"cancel_requested"`
	Heavy           bool       `json:"heavy"`
	CreatedAt       time.Time  `json:"created_at"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	Result          *JobResult `json:"result,omitempty"`
}

type JobEvent struct {
	ID        int64     `json:"id"`
	JobID     string    `json:"job_id"`
	CreatedAt time.Time `json:"created_at"`
	Level     string    `json:"level"`
	Stage     string    `json:"stage,omitempty"`
	Message   string    `json:"message"`
}

type DataResetRequest struct {
	SnapshotFirst bool `json:"snapshot_first"`
}
