package runtime

/*
#cgo LDFLAGS: -lsqlite3
#include <stdlib.h>
#include <sqlite3.h>
static int mf_bind_text_transient(sqlite3_stmt *stmt, int index, const char *text, int length) {
    return sqlite3_bind_text(stmt, index, text, length, SQLITE_TRANSIENT);
}
*/
import "C"

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unsafe"

	"microflower/internal/proto"
)

type jobDB struct {
	mu sync.Mutex
	db *C.sqlite3
}

type jobRow struct{ stmt *C.sqlite3_stmt }

func openJobDB(path string) (*jobDB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	var db *C.sqlite3
	flags := C.int(C.SQLITE_OPEN_READWRITE | C.SQLITE_OPEN_CREATE | C.SQLITE_OPEN_FULLMUTEX)
	if rc := C.sqlite3_open_v2(cpath, &db, flags, nil); rc != C.SQLITE_OK {
		msg := "open sqlite database"
		if db != nil {
			msg = C.GoString(C.sqlite3_errmsg(db))
			C.sqlite3_close_v2(db)
		}
		return nil, fmt.Errorf("open job database: %s", msg)
	}
	store := &jobDB{db: db}
	if err := os.Chmod(path, 0o600); err != nil {
		store.close()
		return nil, err
	}
	for _, statement := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA foreign_keys=ON",
		"PRAGMA synchronous=FULL",
		"PRAGMA busy_timeout=5000",
		`CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            application_id TEXT NOT NULL DEFAULT '',
            release_id TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL,
            stage TEXT NOT NULL DEFAULT '',
            message TEXT NOT NULL DEFAULT '',
            error TEXT NOT NULL DEFAULT '',
            cancel_requested INTEGER NOT NULL DEFAULT 0,
            heavy INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            started_at TEXT NOT NULL DEFAULT '',
            finished_at TEXT NOT NULL DEFAULT '',
            result_json TEXT NOT NULL DEFAULT ''
        )`,
		`CREATE TABLE IF NOT EXISTS job_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            created_at TEXT NOT NULL,
            level TEXT NOT NULL,
            stage TEXT NOT NULL DEFAULT '',
            message TEXT NOT NULL
        )`,
		"CREATE INDEX IF NOT EXISTS idx_jobs_application_created ON jobs(application_id, created_at DESC)",
		"CREATE INDEX IF NOT EXISTS idx_job_events_job_id ON job_events(job_id, id)",
		`CREATE TRIGGER IF NOT EXISTS prune_job_events AFTER INSERT ON job_events BEGIN
            DELETE FROM job_events
            WHERE job_id=NEW.job_id
              AND id NOT IN (SELECT id FROM job_events WHERE job_id=NEW.job_id ORDER BY id DESC LIMIT 5000);
        END`,
	} {
		if _, err := store.exec(statement); err != nil {
			store.close()
			return nil, err
		}
	}
	if err := store.ensureColumn("jobs", "result_json", "TEXT NOT NULL DEFAULT ''"); err != nil {
		store.close()
		return nil, err
	}
	return store, nil
}

func (s *jobDB) ensureColumn(table, column, definition string) error {
	found := false
	if err := s.query("PRAGMA table_info("+table+")", nil, func(r jobRow) error {
		if r.text(1) == column {
			found = true
		}
		return nil
	}); err != nil {
		return err
	}
	if found {
		return nil
	}
	_, err := s.exec("ALTER TABLE " + table + " ADD COLUMN " + column + " " + definition)
	return err
}

func (s *jobDB) prepare(query string) (*C.sqlite3_stmt, error) {
	cquery := C.CString(query)
	defer C.free(unsafe.Pointer(cquery))
	var stmt *C.sqlite3_stmt
	if rc := C.sqlite3_prepare_v2(s.db, cquery, -1, &stmt, nil); rc != C.SQLITE_OK {
		return nil, fmt.Errorf("prepare sqlite statement: %s", C.GoString(C.sqlite3_errmsg(s.db)))
	}
	return stmt, nil
}
func bindJob(stmt *C.sqlite3_stmt, index int, value any) error {
	var rc C.int
	switch v := value.(type) {
	case nil:
		rc = C.sqlite3_bind_null(stmt, C.int(index))
	case string:
		text := C.CString(v)
		defer C.free(unsafe.Pointer(text))
		rc = C.mf_bind_text_transient(stmt, C.int(index), text, C.int(len(v)))
	case int:
		rc = C.sqlite3_bind_int64(stmt, C.int(index), C.sqlite3_int64(v))
	case int64:
		rc = C.sqlite3_bind_int64(stmt, C.int(index), C.sqlite3_int64(v))
	case bool:
		if v {
			rc = C.sqlite3_bind_int(stmt, C.int(index), 1)
		} else {
			rc = C.sqlite3_bind_int(stmt, C.int(index), 0)
		}
	default:
		return fmt.Errorf("unsupported sqlite bind type %T", value)
	}
	if rc != C.SQLITE_OK {
		return errors.New("bind sqlite value")
	}
	return nil
}
func (s *jobDB) exec(query string, args ...any) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stmt, err := s.prepare(query)
	if err != nil {
		return 0, err
	}
	defer C.sqlite3_finalize(stmt)
	for i, arg := range args {
		if err := bindJob(stmt, i+1, arg); err != nil {
			return 0, err
		}
	}
	for {
		switch rc := C.sqlite3_step(stmt); rc {
		case C.SQLITE_ROW:
			continue
		case C.SQLITE_DONE:
			return int64(C.sqlite3_changes(s.db)), nil
		default:
			return 0, fmt.Errorf("sqlite statement failed: %s", C.GoString(C.sqlite3_errmsg(s.db)))
		}
	}
}
func (s *jobDB) query(query string, args []any, each func(jobRow) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stmt, err := s.prepare(query)
	if err != nil {
		return err
	}
	defer C.sqlite3_finalize(stmt)
	for i, arg := range args {
		if err := bindJob(stmt, i+1, arg); err != nil {
			return err
		}
	}
	for {
		switch rc := C.sqlite3_step(stmt); rc {
		case C.SQLITE_ROW:
			if err := each(jobRow{stmt}); err != nil {
				return err
			}
		case C.SQLITE_DONE:
			return nil
		default:
			return fmt.Errorf("sqlite query failed: %s", C.GoString(C.sqlite3_errmsg(s.db)))
		}
	}
}
func (r jobRow) text(index int) string {
	value := C.sqlite3_column_text(r.stmt, C.int(index))
	if value == nil {
		return ""
	}
	return C.GoString((*C.char)(unsafe.Pointer(value)))
}
func (r jobRow) int64(index int) int64 { return int64(C.sqlite3_column_int64(r.stmt, C.int(index))) }
func (s *jobDB) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	if rc := C.sqlite3_close_v2(s.db); rc != C.SQLITE_OK {
		return fmt.Errorf("close job database: %s", C.GoString(C.sqlite3_errmsg(s.db)))
	}
	s.db = nil
	return nil
}

func jobTime(value string) *time.Time {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil
	}
	return &t
}
func scanJob(r jobRow) proto.Job {
	job := proto.Job{ID: r.text(0), Kind: r.text(1), ApplicationID: r.text(2), ReleaseID: r.text(3), Status: r.text(4), Stage: r.text(5), Message: r.text(6), Error: r.text(7), CancelRequested: r.int64(8) != 0, Heavy: r.int64(9) != 0, CreatedAt: *jobTime(r.text(10)), StartedAt: jobTime(r.text(11)), FinishedAt: jobTime(r.text(12))}
	if raw := strings.TrimSpace(r.text(13)); raw != "" {
		var result proto.JobResult
		if json.Unmarshal([]byte(raw), &result) == nil {
			job.Result = &result
		}
	}
	return job
}

const jobSelect = `SELECT id,kind,application_id,release_id,status,stage,message,error,cancel_requested,heavy,created_at,started_at,finished_at,result_json FROM jobs`

func (s *jobDB) createJob(job proto.Job) error {
	_, err := s.exec(`INSERT INTO jobs(id,kind,application_id,release_id,status,stage,message,error,cancel_requested,heavy,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)`, job.ID, job.Kind, job.ApplicationID, job.ReleaseID, job.Status, job.Stage, job.Message, job.Error, job.CancelRequested, job.Heavy, job.CreatedAt.Format(time.RFC3339Nano))
	return err
}
func (s *jobDB) getJob(id string) (proto.Job, error) {
	var out proto.Job
	found := false
	err := s.query(jobSelect+` WHERE id=?`, []any{id}, func(r jobRow) error { out = scanJob(r); found = true; return nil })
	if err != nil {
		return out, err
	}
	if !found {
		return out, errors.New("job not found")
	}
	return out, nil
}
func (s *jobDB) listJobs(applicationID string, limit int) ([]proto.Job, error) {
	if limit < 1 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	items := []proto.Job{}
	q := jobSelect
	args := []any{}
	if applicationID != "" {
		q += ` WHERE application_id=?`
		args = append(args, applicationID)
	}
	q += ` ORDER BY created_at DESC LIMIT ?`
	args = append(args, limit)
	err := s.query(q, args, func(r jobRow) error { items = append(items, scanJob(r)); return nil })
	return items, err
}
func (s *jobDB) startJob(id, stage, message string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.exec(`UPDATE jobs SET status='running',stage=?,message=?,started_at=? WHERE id=? AND status='queued'`, stage, message, now, id)
	return err
}
func (s *jobDB) finishJob(id, status, stage, message, errorText string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.exec(`UPDATE jobs SET status=?,stage=?,message=?,error=?,finished_at=? WHERE id=?`, status, stage, message, errorText, now, id)
	return err
}
func (s *jobDB) updateStage(id, stage, message string) error {
	_, err := s.exec(`UPDATE jobs SET stage=?,message=? WHERE id=? AND status='running'`, stage, message, id)
	return err
}
func (s *jobDB) setResult(id string, result proto.JobResult) error {
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	_, err = s.exec(`UPDATE jobs SET result_json=? WHERE id=?`, string(encoded), id)
	return err
}
func (s *jobDB) requestCancel(id string) error {
	_, err := s.exec(`UPDATE jobs SET cancel_requested=1 WHERE id=? AND status IN ('queued','running')`, id)
	return err
}
func (s *jobDB) cancelQueued(id string) (bool, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	n, err := s.exec(`UPDATE jobs SET status='cancelled',stage='cancelled',message='cancelled before execution',finished_at=?,cancel_requested=1 WHERE id=? AND status='queued'`, now, id)
	return n > 0, err
}
func (s *jobDB) recoverInterrupted() error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.exec(`UPDATE jobs SET status='failed',stage='interrupted',message='microflower restarted before job completed',error='microflower restarted before job completed',finished_at=? WHERE status IN ('queued','running')`, now)
	return err
}
func (s *jobDB) addEvent(jobID, level, stage, message string) error {
	message = strings.TrimSpace(message)
	if message == "" {
		return nil
	}
	if len(message) > 16*1024 {
		message = message[:16*1024] + "\n… output truncated …"
	}
	_, err := s.exec(`INSERT INTO job_events(job_id,created_at,level,stage,message) VALUES(?,?,?,?,?)`, jobID, time.Now().UTC().Format(time.RFC3339Nano), level, stage, message)
	return err
}
func (s *jobDB) listEvents(jobID string, afterID int64, limit int) ([]proto.JobEvent, error) {
	if limit < 1 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	items := []proto.JobEvent{}
	err := s.query(`SELECT id,job_id,created_at,level,stage,message FROM job_events WHERE job_id=? AND id>? ORDER BY id ASC LIMIT ?`, []any{jobID, afterID, limit}, func(r jobRow) error {
		created, _ := time.Parse(time.RFC3339Nano, r.text(2))
		items = append(items, proto.JobEvent{ID: r.int64(0), JobID: r.text(1), CreatedAt: created, Level: r.text(3), Stage: r.text(4), Message: r.text(5)})
		return nil
	})
	return items, err
}

func (s *jobDB) pruneCompleted(keep int) error {
	if keep < 100 {
		keep = 100
	}
	_, err := s.exec(`DELETE FROM jobs WHERE id IN (
        SELECT id FROM jobs
        WHERE status NOT IN ('queued','running')
        ORDER BY created_at DESC
        LIMIT -1 OFFSET ?
    )`, keep)
	return err
}

func (s *jobDB) activeCounts() (running, queued int, err error) {
	err = s.query(`SELECT
        SUM(CASE WHEN status='running' THEN 1 ELSE 0 END),
        SUM(CASE WHEN status='queued' THEN 1 ELSE 0 END)
        FROM jobs`, nil, func(r jobRow) error {
		running = int(r.int64(0))
		queued = int(r.int64(1))
		return nil
	})
	return
}

func (s *jobDB) deleteJob(id string) error {
	_, err := s.exec(`DELETE FROM jobs WHERE id=? AND status NOT IN ('queued','running')`, id)
	return err
}
