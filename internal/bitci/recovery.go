package bitci

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"syscall"
	"time"
)

const orphanRecoveryGrace = 5 * time.Second

func (controller *Controller) serveRecovery(ctx context.Context, interval time.Duration, errors chan<- error) {
	ticker := time.NewTicker(recoveryInterval(interval))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := controller.RecoverOrphaned(); err != nil {
				if isSQLiteBusy(err) {
					continue
				}
				errors <- err
				return
			}
		}
	}
}

func recoveryInterval(interval time.Duration) time.Duration {
	if interval < time.Second {
		return time.Second
	}
	if interval > orphanRecoveryGrace {
		return orphanRecoveryGrace
	}
	return interval
}

// RecoverOrphaned fails running jobs whose recorded task process no longer exists.
// It never kills a process and leaves live jobs untouched.
func (controller *Controller) RecoverOrphaned() (int, error) {
	rows, err := controller.db.Query("SELECT id, batch, ref, COALESCE(checkout_root, ''), worker_pid, COALESCE(started_at, '') FROM jobs WHERE state = 'running' AND runner = ''")
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var orphaned []Job
	for rows.Next() {
		var job Job
		if err := rows.Scan(&job.ID, &job.Batch, &job.Ref, &job.checkoutRoot, &job.WorkerPID, &job.startedAt); err != nil {
			return 0, err
		}
		if controller.isActive(job.ID) {
			continue
		}
		if !orphanGraceExpired(job.startedAt) {
			continue
		}
		if job.WorkerPID == nil {
			orphaned = append(orphaned, job)
			continue
		}
		alive, err := processAlive(*job.WorkerPID)
		if err != nil {
			return 0, err
		}
		if !alive {
			orphaned = append(orphaned, job)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	return controller.recoverJobs(orphaned, true)
}

// RecoverJob fails one running job only when its recorded task process is gone.
func (controller *Controller) RecoverJob(id int64) (bool, error) {
	var job Job
	if err := controller.db.QueryRow("SELECT id, batch, ref, COALESCE(checkout_root, ''), worker_pid, COALESCE(started_at, '') FROM jobs WHERE id = ? AND state = 'running' AND runner = ''", id).Scan(&job.ID, &job.Batch, &job.Ref, &job.checkoutRoot, &job.WorkerPID, &job.startedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("job %d is not running on this machine", id)
		}
		return false, err
	}
	if job.WorkerPID == nil {
		if !orphanGraceExpired(job.startedAt) {
			return false, fmt.Errorf("job %d has no task process yet", id)
		}
		recovered, err := controller.recoverJobs([]Job{job}, false)
		return recovered == 1, err
	}
	alive, err := processAlive(*job.WorkerPID)
	if err != nil {
		return false, err
	}
	if alive {
		return false, fmt.Errorf("job %d task process is still running", id)
	}
	recovered, err := controller.recoverJobs([]Job{job}, false)
	return recovered == 1, err
}

func orphanGraceExpired(startedAt string) bool {
	parsed, err := time.Parse(time.RFC3339, startedAt)
	return err != nil || time.Since(parsed) >= orphanRecoveryGrace
}

func (controller *Controller) markActive(id int64) func() {
	controller.activeMu.Lock()
	if controller.activeJobs == nil {
		controller.activeJobs = make(map[int64]struct{})
	}
	controller.activeJobs[id] = struct{}{}
	controller.activeMu.Unlock()
	return func() {
		controller.activeMu.Lock()
		delete(controller.activeJobs, id)
		controller.activeMu.Unlock()
	}
}

func (controller *Controller) isActive(id int64) bool {
	controller.activeMu.Lock()
	_, ok := controller.activeJobs[id]
	controller.activeMu.Unlock()
	return ok
}

func (controller *Controller) recoverJobs(jobs []Job, skipChanged bool) (int, error) {
	if len(jobs) == 0 {
		return 0, nil
	}
	transaction, err := controller.db.Begin()
	if err != nil {
		return 0, err
	}
	defer transaction.Rollback()
	now := timestamp()
	recovered := make([]Job, 0, len(jobs))
	for _, job := range jobs {
		var result sql.Result
		var err error
		if job.WorkerPID == nil {
			result, err = transaction.Exec("UPDATE jobs SET state = 'failed', finished_at = ?, exit_code = 125, duration_seconds = COALESCE(CASE WHEN started_at IS NULL THEN 0 ELSE MAX(0, CAST(strftime('%s', ?) - strftime('%s', started_at) AS INTEGER)) END, 0), terminal_result = 'failed', worker_pid = NULL, cleanup_pending = ? WHERE id = ? AND state = 'running' AND worker_pid IS NULL", now, now, isCheckoutSHA(job.Ref), job.ID)
		} else {
			result, err = transaction.Exec("UPDATE jobs SET state = 'failed', finished_at = ?, exit_code = 125, duration_seconds = COALESCE(CASE WHEN started_at IS NULL THEN 0 ELSE MAX(0, CAST(strftime('%s', ?) - strftime('%s', started_at) AS INTEGER)) END, 0), terminal_result = 'failed', worker_pid = NULL, cleanup_pending = ? WHERE id = ? AND state = 'running' AND worker_pid = ?", now, now, isCheckoutSHA(job.Ref), job.ID, *job.WorkerPID)
		}
		if err != nil {
			return 0, err
		}
		updated, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		if updated == 0 {
			if skipChanged {
				continue
			}
			return 0, fmt.Errorf("job %d changed before recovery", job.ID)
		}
		if _, err := transaction.Exec("DELETE FROM leases WHERE job_id = ?", job.ID); err != nil {
			return 0, err
		}
		if _, err := transaction.Exec("UPDATE jobs SET state = 'cancelled', finished_at = ?, queue_wait_seconds = MAX(0, CAST(strftime('%s', ?) - strftime('%s', created_at) AS INTEGER)), duration_seconds = 0, terminal_result = 'cancelled' WHERE state = 'queued' AND batch = ?", now, now, job.Batch); err != nil {
			return 0, err
		}
		recovered = append(recovered, job)
	}
	if err := transaction.Commit(); err != nil {
		return 0, err
	}
	var failures []error
	for _, job := range recovered {
		if !isCheckoutSHA(job.Ref) {
			continue
		}
		if err := controller.terminateJobProcessGroup(job.ID); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := controller.removeJobWorktree(job.ID, job.checkoutRoot); err != nil {
			failures = append(failures, err)
			continue
		}
		if _, err := controller.db.Exec("UPDATE jobs SET cleanup_pending = 0 WHERE id = ?", job.ID); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := controller.releaseBatchRef(job.Batch, job.checkoutRoot); err != nil {
			failures = append(failures, err)
		}
	}
	if err := controller.releaseFinishedBatchRefs(); err != nil {
		failures = append(failures, err)
	}
	return len(recovered), errors.Join(failures...)
}

func processAlive(pid int) (bool, error) {
	if pid <= 0 {
		return false, nil
	}
	err := syscall.Kill(-pid, 0)
	if err == nil || errors.Is(err, syscall.EPERM) {
		return true, nil
	}
	if errors.Is(err, syscall.ESRCH) {
		return false, nil
	}
	return false, err
}

func (controller *Controller) RecoverInterrupted() error {
	if err := controller.cleanupOrphanBatchRefs(); err != nil {
		return err
	}
	transaction, err := controller.db.Begin()
	if err != nil {
		return err
	}
	defer transaction.Rollback()
	rows, err := transaction.Query("SELECT id, batch, ref, COALESCE(checkout_root, ''), state, cleanup_pending FROM jobs WHERE (state = 'running' AND runner = '') OR cleanup_pending = 1")
	if err != nil {
		return err
	}
	interrupted := make([]Job, 0)
	for rows.Next() {
		var job Job
		var cleanupPending int
		if err := rows.Scan(&job.ID, &job.Batch, &job.Ref, &job.checkoutRoot, &job.State, &cleanupPending); err != nil {
			rows.Close()
			return err
		}
		if isCheckoutSHA(job.Ref) && (job.State == "running" || cleanupPending != 0) {
			interrupted = append(interrupted, job)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	now := timestamp()
	if _, err := transaction.Exec("UPDATE jobs SET state = 'cancelled', finished_at = ?, queue_wait_seconds = MAX(0, CAST(strftime('%s', ?) - strftime('%s', created_at) AS INTEGER)), duration_seconds = 0, terminal_result = 'cancelled' WHERE state = 'queued' AND batch IN (SELECT DISTINCT batch FROM jobs WHERE state = 'running' AND runner = '')", now, now); err != nil {
		return err
	}
	if _, err := transaction.Exec("DELETE FROM leases WHERE job_id IN (SELECT id FROM jobs WHERE state = 'running' AND runner = '')"); err != nil {
		return err
	}
	if _, err := transaction.Exec("UPDATE jobs SET state = 'failed', finished_at = ?, exit_code = 125, duration_seconds = CASE WHEN started_at IS NULL THEN 0 ELSE MAX(0, CAST(strftime('%s', ?) - strftime('%s', started_at) AS INTEGER)) END, terminal_result = 'failed' WHERE state = 'running' AND runner = ''", now, now); err != nil {
		return err
	}
	for _, job := range interrupted {
		if _, err := transaction.Exec("UPDATE jobs SET cleanup_pending = 1 WHERE id = ?", job.ID); err != nil {
			return err
		}
	}
	if err := transaction.Commit(); err != nil {
		return err
	}
	var failures []error
	for _, job := range interrupted {
		if err := controller.terminateJobProcessGroup(job.ID); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := controller.removeJobWorktree(job.ID, job.checkoutRoot); err != nil {
			failures = append(failures, err)
			continue
		}
		if _, err := controller.db.Exec("UPDATE jobs SET cleanup_pending = 0 WHERE id = ?", job.ID); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := controller.releaseBatchRef(job.Batch, job.checkoutRoot); err != nil {
			failures = append(failures, err)
		}
	}
	if err := controller.pruneLogs(); err != nil {
		failures = append(failures, err)
	}
	if err := controller.releaseFinishedBatchRefs(); err != nil {
		failures = append(failures, err)
	}
	if err := controller.pruneObjectCaches(); err != nil {
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}
