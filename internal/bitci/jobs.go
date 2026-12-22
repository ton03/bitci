package bitci

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

func (controller *Controller) finish(job Job, code int, cleanupPending bool) error {
	state := "passed"
	if code != 0 {
		state = "failed"
		if controller.cancelRequested(job.ID) {
			state = "cancelled"
		}
	}
	now := timestamp()
	result, err := controller.db.Exec(
		"UPDATE jobs SET state = ?, finished_at = ?, exit_code = ?, log_path = ?, cleanup_pending = ?, duration_seconds = CASE WHEN started_at IS NULL THEN 0 ELSE MAX(0, CAST(strftime('%s', ?) - strftime('%s', started_at) AS INTEGER)) END, terminal_result = ?, worker_pid = NULL WHERE id = ? AND state IN ('queued', 'running')",
		state, now, code, job.LogPath, cleanupPending, now, state, job.ID,
	)
	if err != nil {
		return err
	}
	if updated, err := result.RowsAffected(); err != nil {
		return err
	} else if updated == 0 {
		var recoveredState string
		var recoveredCode int
		var recoveredPID *int
		if err := controller.db.QueryRow("SELECT state, COALESCE(exit_code, 0), worker_pid FROM jobs WHERE id = ?", job.ID).Scan(&recoveredState, &recoveredCode, &recoveredPID); err != nil {
			return err
		}
		if recoveredState == "failed" && recoveredCode == 125 && recoveredPID == nil {
			return nil
		}
		return fmt.Errorf("job %d is no longer finishable", job.ID)
	}
	terminalLogErr := appendTerminalLog(job.LogPath, state, code)
	pruneErr := controller.pruneLogs()
	_, leaseErr := controller.db.Exec("DELETE FROM leases WHERE job_id = ?", job.ID)
	refErr := controller.releaseBatchRef(job.Batch, job.checkoutRoot)
	cacheErr := controller.pruneObjectCaches()
	return errors.Join(terminalLogErr, pruneErr, leaseErr, refErr, cacheErr)
}

func appendTerminalLog(path, state string, code int) error {
	if path == "" {
		return nil
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := fmt.Fprintf(file, "BitCI terminal_state=%s exit_code=%d\n", state, code)
	closeErr := file.Close()
	return errors.Join(writeErr, closeErr)
}

func (controller *Controller) Jobs() ([]Job, error) {
	rows, err := controller.db.Query("SELECT id, batch, task, COALESCE(submitted_ref, ''), ref, COALESCE(tested_sha, ''), state, created_at, COALESCE(started_at, ''), COALESCE(finished_at, ''), exit_code, COALESCE(log_path, ''), COALESCE(config_json, ''), COALESCE(attempt, 1), retry_of, COALESCE(retry_root, id), prior_exit_code, COALESCE(queue_wait_seconds, 0), COALESCE(duration_seconds, 0), COALESCE(terminal_result, ''), worker_pid, runner, shard FROM jobs ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []Job
	for rows.Next() {
		var job Job
		if err := rows.Scan(&job.ID, &job.Batch, &job.Task, &job.SubmittedRef, &job.Ref, &job.TestedSHA, &job.State, &job.CreatedAt, &job.StartedAt, &job.FinishedAt, &job.ExitCode, &job.LogPath, &job.configJSON, &job.Attempt, &job.RetryOf, &job.RetryRoot, &job.PriorExitCode, &job.QueueWaitSeconds, &job.DurationSeconds, &job.TerminalResult, &job.WorkerPID, &job.Runner, &job.Shard); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (controller *Controller) Cancel(id int64) (bool, error) {
	return controller.CancelContext(context.Background(), id)
}

func (controller *Controller) CancelContext(ctx context.Context, id int64) (bool, error) {
	var batch, checkoutRoot string
	if err := controller.db.QueryRow("SELECT batch, COALESCE(checkout_root, '') FROM jobs WHERE id = ?", id).Scan(&batch, &checkoutRoot); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	now := timestamp()
	result, err := controller.db.Exec(
		"UPDATE jobs SET state = 'cancelled', finished_at = ?, queue_wait_seconds = MAX(0, CAST(strftime('%s', ?) - strftime('%s', created_at) AS INTEGER)), duration_seconds = 0, terminal_result = 'cancelled' WHERE id = ? AND state = 'queued'",
		now, now, id,
	)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if count != 1 {
		return controller.requestCancel(id)
	}
	return true, controller.releaseBatchRefContext(ctx, batch, checkoutRoot)
}

func (controller *Controller) Retry(id int64) ([]Job, error) {
	return controller.RetryContext(context.Background(), id)
}

func (controller *Controller) RetryContext(ctx context.Context, id int64) ([]Job, error) {
	controller.retryMu.Lock()
	defer controller.retryMu.Unlock()
	var batch, task, ref, submittedRef, configJSON, checkoutRoot, configRelative, state string
	if err := controller.db.QueryRow("SELECT batch, task, ref, COALESCE(submitted_ref, ''), COALESCE(config_json, ''), COALESCE(checkout_root, ''), COALESCE(config_relative, ''), state FROM jobs WHERE id = ?", id).Scan(&batch, &task, &ref, &submittedRef, &configJSON, &checkoutRoot, &configRelative, &state); err != nil {
		return nil, err
	}
	if submittedRef == "" {
		submittedRef = ref
	}
	if state == "queued" || state == "running" {
		return nil, fmt.Errorf("job %d is not finished", id)
	}
	config := controller.configSnapshot()
	if configJSON != "" {
		config = Config{}
		if err := json.Unmarshal([]byte(configJSON), &config); err != nil {
			return nil, fmt.Errorf("decode retried job configuration: %w", err)
		}
		if err := config.Validate(); err != nil {
			return nil, fmt.Errorf("validate retried job configuration: %w", err)
		}
	}
	if isCheckoutSHA(ref) && checkoutRoot == "" {
		var err error
		checkoutRoot, configRelative, err = controller.checkoutLocation()
		if err != nil {
			return nil, fmt.Errorf("find checkout for retried SHA: %w", err)
		}
		if err := recordedDirectoryExists(checkoutRoot, ref, configRelative); err != nil {
			return nil, fmt.Errorf("validate retried checkout configuration: %w", err)
		}
	}
	ordered, err := config.Ordered([]string{task})
	if err != nil {
		return nil, err
	}
	type history struct {
		id       int64
		attempt  int
		root     int64
		exitCode *int
	}
	historyByTask := map[string]history{}
	rows, err := controller.db.Query("SELECT id, task, shard, COALESCE(attempt, 1), COALESCE(retry_root, id), exit_code FROM jobs WHERE batch = ?", batch)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var item history
		var name string
		var shard int
		if err := rows.Scan(&item.id, &name, &shard, &item.attempt, &item.root, &item.exitCode); err != nil {
			rows.Close()
			return nil, err
		}
		historyByTask[shardKey(name, shard)] = item
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	retries := make(map[string]retryInfo, len(ordered))
	for _, name := range ordered {
		for _, shard := range shardNumbers(config.Tasks[name]) {
			item, ok := historyByTask[shardKey(name, shard)]
			if !ok {
				return nil, fmt.Errorf("retry history lacks task %q", name)
			}
			var latest history
			var latestState string
			if err := controller.db.QueryRow("SELECT id, COALESCE(attempt, 1), exit_code, state FROM jobs WHERE COALESCE(retry_root, id) = ? ORDER BY COALESCE(attempt, 1) DESC, id DESC LIMIT 1", item.root).Scan(&latest.id, &latest.attempt, &latest.exitCode, &latestState); err != nil {
				return nil, err
			}
			if latestState == "queued" || latestState == "running" {
				return nil, fmt.Errorf("task %q already has a pending retry", name)
			}
			if config.Tasks[name].MaxRetries > 0 && latest.attempt > config.Tasks[name].MaxRetries {
				return nil, fmt.Errorf("task %q reached max_retries %d", name, config.Tasks[name].MaxRetries)
			}
			retries[shardKey(name, shard)] = retryInfo{Attempt: latest.attempt + 1, RetryOf: latest.id, RetryRoot: item.root, PriorExitCode: latest.exitCode}
		}
	}
	return controller.submit(ctx, config, []string{task}, ref, submittedRef, checkoutRoot, configRelative, retries)
}
