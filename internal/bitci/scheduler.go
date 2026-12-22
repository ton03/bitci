package bitci

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// runnerHost is one machine asking for work. Name is empty for the coordinator.
type runnerHost struct {
	Name      string
	Slots     int
	FreeBytes uint64
	Labels    []string
}

func (controller *Controller) claim(maxWorkers int) (Job, bool, error) {
	return controller.claimContext(context.Background(), maxWorkers)
}

func (controller *Controller) claimContext(ctx context.Context, maxWorkers int) (Job, bool, error) {
	return controller.claimFor(ctx, runnerHost{Slots: maxWorkers})
}

// claimFor claims the oldest runnable job for one host. Slots and resource
// limits count only that host's running jobs.
func (controller *Controller) claimFor(ctx context.Context, host runnerHost) (Job, bool, error) {
	releaseStage, err := controller.acquireStageLock(ctx)
	if err != nil {
		return Job{}, false, fmt.Errorf("lock checkout for claim: %w", err)
	}
	defer releaseStage()
	if host.Slots < 1 {
		return Job{}, false, fmt.Errorf("max-workers must be positive")
	}
	transaction, err := controller.db.Begin()
	if err != nil {
		return Job{}, false, err
	}
	defer transaction.Rollback()
	var pinned *Job
	pinnedCreated := false
	committed := false
	defer func() {
		if pinned != nil && pinnedCreated && !committed {
			_ = controller.removeBatchRefIfOwned(*pinned)
		}
	}()
	var active int
	if err := transaction.QueryRow("SELECT COUNT(*) FROM jobs WHERE state = 'running' AND runner = ?", host.Name).Scan(&active); err != nil {
		return Job{}, false, err
	}
	if active >= host.Slots {
		return Job{}, false, nil
	}
	rows, err := transaction.Query("SELECT id, batch, task, COALESCE(submitted_ref, ''), ref, COALESCE(config_json, ''), COALESCE(checkout_root, ''), COALESCE(config_relative, ''), state, shard FROM jobs WHERE state = 'queued' ORDER BY id")
	if err != nil {
		return Job{}, false, err
	}
	defer rows.Close()
	changed := false
	for rows.Next() {
		var job Job
		if err := rows.Scan(&job.ID, &job.Batch, &job.Task, &job.SubmittedRef, &job.Ref, &job.configJSON, &job.checkoutRoot, &job.configRelative, &job.State, &job.Shard); err != nil {
			return Job{}, false, err
		}
		config, task, err := controller.jobConfig(job)
		if err != nil {
			if _, updateErr := transaction.Exec("UPDATE jobs SET state = 'failed', finished_at = ?, exit_code = 127, terminal_result = 'failed' WHERE id = ?", timestamp(), job.ID); updateErr != nil {
				return Job{}, false, updateErr
			}
			changed = true
			continue
		}
		if len(task.Requires) > 0 {
			labels := host.Labels
			if host.Name == "" {
				labels = hostLabels(controller.Labels)
			}
			if !hasLabels(labels, task.Requires) {
				continue
			}
		}
		if host.Name == "" {
			if err := controller.diskOK(config.MinFreeBytes); err != nil {
				return Job{}, false, err
			}
		} else if !isCheckoutSHA(job.Ref) || host.FreeBytes < config.MinFreeBytes {
			continue
		}
		ready, blocked, err := controller.ready(transaction, job, task)
		if err != nil {
			return Job{}, false, err
		}
		if blocked {
			if _, err := transaction.Exec("UPDATE jobs SET state = 'cancelled', finished_at = ?, terminal_result = 'cancelled' WHERE id = ?", timestamp(), job.ID); err != nil {
				return Job{}, false, err
			}
			changed = true
			continue
		}
		if !ready {
			continue
		}
		if free, err := controller.resourcesFree(transaction, host.Name, task, config); err != nil || !free {
			if err != nil {
				return Job{}, false, err
			}
			continue
		}
		if isCheckoutSHA(job.Ref) {
			created, err := controller.pinClaimedJob(ctx, transaction, &job)
			if err != nil {
				return Job{}, false, err
			}
			pinnedJob := job
			pinned = &pinnedJob
			pinnedCreated = created
		}
		now := timestamp()
		if _, err := transaction.Exec("UPDATE jobs SET state = 'running', started_at = ?, queue_wait_seconds = MAX(0, CAST(strftime('%s', ?) - strftime('%s', created_at) AS INTEGER)), runner = ? WHERE id = ?", now, now, host.Name, job.ID); err != nil {
			return Job{}, false, err
		}
		for _, resource := range task.Resources {
			if _, err := transaction.Exec("INSERT INTO leases(resource, job_id) VALUES (?, ?)", resource, job.ID); err != nil {
				return Job{}, false, err
			}
		}
		job.State = "running"
		job.Runner = host.Name
		if err := rows.Close(); err != nil {
			return Job{}, false, err
		}
		if err := transaction.Commit(); err != nil {
			return Job{}, false, err
		}
		committed = true
		return job, true, nil
	}
	if err := rows.Err(); err != nil {
		return Job{}, false, err
	}
	if changed {
		if err := transaction.Commit(); err != nil {
			return Job{}, false, err
		}
		return Job{}, false, controller.releaseFinishedBatchRefsUnlocked()
	}
	return Job{}, false, nil
}

func (controller *Controller) pinClaimedJob(ctx context.Context, transaction *sql.Tx, job *Job) (bool, error) {
	if job.checkoutRoot == "" {
		root, relative, err := controller.checkoutLocation()
		if err != nil {
			return false, fmt.Errorf("find checkout for recorded SHA: %w", err)
		}
		job.checkoutRoot, job.configRelative = root, relative
		if _, err := transaction.Exec("UPDATE jobs SET checkout_root = ?, config_relative = ? WHERE batch = ?", root, relative, job.Batch); err != nil {
			return false, err
		}
	}
	job.Ref = strings.ToLower(job.Ref)
	created := false
	var existing string
	if err := transaction.QueryRow("SELECT ref FROM batch_refs WHERE batch = ?", job.Batch).Scan(&existing); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
		created = true
	} else if !strings.EqualFold(existing, job.Ref) {
		return false, fmt.Errorf("batch %s has unexpected recorded ref", job.Batch)
	}
	actual, err := gitAt(ctx, job.checkoutRoot, "rev-parse", "--verify", batchRef(job.Batch)+"^{commit}")
	if err == nil {
		if !strings.EqualFold(strings.TrimSpace(actual), job.Ref) {
			return false, fmt.Errorf("batch %s ref changed unexpectedly", job.Batch)
		}
	} else {
		created = true
	}
	if _, err := transaction.Exec("INSERT OR REPLACE INTO batch_refs(batch, checkout_root, ref) VALUES (?, ?, ?)", job.Batch, job.checkoutRoot, job.Ref); err != nil {
		return false, err
	}
	if _, err := gitAt(ctx, job.checkoutRoot, "update-ref", batchRef(job.Batch), job.Ref); err != nil {
		return false, fmt.Errorf("pin recorded checkout SHA: %w", err)
	}
	return created, nil
}

func (controller *Controller) removeBatchRefIfOwned(job Job) error {
	var protected int
	if err := controller.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE batch = ? AND (state IN ('queued', 'running') OR cleanup_pending = 1)", job.Batch).Scan(&protected); err != nil || protected != 0 {
		return err
	}
	actual, err := gitAt(context.Background(), job.checkoutRoot, "rev-parse", "--verify", batchRef(job.Batch)+"^{commit}")
	if err != nil || !strings.EqualFold(strings.TrimSpace(actual), job.Ref) {
		return nil
	}
	_, err = gitAt(context.Background(), job.checkoutRoot, "update-ref", "-d", batchRef(job.Batch))
	return err
}

func (controller *Controller) ready(transaction *sql.Tx, job Job, task Task) (bool, bool, error) {
	for _, need := range task.Needs {
		// A sharded task has passed only when every shard has.
		var total, passed, broken int
		err := transaction.QueryRow("SELECT COUNT(*), COALESCE(SUM(state = 'passed'), 0), COALESCE(SUM(state IN ('failed', 'cancelled')), 0) FROM jobs WHERE batch = ? AND task = ?", job.Batch, need).Scan(&total, &passed, &broken)
		if err != nil {
			return false, false, err
		}
		if broken > 0 {
			return false, true, nil
		}
		if total == 0 || passed != total {
			return false, false, nil
		}
	}
	return true, false, nil
}

func (controller *Controller) resourcesFree(transaction *sql.Tx, runner string, task Task, config Config) (bool, error) {
	snapshots := map[string]Config{}
	for _, resource := range task.Resources {
		rows, err := transaction.Query("SELECT COALESCE(jobs.config_json, '') FROM leases JOIN jobs ON jobs.id = leases.job_id WHERE leases.resource = ? AND jobs.runner = ?", resource, runner)
		if err != nil {
			return false, err
		}
		limit := config.Resources[resource]
		held := 0
		for rows.Next() {
			var snapshot string
			if err := rows.Scan(&snapshot); err != nil {
				rows.Close()
				return false, err
			}
			held++
			leaseConfig, ok := snapshots[snapshot]
			if !ok {
				var err error
				leaseConfig, err = controller.snapshotConfig(snapshot)
				if err != nil {
					rows.Close()
					return false, err
				}
				snapshots[snapshot] = leaseConfig
			}
			if leaseConfig.Resources[resource] < limit {
				limit = leaseConfig.Resources[resource]
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return false, err
		}
		if err := rows.Close(); err != nil {
			return false, err
		}
		if held >= limit {
			return false, nil
		}
	}
	return true, nil
}

func (controller *Controller) jobConfig(job Job) (Config, Task, error) {
	config, err := controller.snapshotConfig(job.configJSON)
	if err != nil {
		return Config{}, Task{}, err
	}
	task, ok := config.Tasks[job.Task]
	if !ok {
		return Config{}, Task{}, fmt.Errorf("queued job references unknown task %q", job.Task)
	}
	return config, task, nil
}

func (controller *Controller) snapshotConfig(snapshot string) (Config, error) {
	if snapshot == "" {
		return controller.configSnapshot(), nil
	}
	var config Config
	if err := json.Unmarshal([]byte(snapshot), &config); err != nil {
		return Config{}, fmt.Errorf("decode queued job configuration: %w", err)
	}
	if err := config.Validate(); err != nil {
		return Config{}, fmt.Errorf("validate queued job configuration: %w", err)
	}
	return config, nil
}
