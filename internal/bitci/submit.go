package bitci

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

func (controller *Controller) Submit(taskNames []string, ref string) ([]Job, error) {
	return controller.SubmitContext(context.Background(), taskNames, ref)
}

func (controller *Controller) SubmitContext(ctx context.Context, taskNames []string, ref string) ([]Job, error) {
	requestedRef := strings.TrimSpace(ref)
	checkoutRoot, configRelative := "", ""
	submittedRef := requestedRef
	if sha, err := controller.checkoutSHA(); err == nil {
		if requestedRef != "" && !isCommitRef(requestedRef) {
			return nil, fmt.Errorf("requested ref must be a commit SHA")
		}
		var locationErr error
		checkoutRoot, configRelative, locationErr = controller.checkoutLocation()
		if locationErr != nil {
			return nil, locationErr
		}
		stagedSHA, err := controller.stagedCheckoutSHA()
		if err != nil {
			return nil, err
		}
		if requestedRef == "" {
			ref = sha
			submittedRef = sha
		} else {
			ref, err = resolveCommitSHA(ctx, checkoutRoot, requestedRef)
			if err != nil {
				return nil, fmt.Errorf("requested checkout SHA is unavailable: %w", err)
			}
		}
		if stagedSHA != "" && !strings.EqualFold(stagedSHA, ref) {
			return nil, fmt.Errorf("staged checkout SHA %s does not match requested SHA %s", stagedSHA, ref)
		}
		if err := recordedDirectoryExists(checkoutRoot, ref, configRelative); err != nil {
			return nil, err
		}
	} else if isCommitRef(requestedRef) {
		return nil, fmt.Errorf("cannot submit requested checkout SHA: checkout is unavailable")
	}
	return controller.submit(ctx, controller.configSnapshot(), taskNames, ref, submittedRef, checkoutRoot, configRelative, nil)
}

func resolveCommitSHA(ctx context.Context, checkoutRoot, ref string) (string, error) {
	resolved, err := gitAt(ctx, checkoutRoot, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return "", err
	}
	resolved = strings.TrimSpace(resolved)
	if !isCheckoutSHA(resolved) {
		return "", fmt.Errorf("Git returned an invalid commit SHA")
	}
	return strings.ToLower(resolved), nil
}

func recordedDirectoryExists(checkoutRoot, ref, relative string) error {
	if relative == "." || relative == "" {
		return nil
	}
	objectType, err := gitAt(context.Background(), checkoutRoot, "cat-file", "-t", ref+":"+filepath.ToSlash(relative))
	if err != nil || strings.TrimSpace(objectType) != "tree" {
		return fmt.Errorf("config directory does not exist at recorded checkout SHA")
	}
	return nil
}

type retryInfo struct {
	Attempt       int
	RetryOf       int64
	RetryRoot     int64
	PriorExitCode *int
}

func (controller *Controller) submit(ctx context.Context, config Config, taskNames []string, ref, submittedRef, checkoutRoot, configRelative string, retries map[string]retryInfo) ([]Job, error) {
	releaseStage, err := controller.acquireStageLock(ctx)
	if err != nil {
		return nil, fmt.Errorf("lock checkout for submit: %w", err)
	}
	defer releaseStage()
	ordered, err := config.Ordered(taskNames)
	if err != nil {
		return nil, err
	}
	if len(ordered) == 0 {
		return nil, fmt.Errorf("submit requires at least one task")
	}
	batch, err := newBatch()
	if err != nil {
		return nil, err
	}
	recordedRef := checkoutRoot != "" && isCheckoutSHA(ref)
	if recordedRef {
		if _, err := controller.db.Exec("INSERT INTO batch_refs(batch, checkout_root, ref) VALUES (?, ?, ?)", batch, checkoutRoot, ref); err != nil {
			return nil, err
		}
	}
	committed := false
	defer func() {
		if recordedRef && !committed {
			_, _ = controller.db.Exec("DELETE FROM batch_refs WHERE batch = ?", batch)
		}
	}()
	transaction, err := controller.db.Begin()
	if err != nil {
		return nil, err
	}
	defer transaction.Rollback()
	jobs := make([]Job, 0, len(ordered))
	configJSON, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	for _, taskName := range ordered {
		for _, shard := range shardNumbers(config.Tasks[taskName]) {
			retry := retries[shardKey(taskName, shard)]
			if retry.Attempt == 0 {
				retry.Attempt = 1
			}
			createdAt := timestamp()
			result, err := transaction.Exec(
				"INSERT INTO jobs(batch, task, ref, submitted_ref, config_json, checkout_root, config_relative, attempt, retry_of, retry_root, prior_exit_code, state, created_at, shard) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, 0), NULLIF(?, 0), ?, 'queued', ?, ?)",
				batch, taskName, ref, submittedRef, configJSON, checkoutRoot, configRelative, retry.Attempt, retry.RetryOf, retry.RetryRoot, retry.PriorExitCode, createdAt, shard,
			)
			if err != nil {
				return nil, err
			}
			id, err := result.LastInsertId()
			if err != nil {
				return nil, err
			}
			if retry.RetryRoot == 0 {
				if _, err := transaction.Exec("UPDATE jobs SET retry_root = ? WHERE id = ?", id, id); err != nil {
					return nil, err
				}
				retry.RetryRoot = id
			}
			job := Job{ID: id, Shard: shard, Batch: batch, Task: taskName, SubmittedRef: submittedRef, Ref: ref, State: "queued", CreatedAt: createdAt, Attempt: retry.Attempt, RetryRoot: retry.RetryRoot, PriorExitCode: retry.PriorExitCode, checkoutRoot: checkoutRoot, configRelative: configRelative}
			if retry.RetryOf != 0 {
				job.RetryOf = &retry.RetryOf
			}
			jobs = append(jobs, job)
		}
	}
	refCreated := false
	if recordedRef {
		if _, err := gitAt(context.Background(), checkoutRoot, "update-ref", batchRef(batch), ref); err != nil {
			return nil, fmt.Errorf("pin recorded checkout SHA: %w", err)
		}
		refCreated = true
	}
	if err := transaction.Commit(); err != nil {
		if refCreated {
			_, _ = gitAt(context.Background(), checkoutRoot, "update-ref", "-d", batchRef(batch))
		}
		return nil, err
	}
	committed = true
	return jobs, nil
}
