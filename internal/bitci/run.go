package bitci

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
)

func (controller *Controller) RunOnce(ctx context.Context, maxWorkers int) (bool, error) {
	if ctx.Err() != nil {
		return false, nil
	}
	release, err := controller.acquireOwner()
	if err != nil {
		return false, err
	}
	defer release()
	controller.recoveryMu.Lock()
	if !controller.recovered {
		err := controller.RecoverInterrupted()
		if err == nil {
			controller.recovered = true
		}
		controller.recoveryMu.Unlock()
		if err != nil {
			return false, err
		}
	} else {
		controller.recoveryMu.Unlock()
	}
	return controller.runOnce(ctx, maxWorkers)
}

func (controller *Controller) runOnce(ctx context.Context, maxWorkers int) (bool, error) {
	if ctx.Err() != nil {
		return false, nil
	}
	job, claimed, err := controller.claimContext(ctx, maxWorkers)
	if err != nil || !claimed {
		return false, err
	}
	endActive := controller.markActive(job.ID)
	defer endActive()
	shutdown := ctx
	ctx, cancelJob := context.WithCancel(ctx)
	defer cancelJob()
	go controller.watchCancel(ctx, cancelJob, job.ID)
	config, task, err := controller.jobConfig(job)
	if err != nil {
		return true, controller.finish(job, 127, false)
	}
	logFile, err := controller.startLog(&job)
	if err != nil {
		return true, controller.finish(job, 127, false)
	}
	if isCheckoutSHA(job.Ref) {
		if err := controller.writeJobLogHeader(logFile, job, task, maxWorkers); err != nil {
			logFile.Close()
			return true, controller.finish(job, 127, false)
		}
	}
	workDir := filepath.Dir(controller.configPath)
	worktreeRoot := ""
	var expectedOwner []byte
	cleanup := func() error { return nil }
	if isCheckoutSHA(job.Ref) {
		var err error
		workDir, cleanup, err = controller.jobCheckout(ctx, job)
		if err != nil {
			fmt.Fprintln(logFile, "BitCI could not stage recorded checkout SHA:", err)
			cleanupPending := false
			if cleanupErr := cleanup(); cleanupErr != nil {
				fmt.Fprintln(logFile, "BitCI could not remove job worktree:", cleanupErr)
				cleanupPending = true
			}
			logFile.Close()
			return true, controller.end(shutdown, job, 126, cleanupPending)
		}
		worktreeRoot = filepath.Join(controller.stateDir, "worktrees", fmt.Sprintf("job-%d", job.ID))
		expectedOwner = jobCheckoutOwner(job)
		if _, err := fmt.Fprintf(logFile, "BitCI worktree=%s\n", worktreeRoot); err != nil {
			logFile.Close()
			return true, controller.finish(job, 127, true)
		}
		if owner, readErr := os.ReadFile(jobCheckoutOwnerPath(worktreeRoot)); readErr != nil || !bytes.Equal(owner, expectedOwner) {
			fmt.Fprintln(logFile, "BitCI could not record job worktree identity")
			cleanupPending := cleanup() != nil
			logFile.Close()
			return true, controller.finish(job, 126, cleanupPending)
		}
		if err := controller.db.QueryRow("SELECT COALESCE(tested_sha, '') FROM jobs WHERE id = ?", job.ID).Scan(&job.TestedSHA); err != nil {
			logFile.Close()
			return true, controller.finish(job, 127, false)
		}
		if _, err := fmt.Fprintf(logFile, "BitCI tested_sha=%s\n", job.TestedSHA); err != nil {
			logFile.Close()
			return true, controller.finish(job, 127, false)
		}
	}
	code := 0
	if isCheckoutSHA(job.Ref) && !controller.workDirWithinWorktree(worktreeRoot, workDir) {
		fmt.Fprintln(logFile, "BitCI refuses a task work directory outside the recorded worktree")
		code = 126
	} else if isCheckoutSHA(job.Ref) && len(config.Prepare) > 0 && controller.hasUnsafePrepareCommand(config.Prepare, job.checkoutRoot, worktreeRoot, workDir) {
		fmt.Fprintln(logFile, "BitCI refuses an unsafe checkout-local prepare argument for a recorded SHA job")
		code = 126
	} else {
		runEnvironment := controller.jobRunEnvironment(job, workDir, worktreeRoot)
		if err := controller.addTaskEnvironment(runEnvironment, job, task); err != nil {
			fmt.Fprintln(logFile, "BitCI could not create the cache directory:", err)
			code = 127
		}
		if code == 0 && isCheckoutSHA(job.Ref) && len(config.Prepare) > 0 {
			code = controller.executeCommandForJobWithRunEnvironment(ctx, job.ID, config.Prepare, task.Timeout, logFile, workDir, runEnvironment)
		}
		if code == 0 && isCheckoutSHA(job.Ref) {
			if err := controller.verifyJobWorktree(worktreeRoot, job.Ref, expectedOwner); err != nil {
				fmt.Fprintln(logFile, "BitCI worktree changed after prepare:", err)
				code = 126
			}
		}
		if code == 0 && isCheckoutSHA(job.Ref) && !controller.workDirWithinWorktree(worktreeRoot, workDir) {
			fmt.Fprintln(logFile, "BitCI refuses a task work directory outside the recorded worktree")
			code = 126
		}
		if code == 0 && isCheckoutSHA(job.Ref) && controller.hasUnsafeCheckoutCommand(task.Run, job.checkoutRoot, worktreeRoot, workDir, task.Env) {
			fmt.Fprintln(logFile, "BitCI refuses an unsafe checkout-local task argument for a recorded SHA job")
			code = 126
		}
		if code == 0 {
			code = controller.executeForJobWithRunEnvironment(job.ID, ctx, task, logFile, workDir, runEnvironment)
		}
		if code == 0 && isCheckoutSHA(job.Ref) {
			if err := controller.verifyJobWorktree(worktreeRoot, job.Ref, expectedOwner); err != nil {
				fmt.Fprintln(logFile, "BitCI worktree changed after task:", err)
				code = 126
			}
		}
	}
	cleanupPending := false
	if err := cleanup(); err != nil {
		fmt.Fprintln(logFile, "BitCI could not remove job worktree:", err)
		cleanupPending = true
		if code == 0 {
			code = 125
		}
	}
	if err := logFile.Close(); err != nil && code == 0 {
		code = 127
	}
	return true, controller.end(shutdown, job, code, cleanupPending)
}

// end records a result. A run cut short because serve is stopping says nothing
// about the commit, so a commit job goes back to the queue. A job on the
// working tree fails: the files may differ on the next run.
func (controller *Controller) end(shutdown context.Context, job Job, code int, cleanupPending bool) error {
	if code == 0 || cleanupPending || !isCheckoutSHA(job.Ref) || !controller.serving.Load() || shutdown.Err() == nil || controller.cancelRequested(job.ID) {
		return controller.finish(job, code, cleanupPending)
	}
	controller.clusterMu.Lock()
	defer controller.clusterMu.Unlock()
	var lostRuns int
	if err := controller.db.QueryRow("SELECT lost_runs FROM jobs WHERE id = ?", job.ID).Scan(&lostRuns); err != nil {
		return err
	}
	return controller.loseRun(job, lostRuns)
}
