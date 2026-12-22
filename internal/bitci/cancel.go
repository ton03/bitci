package bitci

// Cancelling a running job only records the request. The process that runs the
// job sees it and stops the task, so no other process signals its processes.

import (
	"context"
	"time"
)

const (
	cancelledCode      = 130
	cancelPollInterval = 500 * time.Millisecond
)

func (controller *Controller) requestCancel(id int64) (bool, error) {
	result, err := controller.db.Exec("UPDATE jobs SET cancel_requested = 1 WHERE id = ? AND state = 'running'", id)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (controller *Controller) cancelRequested(id int64) bool {
	var requested bool
	err := controller.db.QueryRow("SELECT cancel_requested FROM jobs WHERE id = ?", id).Scan(&requested)
	return err == nil && requested
}

func (controller *Controller) watchCancel(ctx context.Context, cancel context.CancelFunc, id int64) {
	ticker := time.NewTicker(cancelPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if controller.cancelRequested(id) {
				cancel()
				return
			}
		}
	}
}
