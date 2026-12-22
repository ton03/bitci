package bitci

// Runs local branches without any CI service: when a watched branch moves,
// submit its new commit and cancel the work on the commit it replaced. A push
// to the coordinator's repository moves the branch, so nothing else is needed.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

const watchInterval = 5 * time.Second

type watched struct {
	sha, batch string
	reported   bool
}

// serveWatch checks the watched branches until the context ends. A problem is
// printed once, not on every tick.
func (controller *Controller) serveWatch(ctx context.Context, interval time.Duration) {
	problems := map[string]string{}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		for _, branch := range controller.Watch {
			message := ""
			if err := controller.watchBranch(ctx, branch); err != nil && ctx.Err() == nil {
				message = err.Error()
				if message != problems[branch] {
					fmt.Fprintf(os.Stderr, "BitCI watch %s: %s\n", branch, message)
				}
			}
			problems[branch] = message
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (controller *Controller) watchBranch(ctx context.Context, branch string) error {
	root, _, err := controller.checkoutLocation()
	if err != nil {
		return err
	}
	// The refs/heads/ prefix keeps the name from being read as a Git option.
	sha, err := resolveCommitSHA(ctx, root, "refs/heads/"+branch)
	if err != nil {
		return fmt.Errorf("read branch: %w", err)
	}
	var last watched
	err = controller.db.QueryRow("SELECT sha, batch, reported FROM watches WHERE branch = ?", branch).Scan(&last.sha, &last.batch, &last.reported)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if last.sha == sha {
		return controller.reportWatch(ctx, branch, last)
	}
	var changed []string
	if last.sha != "" {
		// An unreadable old commit, for example after a force push, runs everything.
		if output, err := gitAt(ctx, root, "diff", "--name-only", "--no-renames", "-z", last.sha, sha); err == nil {
			changed = strings.FieldsFunc(output, func(character rune) bool { return character == 0 })
		}
	}
	tasks, err := controller.Plan(changed)
	if err != nil {
		return err
	}
	if err := controller.cancelBatch(ctx, last.batch); err != nil {
		return fmt.Errorf("cancel superseded work: %w", err)
	}
	batch := ""
	if len(tasks) > 0 {
		jobs, err := controller.SubmitContext(ctx, tasks, sha)
		if err != nil {
			return err
		}
		batch = jobs[0].Batch
	}
	if _, err := controller.db.Exec("INSERT INTO watches(branch, sha, batch, reported) VALUES (?, ?, ?, 0) ON CONFLICT(branch) DO UPDATE SET sha = excluded.sha, batch = excluded.batch, reported = 0", branch, sha, batch); err != nil {
		return err
	}
	if batch != "" && controller.ReportStatus {
		return controller.postStatus(ctx, sha, "pending", "BitCI is running")
	}
	return nil
}

func (controller *Controller) cancelBatch(ctx context.Context, batch string) error {
	if batch == "" {
		return nil
	}
	rows, err := controller.db.Query("SELECT id FROM jobs WHERE batch = ? AND state IN ('queued', 'running') ORDER BY id", batch)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, id := range ids {
		if _, err := controller.CancelContext(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// reportWatch posts the result of a finished batch, once.
func (controller *Controller) reportWatch(ctx context.Context, branch string, last watched) error {
	if !controller.ReportStatus || last.reported || last.batch == "" {
		return nil
	}
	var active, broken int
	if err := controller.db.QueryRow("SELECT COALESCE(SUM(state IN ('queued', 'running')), 0), COALESCE(SUM(state != 'passed'), 0) FROM jobs WHERE batch = ?", last.batch).Scan(&active, &broken); err != nil {
		return err
	}
	if active > 0 {
		return nil
	}
	state, description := "success", "BitCI passed"
	if broken > 0 {
		state, description = "failure", "BitCI failed"
	}
	if err := controller.postStatus(ctx, last.sha, state, description); err != nil {
		return err
	}
	_, err := controller.db.Exec("UPDATE watches SET reported = 1 WHERE branch = ? AND batch = ?", branch, last.batch)
	return err
}

// postStatus sets a commit status on the origin repository. Only the state and
// a fixed description leave this machine.
func (controller *Controller) postStatus(ctx context.Context, sha, state, description string) error {
	token := os.Getenv("BITCI_GITHUB_TOKEN")
	if token == "" {
		return fmt.Errorf("commit status needs BITCI_GITHUB_TOKEN")
	}
	repository, err := controller.githubRepository()
	if err != nil {
		return err
	}
	api := controller.githubAPI
	if api == "" {
		api = "https://api.github.com"
	}
	body, err := json.Marshal(map[string]string{"state": state, "description": description, "context": "bitci"})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/repos/%s/statuses/%s", strings.TrimSuffix(api, "/"), repository, sha), bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Accept", "application/vnd.github+json")
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := (&http.Client{Timeout: 10 * time.Second}).Do(request)
	if err != nil {
		return fmt.Errorf("post commit status: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		return fmt.Errorf("post commit status: GitHub returned %s", response.Status)
	}
	return nil
}
