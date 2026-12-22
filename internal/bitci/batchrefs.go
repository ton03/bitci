package bitci

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func batchRef(batch string) string {
	return "refs/bitci/jobs/" + batch
}

func (controller *Controller) cleanupOrphanBatchRefs() error {
	releaseStage, err := controller.acquireStageLock(context.Background())
	if err != nil {
		return err
	}
	defer releaseStage()
	rows, err := controller.db.Query("SELECT batch, checkout_root, ref FROM batch_refs")
	if err != nil {
		return err
	}
	type ownedBatchRef struct{ batch, checkoutRoot, expected string }
	var refs []ownedBatchRef
	for rows.Next() {
		var ref ownedBatchRef
		if err := rows.Scan(&ref.batch, &ref.checkoutRoot, &ref.expected); err != nil {
			rows.Close()
			return err
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, owned := range refs {
		var active int
		if err := controller.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE batch = ? AND (state IN ('queued', 'running') OR cleanup_pending = 1)", owned.batch).Scan(&active); err != nil {
			return err
		}
		actual, refErr := gitAt(context.Background(), owned.checkoutRoot, "rev-parse", "--verify", batchRef(owned.batch)+"^{commit}")
		if refErr != nil {
			if _, repoErr := gitAt(context.Background(), owned.checkoutRoot, "rev-parse", "--git-dir"); repoErr != nil {
				continue
			}
		}
		if active != 0 {
			if refErr != nil {
				if _, objectErr := gitAt(context.Background(), owned.checkoutRoot, "cat-file", "-e", owned.expected+"^{commit}"); objectErr != nil {
					continue
				}
				if _, err := gitAt(context.Background(), owned.checkoutRoot, "update-ref", batchRef(owned.batch), owned.expected); err != nil {
					return fmt.Errorf("restore missing batch ref: %w", err)
				}
				continue
			}
			if !strings.EqualFold(strings.TrimSpace(actual), owned.expected) {
				return fmt.Errorf("batch ref %s changed unexpectedly", owned.batch)
			}
			continue
		}
		if refErr == nil && strings.EqualFold(strings.TrimSpace(actual), owned.expected) {
			if _, err := gitAt(context.Background(), owned.checkoutRoot, "update-ref", "-d", batchRef(owned.batch)); err != nil {
				return fmt.Errorf("remove orphan batch ref: %w", err)
			}
		}
		if _, err := controller.db.Exec("DELETE FROM batch_refs WHERE batch = ?", owned.batch); err != nil {
			return err
		}
	}
	return nil
}

func (controller *Controller) releaseBatchRef(batch, checkoutRoot string) error {
	return controller.releaseBatchRefContext(context.Background(), batch, checkoutRoot)
}

func (controller *Controller) releaseBatchRefContext(ctx context.Context, batch, checkoutRoot string) error {
	releaseStage, err := controller.acquireStageLock(ctx)
	if err != nil {
		return err
	}
	defer releaseStage()
	return controller.releaseBatchRefUnlockedContext(ctx, batch, checkoutRoot)
}

func (controller *Controller) releaseBatchRefUnlocked(batch, checkoutRoot string) error {
	return controller.releaseBatchRefUnlockedContext(context.Background(), batch, checkoutRoot)
}

func (controller *Controller) releaseBatchRefUnlockedContext(ctx context.Context, batch, checkoutRoot string) error {
	var protected int
	if err := controller.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE batch = ? AND (state IN ('queued', 'running') OR cleanup_pending = 1)", batch).Scan(&protected); err != nil || protected != 0 {
		return err
	}
	var expected string
	if err := controller.db.QueryRow("SELECT ref FROM jobs WHERE batch = ? LIMIT 1", batch).Scan(&expected); err != nil {
		return err
	}
	if !isCheckoutSHA(expected) {
		_, _ = controller.db.Exec("DELETE FROM batch_refs WHERE batch = ?", batch)
		return nil
	}
	if checkoutRoot == "" {
		var err error
		checkoutRoot, _, err = controller.checkoutLocation()
		if err != nil {
			return fmt.Errorf("find checkout for batch ref: %w", err)
		}
	}
	ref := batchRef(batch)
	actual, err := gitAt(ctx, checkoutRoot, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil || !strings.EqualFold(strings.TrimSpace(actual), expected) {
		return nil
	}
	_, err = gitAt(ctx, checkoutRoot, "update-ref", "-d", ref)
	if err == nil {
		_, _ = controller.db.Exec("DELETE FROM batch_refs WHERE batch = ?", batch)
	}
	return err
}

func (controller *Controller) releaseFinishedBatchRefs() error {
	releaseStage, err := controller.acquireStageLock(context.Background())
	if err != nil {
		return err
	}
	defer releaseStage()
	return controller.releaseFinishedBatchRefsUnlocked()
}

func (controller *Controller) releaseFinishedBatchRefsUnlocked() error {
	rows, err := controller.db.Query("SELECT batch, COALESCE(checkout_root, '') FROM jobs GROUP BY batch HAVING SUM(CASE WHEN state IN ('queued', 'running') OR cleanup_pending = 1 THEN 1 ELSE 0 END) = 0")
	if err != nil {
		return err
	}
	type batchLocation struct{ batch, checkoutRoot string }
	var batches []batchLocation
	for rows.Next() {
		var item batchLocation
		if err := rows.Scan(&item.batch, &item.checkoutRoot); err != nil {
			rows.Close()
			return err
		}
		batches = append(batches, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, item := range batches {
		if err := controller.releaseBatchRefUnlocked(item.batch, item.checkoutRoot); err != nil {
			return err
		}
	}
	return nil
}

func (controller *Controller) removeJobWorktree(id int64, _ string) error {
	controller.worktreeMu.Lock()
	defer controller.worktreeMu.Unlock()

	path := filepath.Join(controller.stateDir, "worktrees", fmt.Sprintf("job-%d", id))
	var ref string
	if err := controller.db.QueryRow("SELECT ref FROM jobs WHERE id = ?", id).Scan(&ref); err != nil {
		return err
	}
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	rootInfo, err := os.Lstat(path)
	if err != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refuse to remove changed job worktree root")
	}
	owner, err := os.ReadFile(jobCheckoutOwnerPath(path))
	if err != nil || !bytes.Equal(owner, jobCheckoutOwner(Job{ID: id, Ref: ref})) {
		return fmt.Errorf("refuse to remove unverified job worktree")
	}
	info, err := os.Lstat(filepath.Join(path, ".git"))
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refuse to remove job worktree with changed Git directory")
	}
	if err := verifyJobGitMetadata(filepath.Join(path, ".git")); err != nil {
		return fmt.Errorf("refuse to remove job worktree with changed Git metadata: %w", err)
	}
	return os.RemoveAll(path)
}
