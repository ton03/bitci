package bitci

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func (controller *Controller) checkoutSHA() (string, error) {
	return checkoutSHA(controller.gitDirectory())
}

func (controller *Controller) gitDirectory() string {
	if controller.checkoutRoot != "" {
		return controller.checkoutRoot
	}
	return filepath.Dir(controller.configPath)
}

func (controller *Controller) checkoutLocation() (string, string, error) {
	if controller.checkoutRoot != "" {
		return controller.checkoutRoot, controller.configRelative, nil
	}
	return checkoutLocation(controller.configPath)
}

func (controller *Controller) jobLocation(job Job) (string, string, error) {
	if job.checkoutRoot != "" {
		return job.checkoutRoot, job.configRelative, nil
	}
	return controller.checkoutLocation()
}

func checkoutLocation(configPath string) (string, string, error) {
	resolvedConfig, err := filepath.EvalSymlinks(configPath)
	if err != nil {
		return "", "", fmt.Errorf("resolve config file: %w", err)
	}
	configDirectory, err := filepath.EvalSymlinks(filepath.Dir(resolvedConfig))
	if err != nil {
		return "", "", fmt.Errorf("resolve config directory: %w", err)
	}
	command := exec.Command("git", "-C", configDirectory, "rev-parse", "--show-toplevel")
	output, err := command.Output()
	if err != nil {
		return "", "", fmt.Errorf("find checkout root: %w", err)
	}
	root, err := filepath.EvalSymlinks(strings.TrimSpace(string(output)))
	if err != nil {
		return "", "", fmt.Errorf("resolve checkout root: %w", err)
	}
	relative, ok := relativeWithin(root, configDirectory)
	if !ok {
		return "", "", fmt.Errorf("config must be inside its Git checkout")
	}
	return root, relative, nil
}

func gitCommonDirectory(configPath string) (string, error) {
	configDirectory := filepath.Dir(configPath)
	if resolvedConfig, err := filepath.EvalSymlinks(configPath); err == nil {
		configDirectory = filepath.Dir(resolvedConfig)
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("resolve config file: %w", err)
	}
	configDirectory, err := filepath.EvalSymlinks(configDirectory)
	if err != nil {
		return "", fmt.Errorf("resolve config directory: %w", err)
	}
	command := exec.Command("git", "-C", configDirectory, "rev-parse", "--git-common-dir")
	output, err := command.Output()
	if err != nil {
		return "", fmt.Errorf("find Git metadata directory: %w", err)
	}
	directory := strings.TrimSpace(string(output))
	if !filepath.IsAbs(directory) {
		directory = filepath.Join(configDirectory, directory)
	}
	directory, err = filepath.EvalSymlinks(directory)
	if err != nil {
		return "", fmt.Errorf("resolve Git metadata directory: %w", err)
	}
	return directory, nil
}

func checkoutSHA(directory string) (string, error) {
	command := exec.Command("git", "-C", directory, "rev-parse", "--verify", "HEAD^{commit}")
	output, err := command.Output()
	if err != nil {
		return "", err
	}
	sha := strings.TrimSpace(string(output))
	if !isCheckoutSHA(sha) {
		return "", fmt.Errorf("git returned invalid checkout SHA")
	}
	return sha, nil
}

func (controller *Controller) jobCheckout(ctx context.Context, job Job) (string, func() error, error) {
	controller.worktreeMu.Lock()
	defer controller.worktreeMu.Unlock()

	checkoutRoot, configRelative, err := controller.jobLocation(job)
	if err != nil {
		return "", func() error { return nil }, err
	}
	cleanup := func() error { return nil }
	root := filepath.Join(controller.stateDir, "worktrees")
	path := filepath.Join(root, fmt.Sprintf("job-%d", job.ID))
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", cleanup, err
	}
	if _, err := os.Lstat(path); err == nil {
		return "", cleanup, fmt.Errorf("job worktree already exists")
	} else if !os.IsNotExist(err) {
		return "", cleanup, err
	}
	if _, err := controller.db.Exec("UPDATE jobs SET cleanup_pending = 1 WHERE id = ?", job.ID); err != nil {
		return "", cleanup, err
	}
	cleanup = func() error { return controller.removeJobWorktree(job.ID, checkoutRoot) }
	if err := os.MkdirAll(filepath.Join(path, ".git"), 0o700); err != nil {
		return "", cleanup, err
	}
	if err := os.WriteFile(jobCheckoutOwnerPath(path), jobCheckoutOwner(job), 0o600); err != nil {
		return "", cleanup, err
	}
	objectFormat, err := gitAt(ctx, checkoutRoot, "rev-parse", "--show-object-format")
	if err != nil {
		return "", cleanup, fmt.Errorf("find source object format: %w", err)
	}
	initArgs := []string{"init", "--quiet"}
	if format := strings.TrimSpace(objectFormat); format != "" && format != "sha1" {
		initArgs = append(initArgs, "--object-format="+format)
	}
	if _, err := gitAt(ctx, path, initArgs...); err != nil {
		return "", cleanup, fmt.Errorf("initialize job worktree: %w", err)
	}
	objectCache, err := copyRecordedObjects(ctx, checkoutRoot, job.Ref, controller.stateDir, objectFormat)
	if err != nil {
		return "", cleanup, err
	}
	if err := os.WriteFile(filepath.Join(path, ".git", "objects", "info", "alternates"), []byte(objectCache+"\n"), 0o600); err != nil {
		return "", cleanup, fmt.Errorf("link recorded checkout objects: %w", err)
	}
	if _, err := gitAt(ctx, path, "checkout", "--quiet", "--detach", job.Ref); err != nil {
		return "", cleanup, fmt.Errorf("create job worktree: %w", err)
	}
	if err := copyCheckoutRefs(ctx, checkoutRoot, path); err != nil {
		return "", cleanup, fmt.Errorf("copy checkout refs: %w", err)
	}
	sha, err := checkoutSHA(path)
	if err != nil || !strings.EqualFold(sha, job.Ref) {
		return "", cleanup, fmt.Errorf("verify job worktree SHA")
	}
	if _, err := controller.db.Exec("UPDATE jobs SET tested_sha = ? WHERE id = ?", sha, job.ID); err != nil {
		return "", cleanup, err
	}
	return filepath.Join(path, configRelative), cleanup, nil
}

// copyCheckoutRefs preserves source branch and remote-tracking refs that point
// at objects in the recorded checkout. Tasks often use origin/main to find
// their comparison base, while each SHA job intentionally starts with fresh
// Git metadata.
func copyCheckoutRefs(ctx context.Context, sourceRoot, worktreeRoot string) error {
	output, err := gitAt(ctx, sourceRoot, "for-each-ref", "--format=%(refname) %(objectname) %(objecttype)", "refs/heads", "refs/remotes")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[2] != "commit" {
			continue
		}
		ref, sha := fields[0], fields[1]
		if _, err := gitAt(ctx, worktreeRoot, "cat-file", "-e", sha+"^{commit}"); err != nil {
			continue
		}
		if _, err := gitAt(ctx, worktreeRoot, "update-ref", ref, sha); err != nil {
			return fmt.Errorf("update %s: %w", ref, err)
		}
	}
	return nil
}

func copyRecordedObjects(ctx context.Context, checkoutRoot, ref, stateDir, objectFormat string) (string, error) {
	cacheRoot := objectCacheRoot(stateDir, checkoutRoot, ref, objectFormat)
	if _, err := os.Stat(cacheRoot); os.IsNotExist(err) {
		if err := os.MkdirAll(filepath.Dir(cacheRoot), 0o700); err != nil {
			return "", fmt.Errorf("create recorded checkout object cache: %w", err)
		}
		initArgs := []string{"init", "--bare", "--quiet"}
		if format := strings.TrimSpace(objectFormat); format != "" && format != "sha1" {
			initArgs = append(initArgs, "--object-format="+format)
		}
		if _, err := gitAt(ctx, filepath.Dir(cacheRoot), append(initArgs, cacheRoot)...); err != nil {
			return "", fmt.Errorf("initialize recorded checkout object cache: %w", err)
		}
	} else if err != nil {
		return "", fmt.Errorf("inspect recorded checkout object cache: %w", err)
	}
	if _, err := gitAt(ctx, cacheRoot, "cat-file", "-e", ref+"^{commit}"); err == nil {
		return filepath.Join(cacheRoot, "objects"), nil
	}
	pack := exec.CommandContext(ctx, "git", "-C", checkoutRoot, "pack-objects", "--stdout", "--revs", "--delta-base-offset")
	pack.Stdin = strings.NewReader(ref + "\n")
	packOutput, err := pack.StdoutPipe()
	if err != nil {
		return "", fmt.Errorf("prepare recorded checkout objects: %w", err)
	}
	var packError bytes.Buffer
	pack.Stderr = &packError
	index := exec.CommandContext(ctx, "git", "-C", cacheRoot, "index-pack", "--stdin", "--fix-thin", "--keep")
	index.Stdin = packOutput
	var indexError bytes.Buffer
	index.Stderr = &indexError
	if err := index.Start(); err != nil {
		_ = packOutput.Close()
		return "", fmt.Errorf("start recorded checkout object import: %w", err)
	}
	if err := pack.Start(); err != nil {
		_ = packOutput.Close()
		_ = index.Wait()
		return "", fmt.Errorf("start recorded checkout object export: %w", err)
	}
	packErr := pack.Wait()
	indexErr := index.Wait()
	if packErr != nil {
		return "", fmt.Errorf("export recorded checkout objects: %s: %w", strings.TrimSpace(packError.String()), packErr)
	}
	if indexErr != nil {
		return "", fmt.Errorf("import recorded checkout objects: %s: %w", strings.TrimSpace(indexError.String()), indexErr)
	}
	return filepath.Join(cacheRoot, "objects"), nil
}

func objectCacheRoot(stateDir, checkoutRoot, ref, objectFormat string) string {
	cacheDigest := sha256.Sum256([]byte(resolvedPathForComparison(checkoutRoot) + "\x00" + strings.ToLower(strings.TrimSpace(objectFormat)) + "\x00" + strings.ToLower(ref)))
	return filepath.Join(stateDir, "object-cache", hex.EncodeToString(cacheDigest[:8]))
}

func (controller *Controller) pruneObjectCaches() error {
	releaseStage, err := controller.acquireStageLock(context.Background())
	if err != nil {
		return err
	}
	defer releaseStage()
	return controller.pruneObjectCachesUnlocked()
}

func (controller *Controller) pruneObjectCachesUnlocked() error {
	root := filepath.Join(controller.stateDir, "object-cache")
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	rows, err := controller.db.Query("SELECT DISTINCT checkout_root, ref FROM jobs WHERE state IN ('queued', 'running') OR cleanup_pending = 1")
	if err != nil {
		return err
	}
	keep := map[string]bool{}
	for rows.Next() {
		var checkoutRoot, ref string
		if err := rows.Scan(&checkoutRoot, &ref); err != nil {
			rows.Close()
			return err
		}
		if checkoutRoot == "" || !isCheckoutSHA(ref) {
			continue
		}
		objectFormat, err := gitAt(context.Background(), checkoutRoot, "rev-parse", "--show-object-format")
		if err != nil {
			rows.Close()
			return nil
		}
		keep[filepath.Base(objectCacheRoot(controller.stateDir, checkoutRoot, ref, objectFormat))] = true
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || keep[entry.Name()] {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func jobCheckoutOwner(job Job) []byte {
	return []byte(fmt.Sprintf("%d\n%s\n", job.ID, strings.ToLower(job.Ref)))
}

func jobCheckoutOwnerPath(worktreeRoot string) string {
	return filepath.Join(worktreeRoot, ".git", "bitci-owner")
}

func verifyJobGitMetadata(gitDirectory string) error {
	root := filepath.Clean(gitDirectory)
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			relative, _ := filepath.Rel(root, path)
			return fmt.Errorf("worktree Git metadata contains symlink: %s", relative)
		}
		return nil
	})
}

func (controller *Controller) verifyJobWorktree(worktreeRoot, ref string, expectedOwner []byte) error {
	rootInfo, err := os.Lstat(worktreeRoot)
	if err != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("worktree root changed")
	}
	gitDirectory := filepath.Join(worktreeRoot, ".git")
	info, err := os.Lstat(gitDirectory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("worktree Git directory changed")
	}
	if err := verifyJobGitMetadata(gitDirectory); err != nil {
		return err
	}
	owner, err := os.ReadFile(jobCheckoutOwnerPath(worktreeRoot))
	if err != nil || !bytes.Equal(owner, expectedOwner) {
		return fmt.Errorf("worktree owner changed")
	}
	root, err := gitAt(context.Background(), worktreeRoot, "rev-parse", "--show-toplevel")
	if err != nil || !samePath(strings.TrimSpace(root), worktreeRoot) {
		return fmt.Errorf("worktree root changed")
	}
	common, err := gitAt(context.Background(), worktreeRoot, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil || !samePath(strings.TrimSpace(common), gitDirectory) {
		return fmt.Errorf("worktree Git directory escaped job")
	}
	flags, err := gitAt(context.Background(), worktreeRoot, "ls-files", "-v", "-z")
	if err != nil {
		return fmt.Errorf("read worktree index flags: %w", err)
	}
	for _, entry := range strings.Split(flags, "\x00") {
		if entry != "" && (entry[0] == 'S' || 'a' <= entry[0] && entry[0] <= 'z') {
			return fmt.Errorf("worktree index flags changed")
		}
	}
	status, err := gitAt(context.Background(), worktreeRoot, "status", "--porcelain", "--untracked-files=no")
	if err != nil {
		return fmt.Errorf("read worktree status: %w", err)
	}
	if status != "" {
		return fmt.Errorf("worktree tracked files changed: %s", strings.TrimSpace(status))
	}
	sha, err := checkoutSHA(worktreeRoot)
	if err != nil || !strings.EqualFold(sha, ref) {
		return fmt.Errorf("worktree SHA changed")
	}
	return nil
}

func (controller *Controller) workDirWithinWorktree(worktreeRoot, workDir string) bool {
	return worktreeRoot != "" && pathWithin(resolvedPathForComparison(worktreeRoot), resolvedPathForComparison(workDir))
}

func isCheckoutSHA(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	for _, character := range value {
		if !('0' <= character && character <= '9' || 'a' <= character && character <= 'f' || 'A' <= character && character <= 'F') {
			return false
		}
	}
	return true
}

func isCommitRef(value string) bool {
	if len(value) < 7 || len(value) > 64 {
		return false
	}
	for _, character := range value {
		if !('0' <= character && character <= '9' || 'a' <= character && character <= 'f' || 'A' <= character && character <= 'F') {
			return false
		}
	}
	return true
}
