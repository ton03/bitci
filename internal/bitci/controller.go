package bitci

import (
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Controller struct {
	config         Config
	configPath     string
	checkoutRoot   string
	configRelative string
	stateDir       string
	db             *sql.DB
	githubAPI      string
	githubRepo     string
	worktreeMu     sync.Mutex
	configMu       sync.RWMutex
	ownerMu        sync.Mutex
	ownerRelease   func()
	ownerCount     int
	stageInit      sync.Once
	stageGate      chan struct{}
	recoveryMu     sync.Mutex
	recovered      bool
	serving        atomic.Bool
	activeMu       sync.Mutex
	activeJobs     map[int64]struct{}
	retryMu        sync.Mutex

	// ClusterListen, when set, makes Serve accept remote runners on this address.
	ClusterListen string
	// Labels are this machine's declared labels, on top of the detected ones.
	Labels   []string
	cacheDir string
	// Watch lists local branches that serve submits when they move.
	Watch        []string
	ReportStatus bool
	clusterMu    sync.Mutex
	leaseTTL     time.Duration
}

type Job struct {
	ID               int64  `json:"id"`
	Batch            string `json:"batch"`
	Task             string `json:"task"`
	SubmittedRef     string `json:"submitted_ref,omitempty"`
	Ref              string `json:"ref"`
	TestedSHA        string `json:"tested_sha,omitempty"`
	State            string `json:"state"`
	CreatedAt        string `json:"created_at"`
	StartedAt        string `json:"started_at,omitempty"`
	FinishedAt       string `json:"finished_at,omitempty"`
	ExitCode         *int   `json:"exit_code,omitempty"`
	LogPath          string `json:"log_path,omitempty"`
	Attempt          int    `json:"attempt"`
	RetryOf          *int64 `json:"retry_of,omitempty"`
	RetryRoot        int64  `json:"retry_root"`
	PriorExitCode    *int   `json:"prior_exit_code,omitempty"`
	QueueWaitSeconds int    `json:"queue_wait_seconds"`
	DurationSeconds  int    `json:"duration_seconds"`
	TerminalResult   string `json:"terminal_result,omitempty"`
	WorkerPID        *int   `json:"worker_pid,omitempty"`
	Runner           string `json:"runner,omitempty"`
	Shard            int    `json:"shard,omitempty"`
	configJSON       string
	checkoutRoot     string
	configRelative   string
	startedAt        string
}

func Open(configPath, stateDir string) (*Controller, error) {
	config, err := LoadConfig(configPath)
	if err != nil {
		return nil, err
	}
	absoluteConfig, err := canonicalConfigPath(configPath, true)
	if err != nil {
		return nil, err
	}
	stateDir = DefaultStateDir(absoluteConfig, stateDir)
	absoluteState, err := filepath.Abs(stateDir)
	if err != nil {
		return nil, err
	}
	controller, err := OpenState(absoluteConfig, absoluteState)
	if err != nil {
		return nil, err
	}
	controller.config = config
	if root, relative, err := checkoutLocation(controller.configPath); err == nil {
		controller.checkoutRoot = root
		controller.configRelative = relative
	}
	return controller, nil
}

// OpenState opens only local controller state. It does not read bitci.json.
// Use it for status from a process outside the configured checkout.
func OpenState(configPath, stateDir string) (*Controller, error) {
	configPath, err := canonicalConfigPath(configPath, false)
	if err != nil {
		return nil, err
	}
	stateDir = DefaultStateDir(configPath, stateDir)
	absoluteState, err := filepath.Abs(stateDir)
	if err != nil {
		return nil, err
	}
	stateDir = absoluteState
	if gitDirectory, err := gitCommonDirectory(configPath); err == nil && pathsOverlap(stateDir, gitDirectory) {
		return nil, fmt.Errorf("state directory must not overlap Git metadata")
	}
	if stateInsideGitMetadata(resolvedPathForComparison(stateDir)) || pathHasGitMetadataAncestor(stateDir) {
		return nil, fmt.Errorf("state directory must not overlap Git metadata")
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", filepath.Join(stateDir, "bitci.db"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA busy_timeout = 5000"); err != nil {
		db.Close()
		return nil, fmt.Errorf("configure SQLite busy timeout: %w", err)
	}
	controller := &Controller{configPath: configPath, stateDir: stateDir, db: db}
	controller.initStageGate()
	if err := controller.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return controller, nil
}

// ValidateStateDir returns an absolute state path outside Git metadata.
func ValidateStateDir(configPath, stateDir string) (string, error) {
	absoluteConfig, err := canonicalConfigPath(configPath, false)
	if err != nil {
		return "", err
	}
	stateDir = DefaultStateDir(absoluteConfig, stateDir)
	absoluteState, err := filepath.Abs(stateDir)
	if err != nil {
		return "", err
	}
	if gitDirectory, err := gitCommonDirectory(absoluteConfig); err == nil && pathsOverlap(absoluteState, gitDirectory) {
		return "", fmt.Errorf("state directory must not overlap Git metadata")
	}
	if stateInsideGitMetadata(resolvedPathForComparison(absoluteState)) || pathHasGitMetadataAncestor(absoluteState) {
		return "", fmt.Errorf("state directory must not overlap Git metadata")
	}
	return absoluteState, nil
}

func DefaultStateDir(configPath, stateDir string) string {
	if stateDir != "" {
		return stateDir
	}
	absoluteConfig, err := canonicalConfigPath(configPath, false)
	if err != nil {
		absoluteConfig = configPath
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(filepath.Dir(absoluteConfig), ".bitci")
	}
	digest := sha256.Sum256([]byte(absoluteConfig))
	return filepath.Join(home, ".local", "state", "bitci", hex.EncodeToString(digest[:6]))
}

func canonicalConfigPath(configPath string, requireExists bool) (string, error) {
	absolute, err := filepath.Abs(configPath)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if err == nil {
		return resolved, nil
	}
	if requireExists || !os.IsNotExist(err) {
		return "", fmt.Errorf("resolve config file: %w", err)
	}
	return resolvedPathForComparison(absolute), nil
}

func stateInsideGitMetadata(path string) bool {
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		if strings.EqualFold(filepath.Base(current), ".git") {
			return true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}

func pathHasGitMetadataAncestor(path string) bool {
	for current := resolvedPathForComparison(path); ; current = filepath.Dir(current) {
		head, headErr := os.Stat(filepath.Join(current, "HEAD"))
		objects, objectsErr := os.Stat(filepath.Join(current, "objects"))
		if headErr == nil && !head.IsDir() && objectsErr == nil && objects.IsDir() {
			return true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}

func (controller *Controller) Close() error { return controller.db.Close() }

func (controller *Controller) Plan(changedPaths []string) ([]string, error) {
	return controller.configSnapshot().Plan(changedPaths)
}

func (controller *Controller) configSnapshot() Config {
	controller.configMu.RLock()
	defer controller.configMu.RUnlock()
	return controller.config
}

func timestamp() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func (controller *Controller) DiskOK() error {
	return controller.diskOK(controller.configSnapshot().MinFreeBytes)
}

func (controller *Controller) diskOK(minFreeBytes uint64) error {
	if minFreeBytes == 0 {
		return nil
	}
	free, err := controller.diskFree()
	if err != nil {
		return err
	}
	if free < minFreeBytes {
		return fmt.Errorf("disk guard: %d bytes free, need %d", free, minFreeBytes)
	}
	return nil
}

func newBatch() (string, error) {
	bytes := make([]byte, 12)
	if _, err := io.ReadFull(rand.Reader, bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

func SplitPaths(value string) []string {
	if value == "" {
		return nil
	}
	return strings.Split(value, ",")
}
