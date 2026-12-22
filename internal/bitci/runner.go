package bitci

// Runner side of distributed execution. The runner reuses the local controller:
// it fetches the exact commit, queues the one task it was given in a private
// state directory, runs it with the same checks, and streams the log back.

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type RunnerOptions struct {
	JoinFile string
	StateDir string
	Name     string
	Slots    int
	Interval time.Duration
	Labels   []string
	// maxLoad overrides busyLoadPerCPU in tests, which run on busy machines.
	maxLoad float64
}

type runnerClient struct {
	options RunnerOptions
	source  string
	fetchMu sync.Mutex
}

// RunRunner pulls jobs from the coordinator until the context ends.
func RunRunner(ctx context.Context, options RunnerOptions) error {
	if options.JoinFile == "" || options.StateDir == "" {
		return fmt.Errorf("runner needs --join and --state-dir")
	}
	if options.Slots < 1 {
		return fmt.Errorf("max-workers must be positive")
	}
	if options.Name == "" {
		host, err := os.Hostname()
		if err != nil {
			return err
		}
		options.Name, _, _ = strings.Cut(host, ".")
	}
	if !validRunnerName(options.Name) {
		return fmt.Errorf("runner name must be 1-64 letters, digits, dot, dash, or underscore")
	}
	stateDir, err := filepath.Abs(options.StateDir)
	if err != nil {
		return err
	}
	options.StateDir = stateDir
	if options.Interval <= 0 {
		options.Interval = time.Second
	}
	if options.maxLoad == 0 {
		options.maxLoad = busyLoadPerCPU * float64(runtime.NumCPU())
	}
	client := &runnerClient{options: options, source: filepath.Join(stateDir, "source")}
	if _, _, err := client.connect(); err != nil {
		return err
	}
	if err := client.prepareSource(ctx); err != nil {
		return err
	}
	var slots sync.WaitGroup
	failures := make(chan error, options.Slots)
	for slot := 0; slot < options.Slots; slot++ {
		controller, err := client.openSlot(slot)
		if err != nil {
			return err
		}
		defer controller.Close()
		slots.Add(1)
		go func() {
			defer slots.Done()
			failures <- client.work(ctx, controller)
		}()
	}
	slots.Wait()
	close(failures)
	var joined []error
	for err := range failures {
		joined = append(joined, err)
	}
	return errors.Join(joined...)
}

// prepareSource creates the Git repository that receives fetched commits. It
// never has a working tree of its own; every job checks out into a new one.
func (client *runnerClient) prepareSource(ctx context.Context) error {
	if err := os.MkdirAll(client.source, 0o700); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(client.source, ".git")); err == nil {
		return nil
	}
	if _, err := gitAt(ctx, client.source, "init", "--quiet"); err != nil {
		return fmt.Errorf("initialize runner source: %w", err)
	}
	config := []byte(`{"version":1,"tasks":{"runner":{"run":["true"]}}}`)
	return os.WriteFile(filepath.Join(client.source, "bitci.json"), config, 0o600)
}

func (client *runnerClient) openSlot(slot int) (*Controller, error) {
	controller, err := Open(filepath.Join(client.source, "bitci.json"), filepath.Join(client.options.StateDir, fmt.Sprintf("slot-%d", slot)))
	if err != nil {
		return nil, err
	}
	// Slots share one cache, so a dependency is downloaded once per machine.
	controller.cacheDir = filepath.Join(client.options.StateDir, "cache")
	release, err := controller.acquireOwner()
	if err != nil {
		controller.Close()
		return nil, fmt.Errorf("another runner uses this state directory: %w", err)
	}
	// Stop processes left by a previous crash. The coordinator owns the queue,
	// so nothing left here may run again.
	err = controller.RecoverInterrupted()
	release()
	if err == nil {
		controller.recovered = true
		_, err = controller.db.Exec("UPDATE jobs SET state = 'cancelled' WHERE state IN ('queued', 'running')")
	}
	if err != nil {
		controller.Close()
		return nil, err
	}
	return controller, nil
}

// connect rereads the join file so a restarted coordinator is picked up.
func (client *runnerClient) connect() (joinInfo, *http.Client, error) {
	var join joinInfo
	data, err := os.ReadFile(client.options.JoinFile)
	if err != nil {
		return join, nil, fmt.Errorf("read join file: %w", err)
	}
	if err := json.Unmarshal(data, &join); err != nil || !strings.HasPrefix(join.URL, "https://") || join.Token == "" {
		return join, nil, fmt.Errorf("join file is not valid")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(join.CA)) {
		return join, nil, fmt.Errorf("join file has no certificate")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, DisableKeepAlives: true}
	return join, &http.Client{Transport: transport}, nil
}

func (client *runnerClient) post(ctx context.Context, path string, input, output any) (int, error) {
	join, httpClient, err := client.connect()
	if err != nil {
		return 0, err
	}
	body, err := json.Marshal(input)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, join.URL+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	request.Header.Set("Authorization", "Bearer "+join.Token)
	response, err := httpClient.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusOK && output != nil {
		return response.StatusCode, json.NewDecoder(response.Body).Decode(output)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode, nil
}

func (client *runnerClient) work(ctx context.Context, controller *Controller) error {
	lastProblem := ""
	labels := hostLabels(client.options.Labels)
	for ctx.Err() == nil {
		var job claimResponse
		free, err := controller.diskFree()
		if err != nil {
			return err
		}
		busy := loadAverage() > client.options.maxLoad
		var status int
		if !busy {
			status, err = client.post(ctx, "/v1/claim", claimRequest{Runner: client.options.Name, Slots: client.options.Slots, FreeBytes: free, Labels: labels}, &job)
		}
		problem := ""
		switch {
		case busy:
			problem = "machine is busy, not taking jobs"
		case err != nil:
			problem = "coordinator unreachable: " + err.Error()
		case status == http.StatusOK:
			client.run(ctx, controller, job)
			continue
		case status != http.StatusNoContent:
			problem = fmt.Sprintf("coordinator refused claim: HTTP %d", status)
		}
		if problem != lastProblem && ctx.Err() == nil {
			if problem == "" {
				problem = "connected"
			}
			fmt.Fprintln(os.Stderr, "BitCI runner:", problem)
			lastProblem = strings.TrimPrefix(problem, "connected")
		}
		select {
		case <-ctx.Done():
		case <-time.After(client.options.Interval):
		}
	}
	return nil
}

// run executes one claimed job. It stops the task when the lease cannot be
// renewed, before the coordinator may hand the job to someone else.
func (client *runnerClient) run(ctx context.Context, controller *Controller, job claimResponse) {
	runContext, stop := context.WithCancel(ctx)
	defer stop()
	var mu sync.Mutex
	logPath := ""
	var sent int64
	// Atomic so a hung request cannot delay the watchdog. Wall clock on purpose:
	// the monotonic clock stops while a laptop sleeps.
	var renewed atomic.Int64
	renewed.Store(time.Now().UnixNano())
	leaseLost := false
	beat := func() {
		mu.Lock()
		defer mu.Unlock()
		if leaseLost {
			return
		}
		chunk := readLogChunk(logPath, sent)
		var reply beatResponse
		// The lease runs from when the coordinator saw the request, so count from before it.
		started := time.Now().UnixNano()
		status, err := client.post(context.Background(), "/v1/beat", beatRequest{ID: job.ID, Lease: job.Lease, Offset: sent, Log: chunk}, &reply)
		switch {
		case err == nil && status == http.StatusOK:
			sent = reply.Offset
			renewed.Store(started)
			if reply.Cancel {
				stop()
			}
		case err == nil && status == http.StatusConflict:
			leaseLost = true
			stop()
		}
	}
	finished := make(chan struct{})
	var watchers sync.WaitGroup
	watchers.Add(2)
	go func() {
		defer watchers.Done()
		ticker := time.NewTicker(job.TTL / 12)
		defer ticker.Stop()
		for {
			select {
			case <-finished:
				return
			case <-ticker.C:
				beat()
			}
		}
	}()
	go func() {
		defer watchers.Done()
		ticker := time.NewTicker(min(job.TTL/20, time.Second))
		defer ticker.Stop()
		for {
			select {
			case <-finished:
				return
			case <-ticker.C:
				if time.Duration(time.Now().UnixNano()-renewed.Load()) > job.TTL/2 {
					stop()
				}
			}
		}
	}()

	result := doneRequest{ID: job.ID, Lease: job.Lease}
	local, err := client.queue(runContext, controller, job)
	if err == nil {
		mu.Lock()
		logPath = filepath.Join(controller.stateDir, "logs", fmt.Sprintf("job-%d.log", local))
		mu.Unlock()
		var ran bool
		ran, err = controller.RunOnce(runContext, 1)
		if err == nil && !ran {
			err = fmt.Errorf("task was not claimed")
		}
	}
	close(finished)
	watchers.Wait()
	if err == nil {
		var code *int
		err = controller.db.QueryRow("SELECT exit_code, COALESCE(tested_sha, '') FROM jobs WHERE id = ?", local).Scan(&code, &result.TestedSHA)
		if err == nil && code != nil {
			result.Code = *code
		}
	}
	// A stopped run or a setup failure says nothing about the commit.
	if runContext.Err() != nil || err != nil {
		result.Lost = true
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "BitCI runner: job %d could not run: %v\n", job.ID, err)
	}
	// Flush the remaining log, then report until the lease would be gone anyway.
	for previous := int64(-1); previous != sent && !leaseLost; {
		previous = sent
		beat()
	}
	for deadline := time.Now().Add(job.TTL); !leaseLost && time.Now().Before(deadline); {
		status, err := client.post(context.Background(), "/v1/done", result, nil)
		if err == nil && status != http.StatusInternalServerError {
			return
		}
		if ctx.Err() != nil {
			return
		}
		time.Sleep(client.options.Interval)
	}
}

// queue fetches the job's commit and records it in the slot's private queue.
func (client *runnerClient) queue(ctx context.Context, controller *Controller, job claimResponse) (int64, error) {
	if err := client.fetch(ctx, job); err != nil {
		return 0, err
	}
	task, ok := job.Config.Tasks[job.Task]
	if !ok || !isCheckoutSHA(job.Ref) || !filepath.IsLocal(filepath.Join(".", job.ConfigRelative)) {
		return 0, fmt.Errorf("coordinator sent an invalid job")
	}
	// Dependencies passed and labels matched on the coordinator.
	task.Needs, task.Requires = nil, nil
	if job.Shard > 0 {
		environment := map[string]string{"BITCI_SHARD": strconv.Itoa(job.Shard), "BITCI_SHARDS": strconv.Itoa(task.Shards)}
		for name, value := range task.Env {
			environment[name] = value
		}
		task.Env, task.Shards = environment, 0
	}
	config := job.Config
	config.Tasks = map[string]Task{job.Task: task}
	if err := config.Validate(); err != nil {
		return 0, err
	}
	jobs, err := controller.submit(ctx, config, []string{job.Task}, job.Ref, job.SubmittedRef, client.source, job.ConfigRelative, nil)
	if err != nil {
		return 0, err
	}
	return jobs[0].ID, nil
}

func (client *runnerClient) fetch(ctx context.Context, job claimResponse) error {
	client.fetchMu.Lock()
	defer client.fetchMu.Unlock()
	join, _, err := client.connect()
	if err != nil {
		return err
	}
	authority := filepath.Join(client.options.StateDir, "coordinator.pem")
	if err := os.WriteFile(authority, []byte(join.CA), 0o600); err != nil {
		return err
	}
	// The token goes through the environment so it never appears in a process list.
	settings := [][2]string{
		{"http.sslCAInfo", authority},
		{"http.extraHeader", "Authorization: Bearer " + join.Token},
		{"http.proxy", ""},
		{"credential.helper", ""},
	}
	environment := append(os.Environ(), "GIT_TERMINAL_PROMPT=0", fmt.Sprintf("GIT_CONFIG_COUNT=%d", len(settings)))
	for index, setting := range settings {
		environment = append(environment, fmt.Sprintf("GIT_CONFIG_KEY_%d=%s", index, setting[0]), fmt.Sprintf("GIT_CONFIG_VALUE_%d=%s", index, setting[1]))
	}
	command := exec.CommandContext(ctx, "git", "-C", client.source, "fetch", "--quiet", "--no-tags", "--force", "--prune", "--update-head-ok",
		fmt.Sprintf("%s/v1/git/%d", join.URL, job.ID),
		"+refs/heads/*:refs/heads/*", "+refs/remotes/*:refs/remotes/*", "+refs/bitci/jobs/"+job.Batch+":refs/bitci/source")
	command.Env = environment
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("fetch source: %s: %w", strings.TrimSpace(string(output)), err)
	}
	return nil
}

func readLogChunk(path string, offset int64) []byte {
	file, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()
	chunk := make([]byte, maxLogChunk)
	count, _ := file.ReadAt(chunk, offset)
	return chunk[:count]
}
