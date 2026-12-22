package bitci

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// clusterFixture is a coordinator with no local workers and one queued job
// for the tip of a temporary repository.
func clusterFixture(t *testing.T, run string, ttl time.Duration) (*Controller, *clusterServer, Job) {
	t.Helper()
	repository := t.TempDir()
	git(t, repository, "init", "--quiet")
	config := `{"version":1,"tasks":{"check":{"run":` + run + `}}}`
	if err := os.WriteFile(filepath.Join(repository, "bitci.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, repository, "add", "bitci.json")
	git(t, repository, "-c", "user.name=BitCI", "-c", "user.email=bitci@example.test", "commit", "--quiet", "-m", "test: fixture")
	sha := strings.TrimSpace(git(t, repository, "rev-parse", "HEAD"))
	controller, err := Open(filepath.Join(repository, "bitci.json"), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { controller.Close() })
	controller.leaseTTL = ttl
	jobs, err := controller.Submit([]string{"check"}, sha)
	if err != nil {
		t.Fatal(err)
	}
	server, err := controller.listenCluster("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return controller, server, jobs[0]
}

func startRunner(t *testing.T, controller *Controller, name string) (stop func()) {
	t.Helper()
	return startLabeledRunner(t, controller, name, nil)
}

func startLabeledRunner(t *testing.T, controller *Controller, name string, labels []string) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	options := RunnerOptions{JoinFile: filepath.Join(controller.stateDir, "cluster", "join.json"), StateDir: t.TempDir(), Name: name, Slots: 1, Interval: 20 * time.Millisecond, Labels: labels, maxLoad: 1e9}
	go func() { done <- RunRunner(ctx, options) }()
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(stop)
	return stop
}

func awaitJob(t *testing.T, controller *Controller, state string) Job {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		jobs, err := controller.Jobs()
		if err != nil && !isSQLiteBusy(err) {
			t.Fatal(err)
		}
		if err == nil && jobs[0].State == state {
			return jobs[0]
		}
		if time.Now().After(deadline) {
			log, _ := os.ReadFile(filepath.Join(controller.stateDir, "logs", "job-"+strconv.FormatInt(jobs[0].ID, 10)+".log"))
			t.Fatalf("job = %+v, want %s\n%s", jobs[0], state, log)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func jobLog(t *testing.T, controller *Controller, id int64) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(controller.stateDir, "logs", "job-"+strconv.FormatInt(id, 10)+".log"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestRunnerRunsExactCommitAndReturnsLog(t *testing.T) {
	controller, _, job := clusterFixture(t, `["echo","from-runner"]`, 5*time.Second)
	startRunner(t, controller, "second-host")
	finished := awaitJob(t, controller, "passed")
	if finished.Runner != "second-host" || finished.TestedSHA != job.Ref {
		t.Fatalf("job = %+v", finished)
	}
	log := jobLog(t, controller, job.ID)
	if !strings.Contains(log, "from-runner") || !strings.Contains(log, job.Ref) || !strings.Contains(log, "runner=second-host") {
		t.Fatalf("log = %s", log)
	}
}

func TestRunnerFailureIsNotRequeued(t *testing.T) {
	controller, _, _ := clusterFixture(t, `["false"]`, 5*time.Second)
	startRunner(t, controller, "second-host")
	finished := awaitJob(t, controller, "failed")
	if finished.ExitCode == nil || *finished.ExitCode != 1 {
		t.Fatalf("job = %+v", finished)
	}
}

func TestStoppedRunnerJobIsRequeuedAndStaleResultRejected(t *testing.T) {
	// SHA jobs refuse shell scripts, so a plain sleep keeps the job running.
	controller, _, job := clusterFixture(t, `["sleep","3"]`, 2*time.Second)
	stop := startRunner(t, controller, "first-host")
	awaitJob(t, controller, "running")
	var lease string
	if err := controller.db.QueryRow("SELECT lease_token FROM jobs WHERE id = ?", job.ID).Scan(&lease); err != nil {
		t.Fatal(err)
	}
	stop()
	awaitJob(t, controller, "queued")
	if err := controller.remoteDone(doneRequest{ID: job.ID, Lease: lease, TestedSHA: job.Ref}); err != errLeaseLost {
		t.Fatalf("stale result error = %v", err)
	}
	startRunner(t, controller, "next-host")
	if finished := awaitJob(t, controller, "passed"); finished.Runner != "next-host" {
		t.Fatalf("job = %+v", finished)
	}

}

func TestSilentRunnerLeaseExpiresThenFailsAfterThreeRuns(t *testing.T) {
	controller, _, job := clusterFixture(t, `["true"]`, 100*time.Millisecond)
	for run := 1; run <= maxLostRuns; run++ {
		claim, err := controller.claimRemote(context.Background(), claimRequest{Runner: "gone", Slots: 1})
		if err != nil || claim == nil || claim.ID != job.ID {
			t.Fatalf("run %d claim = %+v, %v", run, claim, err)
		}
		// A live lease blocks every other runner.
		if again, err := controller.claimRemote(context.Background(), claimRequest{Runner: "other", Slots: 1}); err != nil || again != nil {
			t.Fatalf("second claim = %+v, %v", again, err)
		}
		want := "queued"
		if run == maxLostRuns {
			want = "failed"
		}
		awaitJob(t, controller, want)
	}
}

func TestClusterRejectsMissingTokenPushAndPublicAddress(t *testing.T) {
	controller, server, job := clusterFixture(t, `["true"]`, time.Minute)
	runner := &runnerClient{options: RunnerOptions{JoinFile: filepath.Join(controller.stateDir, "cluster", "join.json")}}
	join, client, err := runner.connect()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := controller.claimRemote(context.Background(), claimRequest{Runner: "host", Slots: 1}); err != nil {
		t.Fatal(err)
	}
	source := join.URL + "/v1/git/" + strconv.FormatInt(job.ID, 10)
	for _, check := range []struct {
		path, token string
		want        int
	}{
		{source + "/info/refs?service=git-upload-pack", "", http.StatusUnauthorized},
		{source + "/info/refs?service=git-upload-pack", "wrong", http.StatusUnauthorized},
		{source + "/info/refs?service=git-upload-pack", server.token, http.StatusOK},
		{source + "/info/refs?service=git-receive-pack", server.token, http.StatusForbidden},
		{source + "/HEAD", server.token, http.StatusForbidden},
		{join.URL + "/v1/git/999/info/refs?service=git-upload-pack", server.token, http.StatusNotFound},
	} {
		request, _ := http.NewRequest(http.MethodGet, check.path, nil)
		if check.token != "" {
			request.Header.Set("Authorization", "Bearer "+check.token)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode != check.want {
			t.Errorf("%s = %d, want %d", strings.TrimPrefix(check.path, join.URL), response.StatusCode, check.want)
		}
	}
	// A restart must keep existing join files working.
	before, _ := os.ReadFile(filepath.Join(controller.stateDir, "cluster", "join.json"))
	again, err := controller.listenCluster("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	again.listener.Close()
	var first, second joinInfo
	after, _ := os.ReadFile(filepath.Join(controller.stateDir, "cluster", "join.json"))
	if json.Unmarshal(before, &first) != nil || json.Unmarshal(after, &second) != nil || first.CA != second.CA || first.Token != second.Token {
		t.Error("restart changed the certificate or token")
	}
	for _, address := range []string{"0.0.0.0:0", "8.8.8.8:443", ":8443", "example.com:443"} {
		if _, err := checkClusterAddress(address); err == nil {
			t.Errorf("address %q was accepted", address)
		}
	}
}

func TestRequiredLabelsChooseTheMachine(t *testing.T) {
	controller, _, job := clusterFixture(t, `["true"],"requires":["browser"]`, time.Minute)
	if claim, err := controller.claimRemote(context.Background(), claimRequest{Runner: "plain", Slots: 1, Labels: []string{"linux"}}); err != nil || claim != nil {
		t.Fatalf("claim without label = %+v, %v", claim, err)
	}
	if ran, err := controller.RunOnce(context.Background(), 1); err != nil || ran {
		t.Fatalf("local claim without label = %v, %v", ran, err)
	}
	stop := startLabeledRunner(t, controller, "with-browser", []string{"browser"})
	defer stop()
	if finished := awaitJob(t, controller, "passed"); finished.ID != job.ID || finished.Runner != "with-browser" {
		t.Fatalf("job = %+v", finished)
	}
}

func TestLabelAndLoadParsing(t *testing.T) {
	if _, err := ParseLabels("browser,gpu-1"); err != nil {
		t.Error(err)
	}
	for _, list := range []string{"Browser", "a,,b", "a b"} {
		if _, err := ParseLabels(list); err == nil {
			t.Errorf("labels %q were accepted", list)
		}
	}
	for value, want := range map[string]float64{"{ 2.50 1.00 0.50 }\n": 2.5, "0.25 0.10 0.05 1/100 42\n": 0.25, "": 0} {
		if got := parseLoad(value); got != want {
			t.Errorf("parseLoad(%q) = %v, want %v", value, got, want)
		}
	}
}

func TestRunnerServiceFilesQuoteArguments(t *testing.T) {
	service := runnerService{argv: []string{"/opt/bit ci/bitci", "runner", "--name", `a"%$<`}, path: "/usr/bin:/bin", log: "/tmp/runner.log"}
	if unit := service.systemdUnit(); !strings.Contains(unit, `ExecStart="/opt/bit ci/bitci" "runner" "--name" "a\"%%$$<"`) {
		t.Errorf("unit = %s", unit)
	}
	if plist := service.plist(); !strings.Contains(plist, `<string>a&#34;%$&lt;</string>`) {
		t.Errorf("plist = %s", plist)
	}
	if _, err := newRunnerService(RunnerOptions{}); err == nil {
		t.Error("empty options were accepted")
	}
}

func TestShardsSplitAcrossRunnersAndGateDependents(t *testing.T) {
	controller, _, _ := clusterFixture(t, `["sh","-c","true"]`, time.Minute)
	config := controller.configSnapshot()
	config.Tasks = map[string]Task{
		"split": {Run: []string{"env"}, Shards: 2, Env: map[string]string{"MODCACHE": "${BITCI_CACHE_DIR}/mod"}},
		"after": {Run: []string{"true"}, Needs: []string{"split"}},
	}
	root, relative, err := controller.checkoutLocation()
	if err != nil {
		t.Fatal(err)
	}
	ref := git(t, root, "rev-parse", "HEAD")
	jobs, err := controller.submit(context.Background(), config, []string{"after"}, ref, ref, root, relative, nil)
	if err != nil || len(jobs) != 3 || jobs[0].Shard != 1 || jobs[1].Shard != 2 {
		t.Fatalf("jobs = %+v, %v", jobs, err)
	}
	stop := startRunner(t, controller, "one")
	defer stop()
	for _, job := range jobs {
		waitState(t, controller, job.ID, "passed")
	}
	if log := jobLog(t, controller, jobs[1].ID); !strings.Contains(log, "BITCI_SHARD=2\n") || !strings.Contains(log, "BITCI_SHARDS=2\n") || !strings.Contains(log, "/cache/mod\n") {
		t.Errorf("log = %s", log)
	}
	page, err := controller.dashboardData(time.Now())
	if err != nil || len(page.Machines) != 2 || page.Machines[1].Name != "one" || page.Machines[1].Status != "online" {
		t.Fatalf("machines = %+v, %v", page.Machines, err)
	}
	response := httptest.NewRecorder()
	controller.DashboardHandler().ServeHTTP(response, httptest.NewRequest("GET", "/", nil))
	if body := response.Body.String(); !strings.Contains(body, "<td>one</td>") || !strings.Contains(body, "split · shard 2") {
		t.Errorf("dashboard = %s", body)
	}
}

func TestCancelStopsRunningJobs(t *testing.T) {
	for _, remote := range []bool{false, true} {
		controller, _, job := clusterFixture(t, `["sleep","30"]`, time.Minute)
		if remote {
			defer startRunner(t, controller, "one")()
		} else {
			go func() { _, _ = controller.RunOnce(context.Background(), 1) }()
		}
		waitState(t, controller, job.ID, "running")
		if cancelled, err := controller.Cancel(job.ID); err != nil || !cancelled {
			t.Fatalf("remote=%v cancel = %v, %v", remote, cancelled, err)
		}
		waitState(t, controller, job.ID, "cancelled")
	}
}

func waitState(t *testing.T, controller *Controller, id int64, state string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		jobs, err := controller.Jobs()
		if err != nil && !isSQLiteBusy(err) {
			t.Fatal(err)
		}
		for _, job := range jobs {
			if job.ID == id && job.State == state {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %d did not reach %s: %+v", id, state, jobs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
