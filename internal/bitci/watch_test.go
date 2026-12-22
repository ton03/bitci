package bitci

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestWatchRunsNewCommitsCancelsSupersededAndReports(t *testing.T) {
	repository := t.TempDir()
	git(t, repository, "init", "--quiet", "--initial-branch=main")
	commit := func(name, content string) string {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repository, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		git(t, repository, "add", name)
		git(t, repository, "-c", "user.name=BitCI", "-c", "user.email=bitci@example.test", "commit", "--quiet", "-m", "test: "+name)
		return strings.TrimSpace(git(t, repository, "rev-parse", "HEAD"))
	}
	first := commit("bitci.json", `{"version":1,"tasks":{"go":{"run":["true"],"paths":["*.go"]},"docs":{"run":["true"],"paths":["*.md"]}}}`)
	var posted []string
	github := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(request.Body).Decode(&body)
		posted = append(posted, request.URL.Path+" "+body["state"])
		response.WriteHeader(http.StatusCreated)
	}))
	defer github.Close()
	t.Setenv("BITCI_GITHUB_TOKEN", "test-token")
	controller, err := Open(filepath.Join(repository, "bitci.json"), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer controller.Close()
	controller.githubAPI, controller.githubRepo, controller.ReportStatus = github.URL, "owner/repo", true
	watch := func() {
		t.Helper()
		if err := controller.watchBranch(context.Background(), "main"); err != nil {
			t.Fatal(err)
		}
	}
	states := func() (result []string) {
		t.Helper()
		jobs, err := controller.Jobs()
		if err != nil {
			t.Fatal(err)
		}
		for _, job := range jobs {
			result = append(result, job.Task+" "+job.State)
		}
		return result
	}

	watch()
	watch()
	if got := states(); !slices.Equal(got, []string{"docs queued", "go queued"}) {
		t.Fatalf("first commit jobs = %v", got)
	}
	second := commit("main.go", "package main\n")
	watch()
	if got := states(); !slices.Equal(got, []string{"docs cancelled", "go cancelled", "go queued"}) {
		t.Fatalf("second commit jobs = %v", got)
	}
	if ran, err := controller.RunOnce(context.Background(), 1); err != nil || !ran {
		t.Fatalf("run = %v, %v", ran, err)
	}
	watch()
	watch()
	want := []string{
		"/repos/owner/repo/statuses/" + first + " pending",
		"/repos/owner/repo/statuses/" + second + " pending",
		"/repos/owner/repo/statuses/" + second + " success",
	}
	if !slices.Equal(posted, want) {
		t.Errorf("statuses = %v, want %v", posted, want)
	}
}
