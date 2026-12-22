package bitci

// Coordinator side of distributed execution. Runners connect out to this HTTPS
// listener, pull one job at a time, fetch its exact commit, and report back.
// A running remote job is held by a lease that the runner renews.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/cgi"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	defaultLeaseTTL = time.Minute
	maxLostRuns     = 3
	maxLogChunk     = 512 * 1024
)

type joinInfo struct {
	URL   string `json:"url"`
	Token string `json:"token"`
	CA    string `json:"ca"`
}

type claimRequest struct {
	Runner    string   `json:"runner"`
	Slots     int      `json:"slots"`
	FreeBytes uint64   `json:"free_bytes"`
	Labels    []string `json:"labels"`
	// Busy means the machine is too loaded to take a job right now.
	Busy bool `json:"busy,omitempty"`
}

type claimResponse struct {
	Shard          int           `json:"shard,omitempty"`
	ID             int64         `json:"id"`
	Batch          string        `json:"batch"`
	Task           string        `json:"task"`
	Ref            string        `json:"ref"`
	SubmittedRef   string        `json:"submitted_ref"`
	ConfigRelative string        `json:"config_relative"`
	Config         Config        `json:"config"`
	Lease          string        `json:"lease"`
	TTL            time.Duration `json:"ttl"`
}

type beatRequest struct {
	ID     int64  `json:"id"`
	Lease  string `json:"lease"`
	Offset int64  `json:"offset"`
	Log    []byte `json:"log"`
}

type beatResponse struct {
	Offset int64 `json:"offset"`
	Cancel bool  `json:"cancel,omitempty"`
}

type doneRequest struct {
	ID        int64  `json:"id"`
	Lease     string `json:"lease"`
	Code      int    `json:"code"`
	TestedSHA string `json:"tested_sha"`
	// Lost means the runner could not run the task at all. The job is requeued.
	Lost bool `json:"lost"`
}

var errLeaseLost = errors.New("job lease is gone")

type clusterServer struct {
	controller *Controller
	listener   net.Listener
	token      string
}

func (controller *Controller) ttl() time.Duration {
	if controller.leaseTTL > 0 {
		return controller.leaseTTL
	}
	return defaultLeaseTTL
}

// listenCluster binds only loopback, private, or shared-range (tailnet)
// addresses, and writes the join file runners need.
func (controller *Controller) listenCluster(address string) (*clusterServer, error) {
	ip, err := checkClusterAddress(address)
	if err != nil {
		return nil, err
	}
	directory := filepath.Join(controller.stateDir, "cluster")
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, err
	}
	token, err := loadOrCreateToken(filepath.Join(directory, "token"))
	if err != nil {
		return nil, err
	}
	certificate, certificatePEM, err := loadOrCreateCertificate(filepath.Join(directory, "certificate.pem"), ip)
	if err != nil {
		return nil, err
	}
	listener, err := tls.Listen("tcp", address, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13})
	if err != nil {
		return nil, err
	}
	join, err := json.Marshal(joinInfo{URL: "https://" + listener.Addr().String(), Token: token, CA: certificatePEM})
	if err == nil {
		err = os.WriteFile(filepath.Join(directory, "join.json"), join, 0o600)
	}
	// Runners could not renew while the coordinator was down.
	if err == nil {
		_, err = controller.db.Exec("UPDATE jobs SET lease_expires = ? WHERE state = 'running' AND runner != ''", time.Now().Add(controller.ttl()).UnixMilli())
	}
	if err != nil {
		listener.Close()
		return nil, err
	}
	return &clusterServer{controller: controller, listener: listener, token: token}, nil
}

func checkClusterAddress(address string) (netip.Addr, error) {
	parsed, err := netip.ParseAddrPort(address)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("listen address must be IP:port: %w", err)
	}
	ip := parsed.Addr().Unmap()
	if !ip.IsLoopback() && !ip.IsPrivate() && !netip.MustParsePrefix("100.64.0.0/10").Contains(ip) {
		return netip.Addr{}, fmt.Errorf("listen address must be loopback, private, or tailnet")
	}
	return ip, nil
}

func loadOrCreateToken(path string) (string, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		token, err := randomHex(32)
		if err != nil {
			return "", err
		}
		return token, os.WriteFile(path, []byte(token), 0o600)
	}
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if len(token) < 32 {
		return "", fmt.Errorf("cluster token file is too short")
	}
	return token, nil
}

func randomHex(size int) (string, error) {
	value := make([]byte, size)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

// loadOrCreateCertificate keeps one self-signed certificate (with its key) so a
// restart does not invalidate join files. A new listen IP makes a new one.
func loadOrCreateCertificate(path string, ip netip.Addr) (tls.Certificate, string, error) {
	if data, err := os.ReadFile(path); err == nil {
		certificate, err := tls.X509KeyPair(data, data)
		if err == nil && certificate.Leaf.VerifyHostname(ip.String()) == nil && time.Now().Before(certificate.Leaf.NotAfter) {
			block, _ := pem.Decode(data)
			return certificate, string(pem.EncodeToMemory(block)), nil
		}
	} else if !os.IsNotExist(err) {
		return tls.Certificate{}, "", err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: "bitci"},
		NotBefore:             time.Now().Add(-24 * time.Hour),
		NotAfter:              time.Now().AddDate(2, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{ip.AsSlice()},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	encoded := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	stored := append(append([]byte(nil), encoded...), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})...)
	if err := os.WriteFile(path, stored, 0o600); err != nil {
		return tls.Certificate{}, "", err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, string(encoded), nil
}

func (server *clusterServer) serve(ctx context.Context) error {
	httpServer := &http.Server{Handler: server.handler(), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(server.controller.ttl() / 6)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				_ = httpServer.Close()
				return
			case <-ticker.C:
				// A failed sweep (for example a busy database) is retried next tick.
				if err := server.controller.expireLeases(); err != nil && !isSQLiteBusy(err) {
					fmt.Fprintln(os.Stderr, "BitCI lease sweep:", err)
				}
			}
		}
	}()
	if err := httpServer.Serve(server.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (server *clusterServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/claim", func(response http.ResponseWriter, request *http.Request) {
		var input claimRequest
		if !readJSON(response, request, &input) {
			return
		}
		job, err := server.controller.claimRemote(request.Context(), input)
		if err != nil {
			fmt.Fprintln(os.Stderr, "BitCI claim:", err)
			http.Error(response, "claim failed", http.StatusInternalServerError)
			return
		}
		if job == nil {
			response.WriteHeader(http.StatusNoContent)
			return
		}
		_ = json.NewEncoder(response).Encode(job)
	})
	mux.HandleFunc("POST /v1/beat", func(response http.ResponseWriter, request *http.Request) {
		var input beatRequest
		if !readJSON(response, request, &input) {
			return
		}
		reply, err := server.controller.beat(input)
		if writeClusterError(response, err) {
			return
		}
		_ = json.NewEncoder(response).Encode(reply)
	})
	mux.HandleFunc("POST /v1/done", func(response http.ResponseWriter, request *http.Request) {
		var input doneRequest
		if !readJSON(response, request, &input) {
			return
		}
		if writeClusterError(response, server.controller.remoteDone(input)) {
			return
		}
		response.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/v1/git/{id}/", server.serveGit)
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		given := []byte(request.Header.Get("Authorization"))
		if subtle.ConstantTimeCompare(given, []byte("Bearer "+server.token)) != 1 {
			http.Error(response, "unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(response, request)
	})
}

func readJSON(response http.ResponseWriter, request *http.Request, value any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(response, request.Body, 2*maxLogChunk)).Decode(value); err != nil {
		http.Error(response, "bad request", http.StatusBadRequest)
		return false
	}
	return true
}

func writeClusterError(response http.ResponseWriter, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, errLeaseLost):
		http.Error(response, err.Error(), http.StatusConflict)
	default:
		fmt.Fprintln(os.Stderr, "BitCI runner request:", err)
		http.Error(response, "request failed", http.StatusInternalServerError)
	}
	return true
}

// serveGit exposes read-only Git fetch for the checkout of one running job.
func (server *clusterServer) serveGit(response http.ResponseWriter, request *http.Request) {
	id := request.PathValue("id")
	prefix := "/v1/git/" + id
	switch strings.TrimPrefix(request.URL.Path, prefix) {
	case "/info/refs":
		if request.URL.Query().Get("service") != "git-upload-pack" {
			http.Error(response, "fetch only", http.StatusForbidden)
			return
		}
	case "/git-upload-pack":
	default:
		http.Error(response, "fetch only", http.StatusForbidden)
		return
	}
	var checkoutRoot string
	if err := server.controller.db.QueryRow("SELECT COALESCE(checkout_root, '') FROM jobs WHERE id = ? AND state = 'running' AND runner != ''", id).Scan(&checkoutRoot); err != nil || checkoutRoot == "" {
		http.NotFound(response, request)
		return
	}
	directory, err := gitAt(request.Context(), checkoutRoot, "rev-parse", "--path-format=absolute", "--git-common-dir")
	if err != nil {
		http.Error(response, "source unavailable", http.StatusInternalServerError)
		return
	}
	gitPath, err := exec.LookPath("git")
	if err != nil {
		http.Error(response, "source unavailable", http.StatusInternalServerError)
		return
	}
	(&cgi.Handler{
		Path: gitPath,
		Args: []string{"http-backend"},
		Root: prefix,
		Env:  []string{"GIT_PROJECT_ROOT=" + strings.TrimSpace(directory), "GIT_HTTP_EXPORT_ALL=1"},
	}).ServeHTTP(response, request)
}

// claimRemote claims one job for a runner and opens its coordinator log.
func (controller *Controller) claimRemote(ctx context.Context, request claimRequest) (*claimResponse, error) {
	if !validRunnerName(request.Runner) {
		return nil, fmt.Errorf("runner name must be 1-64 letters, digits, dot, dash, or underscore")
	}
	controller.clusterMu.Lock()
	defer controller.clusterMu.Unlock()
	if err := controller.seeRunner(request); err != nil || request.Busy {
		return nil, err
	}
	job, claimed, err := controller.claimFor(ctx, runnerHost{Name: request.Runner, Slots: request.Slots, FreeBytes: request.FreeBytes, Labels: request.Labels})
	if err != nil || !claimed {
		return nil, err
	}
	config, task, err := controller.jobConfig(job)
	if err != nil {
		return nil, controller.finish(job, 127, false)
	}
	lease, err := randomHex(16)
	if err != nil {
		return nil, err
	}
	if _, err := controller.db.Exec("UPDATE jobs SET lease_token = ?, lease_expires = ?, log_received = 0 WHERE id = ?", lease, time.Now().Add(controller.ttl()).UnixMilli(), job.ID); err != nil {
		return nil, err
	}
	logFile, err := controller.startLog(&job)
	if err != nil {
		return nil, err
	}
	_, err = fmt.Fprintf(logFile, "BitCI job id=%d task=%s submitted_ref=%s ref=%s runner=%s timeout_seconds=%d resources=%s\n", job.ID, job.Task, job.SubmittedRef, job.Ref, request.Runner, task.Timeout, strings.Join(task.Resources, ","))
	if err := errors.Join(err, logFile.Close()); err != nil {
		return nil, err
	}
	return &claimResponse{
		ID: job.ID, Shard: job.Shard, Batch: job.Batch, Task: job.Task, Ref: job.Ref, SubmittedRef: job.SubmittedRef,
		ConfigRelative: job.configRelative, Config: config, Lease: lease, TTL: controller.ttl(),
	}, nil
}

func validRunnerName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	return strings.Trim(name, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") == ""
}

// beat renews a lease and appends the runner's next log bytes.
func (controller *Controller) beat(request beatRequest) (beatResponse, error) {
	controller.clusterMu.Lock()
	defer controller.clusterMu.Unlock()
	var path string
	var received int64
	err := controller.db.QueryRow("SELECT COALESCE(log_path, ''), log_received FROM jobs WHERE id = ? AND state = 'running' AND lease_token = ? AND lease_token != ''", request.ID, request.Lease).Scan(&path, &received)
	if errors.Is(err, sql.ErrNoRows) {
		return beatResponse{}, errLeaseLost
	}
	if err != nil {
		return beatResponse{}, err
	}
	if request.Offset == received && len(request.Log) > 0 {
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return beatResponse{}, err
		}
		_, writeErr := file.Write(request.Log)
		if err := errors.Join(writeErr, file.Close()); err != nil {
			return beatResponse{}, err
		}
		received += int64(len(request.Log))
	}
	_, err = controller.db.Exec("UPDATE jobs SET log_received = ?, lease_expires = ? WHERE id = ?", received, time.Now().Add(controller.ttl()).UnixMilli(), request.ID)
	if err == nil {
		_, err = controller.db.Exec("UPDATE runners SET seen = ? WHERE name = (SELECT runner FROM jobs WHERE id = ?)", time.Now().UnixMilli(), request.ID)
	}
	return beatResponse{Offset: received, Cancel: controller.cancelRequested(request.ID)}, err
}

// remoteDone records a result only from the current lease holder, so a runner
// that lost its lease can never overwrite a newer run.
func (controller *Controller) remoteDone(request doneRequest) error {
	controller.clusterMu.Lock()
	defer controller.clusterMu.Unlock()
	job := Job{ID: request.ID}
	var lostRuns int
	err := controller.db.QueryRow("SELECT batch, ref, COALESCE(checkout_root, ''), COALESCE(log_path, ''), lost_runs FROM jobs WHERE id = ? AND state = 'running' AND lease_token = ? AND lease_token != ''", request.ID, request.Lease).Scan(&job.Batch, &job.Ref, &job.checkoutRoot, &job.LogPath, &lostRuns)
	if errors.Is(err, sql.ErrNoRows) {
		return errLeaseLost
	}
	if err != nil {
		return err
	}
	if request.Lost && !controller.cancelRequested(job.ID) {
		return controller.loseRun(job, lostRuns)
	}
	code := request.Code
	if code == 0 && request.Lost {
		code = cancelledCode
	}
	if code == 0 && !strings.EqualFold(request.TestedSHA, job.Ref) {
		code = 126
	}
	if _, err := controller.db.Exec("UPDATE jobs SET tested_sha = ?, lease_token = '' WHERE id = ?", request.TestedSHA, job.ID); err != nil {
		return err
	}
	return controller.finish(job, code, false)
}

// expireLeases requeues jobs whose runner stopped renewing. The runner stops
// its task after half the lease time, so the requeued job does not overlap it.
func (controller *Controller) expireLeases() error {
	controller.clusterMu.Lock()
	defer controller.clusterMu.Unlock()
	rows, err := controller.db.Query("SELECT id, batch, ref, COALESCE(checkout_root, ''), COALESCE(log_path, ''), lost_runs FROM jobs WHERE state = 'running' AND runner != '' AND lease_expires < ?", time.Now().UnixMilli())
	if err != nil {
		return err
	}
	defer rows.Close()
	var expired []Job
	var lost []int
	for rows.Next() {
		var job Job
		var runs int
		if err := rows.Scan(&job.ID, &job.Batch, &job.Ref, &job.checkoutRoot, &job.LogPath, &runs); err != nil {
			return err
		}
		expired, lost = append(expired, job), append(lost, runs)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for index, job := range expired {
		if err := controller.loseRun(job, lost[index]); err != nil {
			return err
		}
	}
	return nil
}

// loseRun handles a run that produced no result for reasons outside the task.
func (controller *Controller) loseRun(job Job, lostRuns int) error {
	if job.LogPath != "" {
		if file, err := os.OpenFile(job.LogPath, os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
			fmt.Fprintf(file, "BitCI lost the runner for this run (%s of %s)\n", strconv.Itoa(lostRuns+1), strconv.Itoa(maxLostRuns))
			_ = file.Close()
		}
	}
	if controller.cancelRequested(job.ID) {
		if _, err := controller.db.Exec("UPDATE jobs SET lease_token = '' WHERE id = ?", job.ID); err != nil {
			return err
		}
		return controller.finish(job, cancelledCode, false)
	}
	if lostRuns+1 >= maxLostRuns {
		if _, err := controller.db.Exec("UPDATE jobs SET lease_token = '', lost_runs = ? WHERE id = ?", lostRuns+1, job.ID); err != nil {
			return err
		}
		return controller.finish(job, 125, false)
	}
	transaction, err := controller.db.Begin()
	if err != nil {
		return err
	}
	defer transaction.Rollback()
	if _, err := transaction.Exec("DELETE FROM leases WHERE job_id = ?", job.ID); err != nil {
		return err
	}
	if _, err := transaction.Exec("UPDATE jobs SET state = 'queued', runner = '', lease_token = '', lease_expires = 0, started_at = NULL, lost_runs = ? WHERE id = ? AND state = 'running'", lostRuns+1, job.ID); err != nil {
		return err
	}
	return transaction.Commit()
}
