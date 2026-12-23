# BitCI

Small, local CI for a trusted development machine.

BitCI runs only named tasks from `bitci.json`, on one machine or several of your
own. It queues work, limits workers,
leases shared resources, keeps capped logs, and records the tested Git SHA. It
never accepts a shell command from a CLI, UI, or agent.

**Alpha:** `v0.0.1-alpha.1`. Use a dedicated, trusted checkout. BitCI is not a
hosted service, sandbox, or multi-user security boundary.

## Install

Download a binary from [Releases](https://github.com/ton03/bitci/releases), or:

```sh
go install github.com/ton03/bitci/cmd/bitci@v0.0.1-alpha.1
bitci version
```

## Dogfood

This repository uses [bitci.json](bitci.json) to run `test`, `build`, `race`,
and `vet` tasks from the same local controller BitCI ships.

## Set up a project

Add `bitci.json` at the repository root:

```json
{
  "version": 1,
  "resources": { "browser": 1 },
  "tasks": {
    "unit": { "run": ["go", "test", "./..."], "paths": ["**"], "max_retries": 1 },
    "browser": {
      "run": ["npm", "run", "test:browser"],
      "needs": ["unit"],
      "resources": ["browser"]
    }
  }
}
```

Validate it:

```sh
bitci validate
```

Start the local controller and dashboard:

```sh
bitci serve --max-workers 2 --http 127.0.0.1:8787
```

Then submit configured task IDs:

```sh
bitci plan --paths internal/app.go
bitci submit unit
bitci status
bitci logs --tail 80 1
```

`serve` owns the queue. It starts only submitted tasks. Use the macOS service
below when this project needs an always-on controller.

### Concurrent jobs

Set `--max-workers` to the number of jobs the host can safely run:

```sh
bitci serve --max-workers 2
```

Recorded-SHA jobs use separate disposable worktrees, so independent unit and
typecheck tasks can overlap. Declare only real shared services as resources:

```json
{
  "resources": { "browser": 1, "supabase": 1 },
  "tasks": {
    "unit": { "run": ["go", "test", "./..."] },
    "browser": {
      "run": ["npm", "run", "test:browser"],
      "resources": ["browser", "supabase"]
    }
  }
}
```

Workers still use one SQLite connection for queue mutations. Jobs run in
parallel; claims, leases, and cleanup stay serialized and transaction-safe.

Open `http://127.0.0.1:8787` for the local, read-only dashboard. It refreshes
every three seconds and shows job state, tested SHA, timing, resource leases,
disk space, capped logs, and the average duration of passing jobs in seven days.
The dashboard only accepts the loopback address. It has no task controls.

It also lists every machine that has asked for work (online, busy or offline, with
its labels, slots, free disk and running jobs) and the machine that ran each job.

## How it works

```text
bitci.json --plan/submit--> SQLite queue --claim--> serve
                                               |       |
                                               |       +--> resource leases
                                               |       +--> recorded-SHA checkout
                                               |       +--> configured argv
                                               |       +--> capped local log
                                               v
                                           status / logs

agent MCP --> owner-only Unix socket --> serve
human CLI --> local queue and logs
```

- `plan` selects task IDs from changed paths.
- `submit` records those task IDs, their config, and the source SHA.
- `submitted_ref` keeps the exact SHA text supplied by the caller. `ref` stores
  its verified full commit SHA, and `tested_sha` records the SHA checked out
  inside the job worktree.
- `serve` claims FIFO jobs when worker, disk, and resource limits allow them.
- SHA-backed jobs run in a detached checkout with independent Git metadata.
  The checkout reads source objects through Git alternates.
  Its Git commands cannot change source refs or config.
  Each result records `tested_sha`.
- BitCI keeps each recorded SHA reachable with a private Git ref until its batch finishes.
- `status`, `logs`, `cancel`, and `retry` inspect or control the queue.

`max_retries` caps manual reruns for that task. BitCI never reruns a failed task
by itself. Status records each attempt, prior exit code, queue wait,
duration, and terminal result.

`cancel` stops queued and running work. Retry only after reading logs. Never print
secrets from tasks.

If a running task process disappears, `serve` marks the job failed after a
short grace period and releases its resources. Use `bitci recover <job-id>` for
the same bounded check on one running job. Recovery never kills a process.

Use literal `redact` values to hide known secrets from BitCI log reads. It does
not change the retained files. Use `log_retention` to keep the newest N
finished job logs; omit it or use `0` to keep all finished logs.

### Task environment

Use `env` for fixed, task-specific values. BitCI inherits the controller
environment, then applies these values. Agents cannot supply environment values.
BitCI sets `PWD` and `OLDPWD` to the job directory. Do not put secrets in
`bitci.json` or task output.

Every running job also receives read-only run metadata: `BITCI_JOB_ID`,
`BITCI_WORKTREE`, `BITCI_LOG_PATH`, `BITCI_STATE_DIR`,
`BITCI_SUBMITTED_SHA`, and `BITCI_TESTED_SHA`. Use these values to place
ports, temporary services, profiles, and reports under one job namespace.
BitCI sets them after task configuration, so a task cannot spoof its own
identity.

Use direct argv commands. SHA-backed jobs reject shell and language evaluator
flags such as `sh -c` and `node -e` because they bypass path checks.

```json
"unit": {
  "run": ["go", "test", "./..."],
  "env": {"CI": "true"}
}
```

## Spread jobs across machines

One machine is the coordinator. It holds the only queue. Other machines run
`bitci runner`: they connect out, take one job at a time, fetch its exact commit
from the coordinator, run it, and send the log and result back. No GitHub needed.

```sh
# coordinator: listen on one private or tailnet IP, never a public one
bitci serve --listen <private-ip>:8788 --max-workers 2

# copy <state-dir>/cluster/join.json to the other machine, then
bitci runner --join join.json --state-dir ~/bitci-runner --name laptop --max-workers 2
```

- Traffic is TLS 1.3 with a self-signed certificate that runners pin from
  `join.json`. Every request needs the token in that file. Keep it private.
- `join.json` stays valid across restarts. A new listen IP makes a new
  certificate, so copy the file again then.
- Only recorded-SHA jobs leave the coordinator. Submit from a clean tracked tree.
- A runner holds a 60 second lease per job. It stops its own task after 30
  seconds without a renewal. After 60 the coordinator queues the job again.
  Three lost runs fail the job with exit 125. Stale results are refused. A
  machine that sleeps mid-job may run for a moment after waking before it stops.
- A task may list `"requires": ["linux", "docker"]`. A machine takes it only if
  it has every label. OS (`darwin`, `linux`), architecture (`arm64`, `amd64`),
  and `docker` are detected. Add others with `--labels browser` on `serve` or
  `runner`. A job no machine can take stays queued.
- A runner takes no new job while its load is above 1.5 per CPU, or its free
  disk is under `min_free_bytes`.
- `"shards": 4` turns one task into four jobs that any machine can take. Each
  gets `BITCI_SHARD` (1 to 4) and `BITCI_SHARDS`. A task that needs it waits for
  all four.
- Every job gets `BITCI_CACHE_DIR`, one directory per machine. Point tools at it
  from a task's `env`, for example `"GOMODCACHE": "${BITCI_CACHE_DIR}/go"`;
  `prepare` sees those variables too. BitCI never prunes it.
- `bitci cancel JOB` also stops a running job, on any machine.
- Stopping `serve` or a runner puts running commit jobs back in the queue.
- Only a lost machine or a run that could not start is retried, at most three
  times. A job that fails on its own stays failed.
- `--max-workers` and resource limits count per machine. `--max-workers 0` makes
  the coordinator run nothing itself.
- Trust: a runner executes whatever the coordinator sends. Anyone with the token
  can read the source of running jobs and report results. Use your own machines.

### Run a branch without GitHub Actions

```sh
bitci serve --watch main
```

When a watched local branch moves, BitCI submits the tasks whose `paths` match
the changed files and cancels unfinished work on the commit it replaced. Push to
the coordinator's repository from another machine, over SSH, to a branch that is
not checked out there. Watch only branches you trust: their commits run.
Task definitions come from the `bitci.json` in the coordinator's checkout, not from
the pushed commit.

With `--status` and `BITCI_GITHUB_TOKEN` (commit status write access), BitCI
also posts a `bitci` commit status to the `origin` repository.

### Keep a runner running

```sh
bitci runner-start --join join.json --state-dir ~/bitci-runner --name desktop --max-workers 2
bitci runner-status
bitci runner-stop
```

This installs one user service: `launchd` on macOS, a `systemd` user unit on
Linux. It records your current `PATH`. On WSL, enable systemd in
`/etc/wsl.conf`, and run `loginctl enable-linger` so the runner survives logout.
WSL itself stops when Windows shuts it down; the coordinator then requeues its
jobs.

WSL also does not start by itself after Windows restarts. To start it before
anyone signs in, run this once in an Administrator PowerShell:

```powershell
Register-ScheduledTask -TaskName wsl-boot `
  -Action (New-ScheduledTaskAction -Execute wsl.exe -Argument '--exec sleep infinity') `
  -Trigger (New-ScheduledTaskTrigger -AtStartup) `
  -Settings (New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero)) `
  -Principal (New-ScheduledTaskPrincipal -UserId (whoami) -LogonType S4U)
```

Also stop the machine from sleeping. A VPN on a runner or coordinator can block
tailnet traffic; a LAN address works if the VPN allows local network access.

On macOS, if a runner logs `no route to host` while the network is fine, check
System Settings > Privacy & Security > Local Network. A runner started over SSH
can lose that access when the session ends.

## Keep it running on macOS

Install BitCI once in a permanent location. Use `go install` above, or keep a
Release binary at a permanent path.

From the project root, these commands install and start the local service:

```sh
mkdir -p "$HOME/.local/bin"
go build -o "$HOME/.local/bin/bitci" ./cmd/bitci
"$HOME/.local/bin/bitci" start --max-workers 2 --http 127.0.0.1:8787
"$HOME/.local/bin/bitci" service status
```

`start` creates one `launchd` job per absolute config path. Run it again and it
reports the existing job without starting another controller. `launchd` starts
BitCI at sign-in and restarts it after exit. Run `bitci stop` to remove it.
BitCI refuses service changes while jobs run.

## Agents: skill + MCP

Read [contributor rules](AGENTS.md) first. The included
[BitCI skill](.agents/skills/bitci-ci/SKILL.md) tells agents to use MCP first,
never use the UI, plan before submit, inspect logs before retry, and never send
arbitrary commands.

Start `serve`, then add this local MCP server to the agent client:

```json
{
  "mcpServers": {
    "bitci": {
      "command": "/Users/me/.local/bin/bitci",
      "args": ["mcp", "--allow-runs"]
    }
  }
}
```

Without `--allow-runs`, MCP only reads `status`, `plan`, logs, and disk health.
With it, agents may submit, cancel, retry, or recover configured tasks. The agent flow is:

```text
skill -> plan -> submit configured IDs -> status -> read_logs(cursor) -> retry only if needed
```

`read_logs` returns capped complete lines and a cursor. A finished job may return
one final line without a newline. Oversized lines are skipped through bounded
reads. Pass the cursor to the next call while a job runs. Use `tail_logs` for
the final context. Recorded-SHA logs include submitted and tested SHA, worker
cap, declared resources, timeout, and free disk at task start.

CLI fallback: `bitci logs --cursor 0 <job-id>` returns the same lines, cursor,
and state.

The UI is for humans only. Agents use MCP; CLI is their fallback.

## External CI and pull requests

Use absolute paths outside the checkout:

```sh
bitci submit --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project unit
bitci status --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project
```

`stage-pr` is for a dedicated CI checkout only. It requires
`BITCI_GITHUB_TOKEN`, rejects fork heads and dirty checkouts, cleans ignored
`.next` output, and verifies the fetched SHA before work starts. It records the
trusted SHA and rejects submits after the staged checkout changes.

```sh
bitci stage-pr --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project 42
bitci submit --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project --ref <stage.SHA> unit
```

For direct-main CI, `stage-main` fetches only `origin/main`, rejects dirty
checkouts and queued or running jobs, cleans only the configured generated
`.next` directory, verifies the fetched and checked-out SHA, then records that
trusted SHA for submission. It does not need a GitHub token.

```sh
bitci stage-main --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project
bitci submit --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project --ref <stage.SHA> unit
```

For direct-main workflows that gate a pushed candidate before merging, `stage-branch`
pins a branch from the configured same-repository `origin`. It rejects dirty
checkouts and queued or running jobs, verifies the fetched SHA against the exact
remote branch SHA, and records that trusted SHA for submission. It does not need
a GitHub token or a pull request.

```sh
bitci stage-branch --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project codex/example
bitci submit --config /srv/project-ci/bitci.json --state-dir /var/lib/bitci/project --ref <stage.SHA> unit
```

## Examples and releases

Copy an example for a [Go backend](examples/go-backend.bitci.json),
[Node backend](examples/node-backend.bitci.json), or
[Nx monorepo](examples/nx-monorepo.bitci.json). BitCI runs configured argv; it
does not require a framework preset. SHA-isolated jobs start with tracked files
only. Use `prepare` for a safe, configured bootstrap that BitCI runs in each
job checkout before its task; the Node and Nx examples use `npm ci`.

Alpha tags use `v0.0.1-alpha.N`. Each tag builds macOS and Linux archives with
checksums. See [SECURITY.md](SECURITY.md) before exposing a controller.

## Development

```sh
gofmt -w cmd internal
go test ./...
go test -race ./...
go vet ./...
```

[MIT](LICENSE)
