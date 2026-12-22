# Changelog

## Unreleased

- Coordinator and remote runners over TLS with a shared token.
- Exact-commit source delivery to runners without GitHub.
- Task `requires` labels, per-machine slots and resource limits, load guard.
- `runner-start` user service for macOS (launchd) and Linux (systemd).
- Task `shards`, a per-machine `BITCI_CACHE_DIR`, and cancel for running jobs.
- Dashboard shows machines, the job each one runs, and which machine ran a job.
- `serve --watch` runs branches without GitHub Actions, cancels superseded work, and can post commit statuses.
- Job leases: lost runners are detected, jobs requeued, stale results refused.
- Stopping `serve` requeues running commit jobs instead of failing them.

## 0.0.1-alpha.1

- Initial public alpha.
- Local queue, configured argv tasks, resource leases, capped logs, and local MCP.
- macOS managed service and trusted same-repository pull-request staging.

## Version policy

BitCI uses Semantic Versioning. Alpha tags use `v0.0.1-alpha.N`. Alpha
interfaces and storage formats can change without migration support.
