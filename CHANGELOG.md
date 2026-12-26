---
doc_id: fusion-supervisor/changelog
product: fusion-supervisor
class: core
entry: service
doc_type: changelog
title: { zh: "fusion-supervisor 变更日志", en: "fusion-supervisor changelog" }
audience: engineer
status: draft
version: 0.1.46
updated: 2026-11-07
owner: "@dahai"
source_of_truth:
  - Cargo.toml
---

# Changelog

Format follows Keep a Changelog; entries cite the issue or commit that
carried the change. Version in `Cargo.toml` is the single source of truth
for the current version.

## v0.1.110

### Added
- #238: **duplex worker DAG** — out-of-registry helper processes (gateway event bus,
  ASR/VLM/TTS, osagent capture) declared in `[[workers]]` config tables and supervised
  as a staged startup DAG: `src/workers.rs` (pure orchestration: stage order via Kahn,
  exit classification, guard-shell command builders), `src/supervisor/worker_runtime.rs`
  (spawn/readiness/stop primitives + process-level e2e), SupervisorCore integration
  (three-phase lock discipline, same shape as pending execs).
- #238: readiness probes are HTTP (2xx body) or UDS (JSON-RPC ping echo) body checks —
  deliberately no port-open probe; default (empty url) = process-alive only.
- #238: orphan prevention — workers spawn under a guard shell in their own process group
  whose parent is the daemon pid (recorded in the pidfile); stop kills the whole group
  TERM→grace→KILL; the guard shell exits when the supervisor dies.
- #238: RECYCLE_EXIT contract — guard shell writes the worker exit code to
  `~/.fusion-sv/pids/worker-<name>.rc`; the tick classifies Clean/Recycle/Crash. A
  recycle exit restarts the worker fresh WITHOUT cascading to dependents (short delay,
  `WorkerRecycled` info event); crashes back off, alert `WorkerCrashed`, 10 crashes in
  the window mark the worker failed (manual `worker up` required).
- #238: memory lease admission — workers with `memory_limit_mb > 0` acquire leases at
  admission when `[lease]` is enabled; a denial releases the whole batch and the DAG
  does not start (fail-closed).
- #238: RPC `worker.list` / `worker.up` / `worker.down` (HTTP mirror automatic) and CLI
  `fusion-sv worker list|up [NAME]|down NAME`.

## v0.1.109

### Added
- #235: operation-task subsystem — DB-persisted task rows in history.db,
  `TaskRegistry` with cancellation, subtask chains with retry/timeout and
  LIFO rollback; rollout runs as a task (`rollout` RPC returns `task_id`
  immediately; `task.status` / `task.cancel` / `task.list` RPC methods).
- #235: CLI `fusion-sv rollout` and the web console Services page now poll
  the task to a terminal state instead of returning after acceptance.

### Fixed
- #235: executor panic no longer leaves a task row stuck in Executing
  (spawn guard marks the row Failed and releases the registry slot).
- #235: canceling mid-step now rolls back the interrupted step in addition
  to completed steps, and emits a `RolloutCanceled` alert on cancel.
- #235: silence `unused-mut` in lease manager init on non-macOS targets.

### Changed
- #235: CI test/clippy/build jobs moved to Ubuntu — hosted macOS minutes
  exhausted (repeated mid-run cancels); windows-check still guards cfg
  drift, release builds stay on tag-triggered release.yml.

### Fixed
- #236: a start that outlives `start_timeout_sec` (model loads take minutes)
  is no longer abandoned. The exec handle is retained and blocks any new
  start for that service — retry, manual `up`, or a fleet wave — until the
  attempt actually exits; the reaper applies its real result afterward.
  Previously the timeout detached the running child, cleared the in-flight
  slot, and let a retry double-load a memory-heavy service (two concurrent
  Qwen3-8B+LoRA loads caused two kernel panics on 2026-12-24).
- #236: new config `start_free_mem_floor_pct` (default 0 = disabled) — the
  memory admission gate refuses to spawn a new service process when free
  memory (macOS sampler; other platforms pass open) is below the configured
  percent of total. A refusal is treated like a not-ready dependency: the
  start is skipped/retryable, never counted as a crash.
- #236: single-service `up`/`down`/`restart` and their HTTP counterparts use
  a stricter timeout contract — a timed-out restart/stop attempt is a plain
  error instead of an abandoned background exec.

## v0.1.108

### Changed
- #232: run the redundant Cargo check CI job on Ubuntu while retaining macOS
  test, clippy, and release build coverage.

## v0.1.107

### Added
- #232: promote agent-studio/cowork/cowork-web to fixed Core/T0, require
  consumer-facing strict agent-studio UDS `ping` readiness after process start,
  and fail closed on active, unavailable, or unsupported active-work inspection
  before manual restart/drain/rollout. See `docs/agent-studio-recovery.md`.

### Added
- #168: size-based rotation for daemon logs (`log_rotate_max_mb`/`log_rotate_keep`/
  `log_rotate_paths`) — copy-truncate of the launchd StandardOutPath files every
  tick, keeping N `.N` snapshots (default 100MB / 3 backups).

### Changed
- #108: safe tray reload path — codesign + bootout/bootstrap after upgrade.
- #107: boot state reconciliation (surviving processes no longer misreported
  as Stopped) + sleep/wake diagnostics (time-jump detection).
- #106: APP-tier one-key stop now covers T1+T2 via the `app` boot group.
- #105: inject `FUSION_COWORK_WORKSPACE_ROOT` into fusion-cowork-web.
- #103: unset `FUSION_BACKUP_TARGET` degrades to a one-time WARN (optional
  feature, not a fault); explicit `backup` still fails closed.
- #101-#104: core-profile boot contract — degrade, never spam.
- #100: cowork-web daemon spec sources the root `.env` for the webhook secret.

### Added
- #99: web console Ops page — backup trigger, boot groups, boot-pin editor.

## v0.1.105

### Fixed
- #227: fleet-wide `up` no longer hangs behind a foreground start script.
  `exec_bash_script` blocks on `child.wait()` and a `start.sh` that `exec`s
  the server (e.g. `ai-ads-videobuilder`'s `exec python -m ads_vb.cli serve`)
  never returns, so the fleet up loop held the core mutex for the life of the
  process. Start execs now run on the blocking pool so the start timeout
  actually cancels the await; on timeout the supervisor re-probes the
  registered port — a healthy listener means the foreground script left a
  live server and it is adopted as a successful start (never killed, never
  retried), an unreachable port degrades to the bounded start-fail retry
  flow. `StartJob` start-class jobs carry the same probe-on-timeout adopt
  semantics. Process-group and log-routing behavior unchanged.
- #228: stop paths now carry the same shell-registration env and per-service
  overlay (`~/.fusion-sv/env/<svc>.env`) as start paths. Previously stop
  execs passed an empty env, so a role-selecting overlay such as
  `FUSION_MULTINODE_ROLE=agent` for `fusion-multi-node-agent` was dropped,
  the stop script defaulted to the master role, and the supervisor stopped
  the wrong instance. Fleet down, single-service down, restart's stop phase,
  rollout stop re-issues, and stop-and-verify re-issues all resolve the env
  fresh at exec time; `strip_env_for` still strips last inside exec and
  values never reach logs.
- Test stability: `test_issue96_restart_stops_then_starts` and
  `test_issue179_stdout_captured_to_out_log` now hold the env lock — parallel
  HOME-redirecting tests made their HOME-derived path reads flake.

## v0.1.104

### Fixed
- #225: the tick crash-recovery exec re-checks operator `start.sh` activity
  immediately before the off-lock restart, not only on the earlier unhealthy
  tick's #86 gate. An operator `start.sh restart` that begins in the window
  between the due tick and the deferred exec now owns the stop/start window:
  the supervisor skips its competing restart (whose `env_n=0` snapshot would
  clobber the operator's inline env and double-spawn during slow teardown),
  re-probes, and adopts the operator's instance when it answers; while the
  operator's instance is still down the pending restart is kept for a later
  tick with no crash/start-fail counters burned. The #86 due-branch gate now
  runs through the same injectable operator-detection closure the off-lock
  recheck uses, so a long operator teardown (past the script's hard shutdown
  timeout) defers every due tick until the operator window closes.

## v0.1.103

### Fixed
- #223: single-service `up` is serialized — `prepare_up_one` reserves one
  in-flight start slot per service and marks the runner `Starting` before the
  off-lock exec. A second `up <svc>` while a start is running is rejected with
  an explicit busy error instead of launching another `start.sh start`
  (prod 2026-12-16: three overlapping `up fusion-mlx` each ran the script).
  A genuine `down` that races an in-flight start keeps the operator's
  `Stopped` intent — the late start result (success or failure) no longer
  overrides it; an explicit later `up` supersedes the stop. Stale in-flight
  entries (caller died between prepare and finish) expire after
  `start_timeout_sec` + 60s instead of blocking the service forever.

## v0.1.102

### Fixed
- #220: UDS `UdsConnectFailed` and `UdsBadReply` now enter crash recovery with
  the ordinary 3-failure gate, debounce, backoff, and crash cap. `BadPath` and
  `BadStatus` remain non-restartable; real isolated-socket kill/wedge tests
  prove `AutoRestart`, recovered health, and no healthy restart loop.
- #155: fusion-site probe targets the module-plane health route
  `/shell/fusion-site/api/experience/health` — the module-mode build
  (basePath `/shell/fusion-site`, upstream fusion-site#151) intentionally
  404s `/`, so the healthy process was stuck `Starting` forever.
- #153: probe Timeout no longer rides the 3-fail restart streak — timeouts
  need 15 consecutive failures (TIMEOUT_RESTART_STREAK) before a restart is
  scheduled, so a healthy fusion-mlx saturating the GIL during a 27B decode
  is not killed mid-generation; ConnectionRefused/ProcessExit keep the fast
  3-streak (real death signals), and the start-retry path keeps the fast
  threshold (a not-yet-listening process is expected).

## v0.1.39 and earlier

- #96: restart/rollout must actually replace the process PID (stop +
  stop-and-verify + start; prewarm loop no longer burns its timeout budget
  instantly).
- #95: web console bilingual i18n + shell theme alignment with UI spec.
- #94: adopt ai-booking-agent (business/ mapping + Daemon takeover).
- #93: embedded console API calls carry the shell prefix.
- #91/#92: boot tier promotion T2→T1 for menu-resident backends; shell menu
  manifest alignment.
- #90: dedicated start-retry curve 5/15/60/300s for failed starts instead of
  terminal Failed (boot dependency races self-heal).
- #89: fusion-design probe `GET /api/health` :11493; restart falls back to
  stop+start.
- Full history: `git log` in this repository; issue-level detail in
  `README.md` section "How it works".
