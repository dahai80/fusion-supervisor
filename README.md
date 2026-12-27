---
doc_id: fusion-supervisor/readme
product: fusion-supervisor
class: core
entry: service
doc_type: readme
title: { zh: "fusion-supervisor — 本地服务编排与守护", en: "fusion-supervisor — local service supervision" }
audience: engineer
status: draft
version: 0.1.46
updated: 2026-11-07
owner: "@dahai"
source_of_truth:
  - README.md
---

# fusion-supervisor


Part of the **Fusion** ecosystem: local-first AI infrastructure for Apple Silicon. Fusion-Supervisor — Local-first service supervisor daemon for the Fusion ecosystem on Apple Silicon. Unified start/stop orchestration, crash auto-recovery (crash-window + exponential backoff), health history (SQLite), and alerting over UDS JSON-RPC. Orchestrates existing start.sh per service; never modifies them. Explore the full stack on the [dahai80 GitHub profile](https://github.com/dahai80).
<!-- readme-search-keywords -->
Local-first fusion service supervisor and monitor. Long-lived Rust daemon `fusion-sv` supervises all fusion services registered in `architecture/port-registry.yaml`: start/stop/restart, health probing, crash auto-recovery (crash-window + exponential backoff), health history in SQLite, and alerting.

## Why

The fusion monorepo had no persistent supervisor. Existing tools are one-shot or display-only: `fusion service status --watch` (6 services, no restart), `fusion doctor` (5 services), `fusion-autotest` (~20, exits on completion), `fusion-studio/Scripts/start.sh` (14, ends after start). dozens of services with no continuous watcher, no crash restart, no health history aggregation, no unified liveness path (`/health` vs `/healthz` vs UDS-ping chaos). fusion-supervisor fills this gap.

## Install

```bash
cd fusion-supervisor
cargo build --release --workspace   # binaries: target/release/fusion-sv (daemon) + target/release/fusion-tray (desktop tray, issue #62)
```

## Usage

```bash
fusion-sv daemon          # start supervisor daemon (long-lived)
fusion-sv status          # list all services + containers + state (native + compose planes)
fusion-sv top             # live status table, 1s refresh
fusion-sv up              # start all (compose sidecar → native layer order → compose business)
fusion-sv down            # stop all (compose down → native reverse layer order)
fusion-sv up <svc>        # start ONE service (issue #31) — probe-skips when already Healthy; serialized (issue #223): a second up while one start is running is rejected instead of double-launching
fusion-sv down <svc>      # stop ONE service (issue #31) — records ManualStop, stays down (down-sticky #149)
fusion-sv restart <svc>   # restart one native service (resets Failed state)
fusion-sv logs <svc>      # tail last 50 lines (compose container logs OR native start.sh log)
fusion-sv ping            # ping the daemon (alive check, prints pong)
fusion-sv drain [svc]     # drain traffic from one service or all (zero-downtime prep) — issue #9
fusion-sv rollout <svc>   # zero-downtime rollout: drain→stop→start→prewarm — issue #9 (runs as a persisted operation task, returns a task id immediately; the CLI polls the task to a terminal state, ~30min cap)
fusion-sv backup          # one-shot backup: Postgres (pg_dumpall→gzip) + Qdrant snapshot → NAS — issue #10 (tracked as an operation task)
fusion-sv task list       # last 20 operation tasks (id, operate, resource, status, current step)
fusion-sv task status <id>  # one operation task as JSON (status, current_step, error_msg)
fusion-sv task cancel <id>  # request cooperative cancel of a running task
fusion-sv worker list      # duplex worker DAG states (issue #238)
fusion-sv worker up [NAME]   # stage-start one worker (+deps) or the whole DAG
fusion-sv worker down NAME   # stop one worker, release its memory lease
fusion-sv shutdown        # gracefully shut down the daemon over the UDS socket — issue #20
```

## Operation tasks

Long-running mutating operations (rollout, backup) are persisted as **operation task rows** in the
history database (`operation_task` table). The RPC call returns a `task_id` immediately and the work
runs detached; `task status <id>` (or the `task.*` RPC methods) is the progress source. Each row
carries `operate` (`rollout` | `backup`), `resource` (service name, or `global` for daemon-wide
operations), `status` (`pending`/`executing`/`success`/`failed`/`canceled`), and a `current_step`
progress marker (rollout: `drain` → `stop_and_verify` → `invoke_start` → `prewarm`; backup:
`pg_dumpall` → `qdrant_snapshot` → `finalize`).

**Per-resource exclusion.** At most one non-terminal task may exist per `resource` — the DB row is
the lock (survives daemon restarts by design; no in-memory flag). A second `rollout` on the same
service or a second backup while one is running is rejected with
`TaskIsExecutingFor(<resource>)` (JSON-RPC error `-32000`, "task already executing").

**Cancel.** `task cancel <id>` requests a cooperative cancel through the daemon's task registry.
The executor honors the token between steps and mid-step (the in-flight step's await is raced
against the token, landing the row as `canceled`); completed steps are rolled back in reverse (LIFO)
order where the operation defines rollbacks. Cancel is **cooperative only** for backups: the dump
runs on a blocking pool thread and finishes even when cancellation is requested mid-dump (the row
still ends `canceled`).

**Reconciliation on boot.** If the daemon crashes or sleeps mid-operation, rows can be left in a
non-terminal state. At boot the supervisor reconciles any `pending`/`executing` row whose
`updated_at` is older than 1 hour: the row is marked `failed` with the reason
"stale executing state reconciled on boot". Fresh rows (updated within the last hour) are left
untouched — a live daemon may legitimately be mid-step. Without this, a stale `executing` row would
block future operations on the same resource forever.

**Task IDs.** `task-<hex nanos>-<hex counter>` — wall-clock nanos plus a process-lifetime atomic
counter. Unique within a daemon, monotonic; the single-daemon-per-host flock makes the daemon scope
the de-facto global scope (no uuid dependency — minimal-dep stance, cf. issue #137).

## Duplex worker DAG (issue #238)

Out-of-registry helper processes (gateway event bus, ASR/VLM/TTS engines, osagent capture) are
declared in `[[workers]]` config tables and supervised as a **staged startup DAG** — separate from
the 53-service registry fleet:

```toml
[[workers]]
name = "asr"
cmd = "asr-worker"                       # resolved like start_map bins ($FUSION_ROOT/.venv/bin first)
args = ["--port", "11521"]
memory_limit_mb = 8192                   # 0 = no budget; >0 acquires a lease when [lease] is enabled
recycle_exit_code = 42                   # exit 42 = restart fresh WITHOUT cascading to dependents

[[workers]]
name = "vlm"
cmd = "vlm-worker"
depends_on = ["asr"]                     # stage order: deps start first, one stage at a time

[workers.readiness]                      # optional per-worker readiness (NOT port-open)
kind = "http"
url = "http://127.0.0.1:11521/healthz"   # 2xx body expected; empty = process-alive only
```

Semantics:

- **Staged bring-up.** `worker up` starts the transitive dependency closure (or the whole DAG with
  no argument) one stage at a time; a stage that does not reach readiness within
  `worker_readiness_timeout_sec` (default 120) stops later stages.
- **Leases.** Workers with `memory_limit_mb > 0` acquire a memory lease at admission; a denial
  releases everything already acquired for the batch and the DAG does not start (fail-closed).
- **Orphan prevention.** Workers are spawned under a guard shell (own process group) whose parent
  is the daemon pid — recorded in the pidfile; the stop path kills the whole group
  TERM→grace→KILL. If the supervisor dies, the guard shell exits and takes the worker with it.
- **RECYCLE_EXIT.** The guard shell writes the worker's exit code to a sidecar
  (`~/.fusion-sv/pids/worker-<name>.rc`); the tick classifies `Clean`/`Recycle`/`Crash`. A recycle
  exit schedules a fresh restart with a short delay and does NOT touch dependents; a crash emits a
  `WorkerCrashed` alert with backoff; 10 crashes within the window marks the worker `failed`
  (manual `worker up <name>` required).
- **Readiness is a body check.** HTTP (2xx) or UDS (JSON-RPC ping echo) — deliberately no
  port-open probe, so a wedged listener is never reported ready.

CLI and RPC:

```bash
fusion-sv worker list          # states (idle/starting/ready/restarting/stopped/failed), pid, restarts
fusion-sv worker up [NAME]     # stage-start one worker + deps, or the whole DAG
fusion-sv worker down NAME     # stop one worker, release its memory lease
```

RPC methods `worker.list` / `worker.up` / `worker.down` (HTTP mirror: `POST /api/v1/worker/up` etc.).
Worker deaths and recycles are detected every tick — the same daemon tick that supervises the
registry fleet; no separate process.


**Client read-timeout guidance for `up`/`down` (issue #195).** A fleet-wide `up` runs layers serially, services within a layer concurrently capped at `max_concurrent_start` (default 4), each service bounded by `start_timeout_sec` (default 30) plus the probe. Worst case is roughly `Σ over layers: ceil(layer_size / 4) × (start_timeout_sec + probe_timeout)` — several minutes for the full 50+ fleet, and `down` similarly. RPC clients (e.g. the fusion-cli `fusion up` facade) must NOT use short read timeouts: a 5s client timeout EAGAIN'd (`os error 35`) while the daemon was still serially starting services. Either use a generous timeout (≥ the formula above) or no read timeout — the UDS call returns only when the whole wave settles; per-service operations (`up <svc>`/`down <svc>`/`restart <svc>`) are single-service bounded and return quickly.

**Timed-out starts retain ownership (issue #236).** When a start exceeds `start_timeout_sec` (slow model loads regularly do), the running attempt is NOT abandoned: the supervisor keeps the exec handle, blocks any new start for that service — a retry, a manual `up <svc>`, or a fleet wave — until the attempt actually exits, and then applies its real result (success adopts the instance; failure enters the normal start-retry backoff). A second concurrent model load previously caused overlapping ~16 GB loads and kernel panics (2026-12-24). As a second layer, the optional `start_free_mem_floor_pct` config (default `0` = disabled) refuses to spawn a new service process when free memory (macOS sampler) is below the configured percent of total; a refusal is treated like a not-ready dependency (skip + WARN), never as a crash.

**FUSION_ROOT (required in practice).** Default start paths resolve as `bash $FUSION_ROOT/<repo>/start.sh`. `FUSION_ROOT` env wins; when unset the daemon falls back to its cwd — so `cd fusion-supervisor && fusion-sv daemon` resolves every default start path relative to the wrong directory and `up` fails closed with "脚本不存在" errors. Start the daemon from the monorepo root instead:

```bash
cd ~/fusion && FUSION_ROOT=~/fusion fusion-sv daemon
```

The daemon logs a one-line warning at boot when `FUSION_ROOT` is unset and the cwd does not look like the monorepo root (no `architecture/port-registry.yaml`).

**Registry exemptions (issues #31/#33/#34).** Registry entries may set `supervise: false` — the supervisor skips them entirely (no runner, no probe, no restart, not in status): they are dev-only servers, embedded sub-listeners, k8s deploy artifacts, or not-yet-built ports that have nothing to supervise locally. Principle (issue #33): every registry entry is either supervisable or explicitly exempted, so a boot error always means a genuinely broken service. Exempted: `fusion-web-shell` (Vite dev; production serves static dist from the gateway), `fusion-gateway-deploy` (k8s/helm artifact), `fusion-comfyui-frontend` (Phase 4, not built), plus the #33 batch — Vite dev consoles whose production path is gateway/daemon static hosting (`fusion-supervisor-web`, `fusion-model-hub-web`, `fusion-mlx-web`, `fusion-doc-web-dev`), embedded sub-listeners with no separate process (`fusion-identity-grpc` = fusion-identity's in-process gRPC; `fusion-simulation-gui`/`-metrics` = fusion-sim's in-process dashboard/metrics), and not-yet-built (`fusion-autotest-ci-gateway`) — and the #34 batch: more Vite dev consoles (`fusion-cowork-web-dev`, `fusion-multi-node-web`, `fusion-security-web`, `fusion-bench-web`, `fusion-bench-benchsite`), embedded/optional in-process listeners (`fusion-cowork-sync` = cowork sync engine, opt-in via `FUSION_COWORK_CROSS_SYNC=1`; the `fusion-multi-node-agent/-mcp/-sync/-mdns/-discovery` cluster plane, worker-plane or in-master with no default separate listener). The #140/#143 batches remove previously-supervised services outright: `fusion-ops` (moved to VPS systemd, fusion-ops#5) and `ai-assistant-agent` (self-healing app — its own scheduler intentionally restarts it every ~5 min with a fresh PID; supervising it misreads each self-heal as a crash and triggers an alert storm, see issue #142). **Self-cycling business apps must not be supervised**: register them with `supervise: false` and let their own tooling own the lifecycle.

**Supervised without start.sh (issues #33/#34).** Services whose real start path differs from `bash <repo>/start.sh` are wired via `start_map` overrides: `fusion-store` (daemonizes `fusion-store/target/release/fs-serve` directly — `deploy/start.sh` has an upstream binary-name bug, fusion-store#5), `fusion-smallbusiness` (daemonizes the `fusion-smallbusiness` uvicorn CLI), `fusion-simulation` (daemonizes `fusion-sim service start --host 127.0.0.1 --gui`; gRPC probed over TCP, no HTTP face), `fusion-plugins-ecosystem` (:8765, daemonized as `fusion-plugin-server --transport sse --port 8765`, TCP probe; the MCP server has no `/health`), plus the #34 batch of broken-upstream-start.sh services — `fusion-cowork-ws` (`fusion-cowork remote serve`; WebSocket, TCP probe), `fusion-bench` (`fusion-bench serve`; start.sh references a deleted module, fusion-bench#27), `fusion-k12-teacher` (`fusion-k12 serve`; start.sh takes no `start` subcommand, fusion-k12-teacher#31), `fusion-code-modenization` (`python -m fusion_code_modelization.server`; start.sh imports a module with no `__main__`, fusion-code-modelization#21). All verified live.

**Nested lifecycle script (issue #81).** `fusion-office-api` (:11492) is the other kind of override: its repo's root `start.sh` only manages the `fusion-office` shell (:11485, `node scripts/shell-serve.mjs`), while the API's own lifecycle script lives nested at `fusion-office/services/office-api/start.sh` (a proper `start|stop|restart|status|log` script with pidfile and a `/healthz` wait). The supervisor orchestrates that nested script via a `StartSpec::Script` entry (trainer-bridge precedent), probes HTTP `/healthz` on 11492, and maps the registry key to the parent repo dir in `name_to_dir` (`fusion-office-api` → `fusion-office`; the default mapping pointed at a nonexistent `fusion-office-api/` directory). Restarting the API does not disturb the 11485–11489 shell listeners — separate pidfile, separate process.

**Plain start.sh adoption (issue #89).** `fusion-design` (:11493, `fd-server` binary from dahai80/fusion-design#32) needs no `start_map` override — its `start.sh` is a proper `start|stop|status|log` lifecycle script with pidfile (`.server.pid`) and SIGKILL fallback. Two probe fixes: health endpoint is `GET /api/health` (router.rs; `deep=1` query is a heavy self-check, not used for liveness), and `restart` falls back to stop+start because the script has no `restart` subcommand.

**Probe path alignment (issue #34).** Fleet-wide probe-path drift fixed in `probe_map`: `fusion-model-hub`/`fusion-bench` probe the auth-exempt `/api/v1/system/health`, `fusion-health` `/api/v1/health`, `fusion-finance` `/api/v1/ready`, `fusion-k12-teacher` `/api/health`, `fusion-memory` HTTP `/healthz` (was UDS), `fusion-speech` HTTP `/health` (socket moved upstream), `fusion-projects` UDS (registry port 11440 is dead), `fusion-code`/`fusion-cowork-ws` TCP (endpoints are auth-gated / WebSocket — HTTP probing would 401 forever). Known remaining: `fusion-code-modenization` /health 503s until upstream fixes its gateway check (sends no Authorization header, fusion-code-modelization#22) — supervisor correctly reports Unhealthy without restart churn.

**Daemon env (issue #34).** Children inherit the daemon's environment. Start the daemon with the shared venv active and the monorepo root `.env` sourced, or Python services crash-loop with `No module named ...` and gateway-authed health checks 401:

```bash
cd ~/fusion && source .venv/bin/activate && set -a && source .env && set +a && FUSION_ROOT=~/fusion fusion-sv daemon
```

**Daemon PATH augmentation (issue #80).** The launchd default `PATH` (`/usr/bin:/bin:/usr/sbin:/sbin`) does not include `/opt/homebrew/bin`, so any supervised `start.sh` that resolves `node`/Homebrew binaries via `command -v` fails when the daemon is launched by launchd (works fine from an interactive shell — the classic "works manually, dies at boot" split). At daemon start, `native_extra_path` (default `/opt/homebrew/bin:/usr/local/bin`, empty string disables) entries missing from the current `PATH` are appended to the daemon's own `PATH` — append-only, so existing resolution order is untouched and interactive launches (which already contain the dirs) are a no-op. All child exec paths inherit the daemon env, so this single injection point covers `exec_bash_script`, `StartSpec::Daemon` execs, and crash-recovery restarts. Merge logic is the pure function `config::append_path_entries` (dedup-preserving-order, unit-tested).

**Env stripping for settings-owned services (issues #39/#40/#45).** Inheritance cuts both ways: `fusion-mlx`'s `start.sh` gives `FUSION_MLX_API_KEY` env precedence over `~/.fusion-mlx/settings.json` `auth.api_key`, so a daemon carrying a stale key from the monorepo `.env` would pin that snapshot into every supervisor-triggered relaunch — all settings.json clients (gateway backend, scrapers) 401 while the service still probes Healthy. The supervisor now strips `FUSION_MLX_API_KEY` from the `fusion-mlx` child env (`env_map::strip_env_for`), so each launch resolves the key fresh from settings.json — single source of truth. Issue #45 extends the same strip to `fusion-health` (its `config.py` also prefers the env var over settings.json — a stale daemon snapshot made backend probes 401 and `/api/v1/health` report 503 degraded). Applies to all spawn paths: `up_all`, `up_one`, and crash-recovery restarts. The compose `check_env` guard still requires the daemon itself to hold the var (it gates compose containers, which genuinely need it).

**Sidecar connection env un-gated from compose (issue #78).** `env_map::native_env_for` builds `DATABASE_URL`/`REDIS_URL`/`QDRANT_URL` for the services that need sidecar middleware (`fusion-identity`→Postgres, `fusion-rag`→Qdrant, `fusion-cowork`/`fusion-model-hub`→Postgres+Redis). This injection used to be gated on `compose.enabled` — with compose off (the default), a supervisor-started `fusion-cowork` silently fell back to SQLite and `fusion-rag` to `:memory:`, losing production data with a Healthy status the whole time. Injection now happens on every spawn path (`up_all`, `up_one`, crash-restart) regardless of the compose switch. Postgres resolution is plane-aware: on the compose plane `FUSION_PG_PASSWORD` stays fail-closed (missing → refuse to start — the sidecar PG uses password auth, a silent trust URL would hit the wrong database). On the native plane (brew PG per `fusion-db-conventions-1030` §1, trust auth, no password exists) a missing password is normal: if `127.0.0.1:5432` is TCP-reachable (300ms probe) the supervisor injects a passwordless `DATABASE_URL` (user segment omitted unless `FUSION_PG_USER` is set — libpq/asyncpg default to the OS user under trust auth); unreachable → skip the key with an INFO log and let the app fall back to SQLite (empty map allowed only for such skips). Qdrant mirrors this: before injecting `QDRANT_URL` the supervisor checks TCP reachability of `127.0.0.1:6333` (300ms); unreachable → skip the key and let fusion-rag use its `:memory:` fallback.

## Business-plane takeover (issue #45, de-managed by #181)

**Issue #181 (2026-12-02): the business/ ai-* fleet is de-managed.** All supervised `ai-*` / `customer-insight` registry entries are flipped to `supervise: false` and their `start_map` Daemon specs + `probe_map` entries were removed. Lifecycle returns to the operator (`nohup`) or each repo's own start tooling. Gateway `web_shell.modules` is untouched — it proxies by port and does not care who starts the process. The tables below remain as the historical reference for how each service was launched under supervision.

Historical: four business services were registered in `architecture/port-registry.yaml` WITHOUT the `fusion-` prefix, with repos under `business/<name>/` in the monorepo:

| Service | Port | Start command (start_map Daemon spec) | Probe |
|---|---|---|---|
| ai-family | 11483 | `bash business/ai-family/start.sh start` (default path; proper start/stop/status case statement) | TCP (every router is `verify_service_key`-gated — HTTP would 401 forever) |
| ai-fit | 11510 | daemonized `uvicorn server.main:app --port 11510`, cwd `business/ai-fit` (issue #55: registry key and dir both renamed `fit-ai`→`ai-fit`; dropped the broken `--app-dir server` — uvicorn imports from repo root) | HTTP `/api/v1/system/health` (auth-exempt) |
| ai-speech-exam | 11560 | daemonized `uvicorn app.main:app --app-dir backend --port 11560`, cwd `business/ai-speech-exam`, env `FUSION_AI_SPEECH_EXAM_CONFIG=config/config.yaml` | HTTP `/health` (unauthenticated) |
| ai-apparelmockup | 11520 | daemonized `uvicorn server.app:app --port 11520`, cwd `business/ai-apparelmockup` (issue #55: upstream switched from static http.server to FastAPI) | TCP (no public health route observed — HTTP could 404 = BadPath forever) |

Issue #55 extends the business plane to the 2026-10-27/28 port-governance batch (all `StartSpec::Daemon`, pinned to registry ports where upstream defaults still disagree):

| Service | Port | Start command | Probe |
|---|---|---|---|
| ai-ads-videobuilder | 11531 | `python -m ads_vb.cli serve --port 11531`, cwd `business/ai-ads-videobuilder` | TCP (no public health route) |
| ai-doc-automation | 11550 | `python -m backend.cli serve --port 11550`, cwd `business/ai-doc-automation` | HTTP `/health` |
| ai-information-search | 11595 | `python -m backend.app`, env `FUSION_AI_INFORMATION_SEARCH_PORT=11595`, cwd `business/ai-information-search` | HTTP `/health` (auth-exempt) |
| ai-OperaBase | 11504 | `python -m fusion_ai_operabase.main`, env `FUSION_AI_OPERABASE_PORT=11504`, cwd `business/ai-OperaBase` (dir casing ≠ registry key) | TCP (no public health route) |
| ai-charactervoice | 11505 | `uvicorn svc_api.app:app --port 11505`, cwd `business/ai-charactervoice` (config default 11480 — port pinned until upstream migration lands) | HTTP `/health` |
| ai-charactervoice-session | 11506 | `uvicorn svc_session.app:app --port 11506`, same repo as above (default 11481) | HTTP `/health` |
| customer-insight | 11594 | `python -m http.server 11594 --directory web/dist`, cwd `business/ai-customer-insight` | TCP (static server) |
| customer-insight-api | 11501 | `python -m http.server 11501 --directory web/dist`, same repo (serves static until the real API lands upstream) | TCP (static server) |
| ai-apparelmockup-web | 11593 | `python -m http.server 11593 --directory web/dist`, cwd `business/ai-apparelmockup` | TCP (static server) |

Three registry entries are explicitly exempted (`supervise: false`) until their upstream blockers clear: `ai-ads-videobuilder-web-dev` (dev-only vite server), `envipermit` (containerized design; its deploy compose maps API 11510 which now collides with ai-fit), `ai-surlsch00l-bookingagent` (`surl-agent serve` hardcodes 11570 ≠ registry 11507; migration TASK pending upstream, no git remote to file an issue).

Three hazards drove the design:

1. **Repo-dir mapping**: `manifest::name_to_dir` maps the registry keys to `business/<name>` (default `~/fusion/<name>` does not exist — every start path failed closed).
2. **Arg-less start.sh**: `ai-speech-exam` (and formerly `fit-ai`/`ai-apparelmockup`) start.sh scripts `exec` a foreground process and IGNORE subcommand args — `bash start.sh stop` would START the service. They are taken over via `StartSpec::Daemon` (issue #34 pattern), which now supports `cwd` (resolved against `FUSION_ROOT`) and app-internal `env`. Daemon pid discipline: `mkdir`/`cd ... || exit 1`/`export` joined with `;` (never `&&` — `A && B &` backgrounds the whole list and the pidfile would hold the subshell pid, orphaning the service on stop).
3. **FUSION_CLIENT_KEY injection (inverted default, issue #85):** injected into EVERY supervised native service on every spawn path (up_all/up_one/crash-restart); resolution order: process env → `.env` → read-only fallback to `fusion-gateway/config.yaml` `auth.api_keys` (prefers the `name=admin` entry). All three sources missing → the supervisor refuses to start the service (fail-closed) rather than spawn a guaranteed crash-loop. Why inverted: the old hand-maintained allowlist missed the key three times in a row (fusion-rag — its `/ask` LLM channel fell back to the rotated-dead `FUSION_MLX_API_KEY` alias from the daemon env snapshot, `/health` recorded `llm_auth=rejected`; ai-trysuite #84; fusion-code-modenization #85 — `/health` gateway check 401, probe Unhealthy) — every new gateway-consuming service silently degraded until someone noticed. Services that don't read the env var ignore it, so the injection is side-effect-free; fail-fast `:?` consumers are satisfied by it. Deliberate exclusions: `fusion-gateway` (upstream config.go deliberately does not BindEnv `FUSION_CLIENT_KEY` — an ambient client key could clobber its mlx backend key via `api_key_env`, fusion-gateway#412), `fusion-mlx` (inference server; auth single source of truth is `settings.json`, same rationale as `strip_env_for`), the pure static hosts (`customer-insight` ×2, `ai-apparelmockup-web` — no gateway calls), and `fusion-health` (issue #88: talks to mlx DIRECT on `:11434`, and its v1.2.3 `_mlx_key()` prefers `FUSION_CLIENT_KEY` over settings.json resolution — the client key is not valid mlx auth, so the injection turned its backend check into a permanent 401 / 503-degraded; also stripped in `strip_env_for` as belt-and-braces, upstream fusion-health#32).

Restart semantics: `ai-family`/`ai-trysuite`/`fusion-design` start.sh scripts have no `restart` subcommand, and Daemon-spec services have no restart semantics at all — `restart` falls back to stop+start (`probe_map::restart_cmd_for`).

Deploy note: `ai-speech-exam` reads `config/config.yaml` (git-ignored; only `config.example.yaml` is committed, containing no secrets). Copying the example is an accepted deploy step.

**Web console vendored SDK re-sync (issue #43).** `web/vendor/@fusion/web-sdk` is re-vendored from `fusion-web-shell` tag **v0.1.2**: picks up the host-bridge `isHttpErrorResult()` type-predicate fix (bare-string bridge results no longer throw `TypeError: Cannot use 'in' operator`, upstream #75) and the cached-sync `theme.get()` seeded by a background host pull (upstream #77). The local `?embedded=1`-without-parent-frame patch (top-level deep links) is re-applied on top — upstream never carried it.

When `compose.enabled = true`, `up`/`down`/`status`/`logs` span BOTH all native services AND the container planes (Traefik+Redis+Postgres+Qdrant sidecar + model-hub/cowork business) in one command — true one-command bring-up with unified monitoring. Disabled by default (native-only, preserves single-node dev behavior).

## How it works

- **Source of truth:** reads `architecture/port-registry.yaml` for the service manifest. Never rewrites `start.sh` scripts — orchestrates them (`bash <repo>/start.sh start|stop|restart`).
- **Registry-key → repo-dir mapping (issue #57):** `name_to_dir` maps registry keys to local repo directories. Most keys equal their directory; known exceptions live in an explicit table (`fusion-code-modelization` → `fusion-code-modenization` spelling, business-plane keys → `business/<name>`, and `fusion-multi-node` → `fusion-multi-nodes` — the registry key is singular but the repo directory on disk is plural; before #57 the default mapping pointed at a nonexistent directory and the Cluster master failed closed on every boot; and `fusion-model-hub` → `fusion-models-hub` — same singular/plural class, fixed 2026-10-31: the repo was renamed on disk but not in the registry, so the default mapping pointed at a nonexistent `fusion-model-hub/` and the service could only ever be started by hand). Sub-service keys (`fusion-cowork-ws`, `fusion-multi-node-agent`, …) resolve to their parent repo via a `(prefix, dir)` table, so plural-directory parents resolve correctly too.
- **Dual-mode binary:** `daemon` = long-lived supervisor loop + UDS JSON-RPC server (`/tmp/fusion-sv.sock`, perms 0600); CLI subcommands = one-shot client over the same UDS.
- **Health probing:** per-service `probe_map` normalizes liveness paths (HTTP `/health`/`/healthz`, UDS `ping`→`pong`, TCP fallback). UDS JSON-RPC method override (issue #230): `ProbeSpec::uds_method(socket, method)` selects a custom method — `fusion-harness` uses `hello` (its health contract returns `protocol`, `version`, `capabilities`) instead of the legacy `ping`; `~/` socket prefixes expand against `$HOME`. 2s default timeout; per-service override via `ProbeSpec.timeout` (issue #79: `fusion-mlx` probes `/healthz` at 10s — under GIL-heavy load a healthy-but-busy answer can exceed 2s, and the old global timeout escalated it to a destructive restart that killed in-flight inference traffic).
- **Crash recovery:** ports fusion-mlx `--watchdog` — 300s sliding window, 5-crash cap, exponential backoff 1→2→4→8→16→30s. Backoff is scheduled, not slept in-lock (issue #31): the tick records a `restart_after` deadline and returns, so `/metrics` and status RPCs stay responsive while failing services churn. Cap hit → `Failed` state, stops restart, alerts (manual `fusion-sv restart <svc>` to reset). `up [svc]` / `down [svc]` are true single-service operations end-to-end (issue #31 fixed the RPC side — `up_one`/`down_one`; issue #41 fixed the CLI side, which parsed the `[SERVICE]` argument but silently dropped it, so `down <svc>` stopped the whole fleet — the arg now routes through the tested `cli::up_down_target` helper).
- **Anti-restart-storm:** a 404/405 (`BadPath`) = probe path wrong, NOT a crash signal → never restarts, only alerts. Only transport/process death signals trigger restart: `ConnectionRefused`, `Timeout`, `ProcessExit`, and UDS `UdsConnectFailed`/`UdsBadReply` (issue #220: missing/dead sockets and wedged daemons that accept but never reply now enter automatic crash recovery). The crash-window cap is the final backstop. Consecutive-failure gate (issue #79): restart-eligible probe failures increment a `fail_streak`; only 3 in a row (≈6s at the 2s unhealthy poll) schedules a restart. Any single Healthy probe resets the streak and clears stale `restart_after` schedules — a busy service with flapping probe latency never escalates to a restart, while genuine death still recovers promptly. Timeout/refused split (issue #153): a probe `Timeout` means "slow or temporarily unreachable", not "dead" (a dead process answers `ConnectionRefused`), so timeouts need 15 consecutive failures (`TIMEOUT_RESTART_STREAK`, minutes at the mlx 10s probe timeout) before a restart is scheduled — 2026-11-24, a healthy fusion-mlx saturating the GIL during a sustained 27B decode kept timing out `/healthz` and the 3-streak killed the engine mid-generation three times in one day. `ConnectionRefused`/`ProcessExit`/`UdsConnectFailed`/`UdsBadReply` keep the fast 3-streak, and the start-retry path (a not-yet-listening process is expected) also keeps the fast threshold.
- **Operator-restart race guard (issue #86):** a port probe cannot distinguish "operator's `start.sh restart` is in its do_stop window" from a real crash — both look like `ConnectionRefused`. Racing the operator used to double-start the service AND silently drop the operator's inline env (the supervisor's re-exec carries only the daemon env snapshot, `env_n=0` — 2026-10-31 fusion-mlx `FUSION_MLX_HEAVY_ADMISSION_LINE=0.99` empirically lost). Before a due auto-restart fires, the runner checks `pgrep -f "<repo>/start[.]sh"` (the bracketed pattern defeats pgrep's sibling self-match): if an operator script process is alive, the restart is skipped for that tick — no crash recorded (an operator action is not a crash), the `restart_after` schedule is kept, and a WARN (once per outage, latched until recovery) explains the inline-env caveat. Once the operator's script exits, either the probe recovers (self-heal, operator env preserved) or the next due tick restarts normally. The supervisor's own execs run synchronously under the core lock, so they can never self-match. v0.1.27 closes a live-confirmed gap: an operator invoking `./start.sh restart` from inside the repo directory has no repo prefix in the cmdline, which the phase-1 pattern misses (observed 2026-10-31, supervisor raced a relative-path operator restart at 10:42 with `env_n=0`). Detection is now two-phase: phase 1 matches `<repo>/start.sh` in the cmdline; phase 2 takes every process whose cmdline merely contains `start.sh`, reads its working directory via `lsof -a -p <pid> -d cwd`, and treats it as the operator iff the cwd resolves to `FUSION_ROOT/<repo_dir>`. The bracketed `[.]` pattern still defeats pgrep sibling self-match, and the supervisor's own exec'd scripts run with the daemon's cwd, so they never match phase 2 either. Issue #225 (v0.1.104) closes the remaining gap: the #86 check ran only on the due tick, but the actual restart exec happens later, off-lock — an operator restart starting in between still got a competing `env_n=0` supervisor exec. The off-lock path now re-runs the same operator detection immediately before exec (after the healthy-adopt probe): if an operator script owns the stop/start window the supervisor exec is skipped, the finish step re-probes and adopts the operator's instance once healthy (no AutoRestart — the supervisor started nothing), and a not-yet-ready operator instance keeps the restart pending with NO crash/start-fail cap burn (slow teardowns exceeding the shutdown timeout no longer march to `Failed`).
- **fusion-harness supervision (issue #230):** `fusion-harness` is registered as a Core-layer service, starting before `fusion-gateway` (the gateway's pre_llm/post_llm spool and the Console usage dashboard dial the harness UDS daemon at runtime). Probed via JSON-RPC `hello` on `~/.fusion/run/harness.sock`; lifecycle runs through its own `start.sh` (pidfile `~/.fusion-harness/harness.pid`, durable ledger `~/.fusion-harness/usage.db`, single-owner/stale-socket recovery). `boot: T0` so `auto_up_on_start` brings it up at boot. The existing `hello` reply carries `protocol: fusion-harness`, `version: 1.6`, and the `usage.query`/`gates.query`/`tool_admit`/`approval.resolve`/`post_llm` capabilities; a healthy manually started daemon is adopted by the probe-first path, never double-started.
- **Core consumer readiness and active-work safety (issue #232):** `fusion-agent-studio`, `fusion-cowork`, and `fusion-cowork-web` are Core-layer, fixed `boot: T0` services. Stable registry ordering still starts `fusion-gateway` before them, then Platform/App consumers; changing registry tiers requires a daemon restart. Agent-studio readiness is a strict JSON-RPC `ping` on its consumer UDS, requiring `jsonrpc="2.0"`, matching `id=1`, and `result.pong=true` — HTTP 200 alone is not ready. Socket resolution follows upstream precedence: `FUSION_STUDIO_SOCKET`, then `FUSION_SOCKET_DIR/fusion-studio.sock`, then `/tmp/fusion-studio.sock` (`~/` expands against `$HOME`). Missing, silent, malformed, unsuccessful, or mismatched replies are restart-eligible. A process-only successful `start.sh start` is not recovery: automatic replacement verifies a fresh strict ping off-lock and otherwise uses the existing bounded retry/circuit-breaker flow. Cowork and cowork-web retain HTTP `/health` readiness on 11438/11461. Manual agent-studio restart/drain/rollout checks active work before mutation, off-lock and with same-UID peer verification; zero active sessions permits, while positive, unsupported, malformed, timed-out, or unavailable inspection refuses fail-closed. Replies are count-only and unexpected fields are rejected. Automatic tick recovery never queries active sessions. Agent-studio v0.19.27 (dahai80/fusion-agent-studio#957) supplies the non-secret count endpoint; older deployed versions still refuse until upgraded. Supervisor lifecycle remains limited to daemon start/stop/readiness — no session dispatch, team startup, or workflow execution. Runbook: `docs/agent-studio-recovery.md`.
- **Foreground start scripts no longer wedge fleet up (issue #227):** a `start.sh` that `exec`s the server in the foreground (e.g. `ai-ads-videobuilder`'s `exec python -m ads_vb.cli serve`) blocks `child.wait()` forever, and a blocking wait cannot be preempted by an async timeout — a fleet-wide `up` used to hold the core mutex for the life of the foreground process, wedging every RPC/HTTP call. Start execs now run on the blocking pool so the start timeout genuinely cancels the await, and on timeout the supervisor re-probes the registered port: a healthy listener means the foreground script left a live server — it is adopted as a successful start (never killed, never scheduled for a competing restart); an unreachable port degrades to the bounded start-fail retry flow. The same probe-on-timeout adopt semantics apply to single-service `up` via the `StartJob` path. Process-group isolation (#60) and log routing (#51/#179) are unchanged.
- **Stop paths carry the service env overlay (issue #228):** stop execs (fleet down, single-service down, restart's stop phase, rollout stop re-issues) previously passed an empty env, so a role-selecting overlay such as `FUSION_MULTINODE_ROLE=agent` in `~/.fusion-sv/env/<svc>.env` was dropped and the stop script defaulted to the master role — stopping the wrong instance (fleet-kill class). All stop call sites now resolve the same shell-registration env + overlay as start paths, fresh at exec time; `strip_env_for` still strips last inside the exec and values never reach logs.
- **Config-fatal backoff + fast-fail circuit breaker (issue #47):** when a start attempt exits with code 78 (`EX_CONFIG` — the fusion-gateway contract for "config corrupt, restart is useless"), the supervisor stops hammering: backoff escalates 10s→60s→300s (instead of the normal 1→2→4 fast sequence), a `ServiceConfigFatal` alert fires with the child's stderr tail attached, and 5 consecutive config-fatal exits mark the service `Failed` (manual `fusion-sv restart <svc>` to reset once the config is fixed). Independently, a fast-exit breaker watches every service: 3 consecutive crashes within 10s of a successful start trips a `FastFailLoop` alert and switches that service to the escalated backoff too. Both breakers reset on recovery to Healthy. Failure-reason surfacing: start failures capture the last 20 stderr lines of the child, so `RestartFailed`/`ServiceConfigFatal` alert details — and the history.db event rows behind `/api/v1/events` — carry the actual root cause, not just an exit status.
- **Start-failure retry instead of terminal Failed (issue #90):** a start invoked from the `up` path that fails is no longer parked in the terminal `Failed` state. Boot-time dependency races (brew Postgres still `initdb`-ing, a stale `postmaster.pid`, a gateway waiting on `:5432`) used to leave `fusion-gateway` and `fusion-identity` dead until an operator intervened — crash recovery only triggers from a `Healthy`→down transition, so a service that never came up had no recovery path (2026-11-02 boot: gateway down 13.5 min, identity 38 min). Now a failed `start.sh` puts the runner in `Unhealthy` with a scheduled retry (`restart_after`) and the tick loop retries on the dedicated 5s→15s→60s→300s curve (`start_retry_delay` — the first two fast catch-up attempts compress the boot-race dead window to seconds, since dependency races usually self-heal within a minute; the later 60s/300s steps avoid hammering a genuinely broken start.sh), capped at `START_FAIL_CAP=10` attempts (≈33 min) before marking `Failed` and alerting `RestartCapHit` with `start-fail cap N hit`. These retries deliberately do NOT consume the crash-window slots (`policy.crash_count` stays untouched — a service waiting on a dependency is not a crash-loop). Exclusions: exit-code 78 (`EX_CONFIG`) still fails immediately (config-fatal, retry is useless), env-resolution fail-closed errors still mark `Failed` (a missing key does not fix itself), and manually started services keep normal crash semantics — the retry flow is gated on an explicit `start_retry` flag set only by the `up` path, not on "never started by the supervisor". A successful start, recovery to `Healthy`, `down <svc>`, or a manual `fusion-sv restart` clears the schedule and the streak. `boot/group` summaries gained a `retrying` count so API clients can distinguish "scheduled retry" from "terminal failure".
- **Postgres dependency: proactive rescue + outage relief (issue #183):** local PostgreSQL is a hard boot dependency of `fusion-gateway`/`fusion-identity`/`fusion-cowork`/`fusion-model-hub` (`dep_map::native_pg_dep`). Two coordinated behaviors, triggered by the 2026-12-03 production episode (machine reboot → brew Postgres silent for 41 min behind a stale `postmaster.pid` → identity burned its start-fail cap into terminal `Failed`, gateway down until PG finally surfaced): (1) **Proactive rescue (part A)** — before any PG-dependent service starts (`up_all`/`up <svc>`), the supervisor probes `127.0.0.1:5432`; when unreachable it runs `brew services start postgresql@15` (idempotent) and waits up to 30s for the port. Without brew (Linux/VPS systemd hosts) the rescue is a silent skip. The outcome lands in history.db via the alert sink (`ServiceBack` on rescue / `ServiceDown` on failure, service `postgres`) so the outage window stays attributable. (2) **Outage relief (part B)** — while postgres is unreachable, the runner stops punishing the dependents: crash-restart due ticks and `mark_start_failed` schedule a flat 300s retry and burn NO crash-window, config-fail, fast-fail, or start-fail cap accounting (a dependency outage is not the service's fault). One WARN per 300s cycle keeps the evidence trail. When postgres returns, the normal crash/start-retry flows resume with clean counters; exit-78 config-fatality still surfaces on every exec attempt. Both checks are injected (`pg_down_fn` / `pg_rescue` hook) — tests run deterministic, production wires the real 5432 TCP probe.
- **Script-owned restart for restart-capable scripts (issue #187):** for services whose start.sh has a real `restart` subcommand (`restart_cmd_for` returns `"restart"`), RPC `fusion-sv restart <svc>` issues the single script restart verb and skips the supervisor-side stop entirely. The gateway blue-green restart (fusion-gateway#776: with `server.reuse_port: true` the replacement binds alongside the old process via SO_REUSEPORT, waits for its own `/healthz`, then drains the old pid — zero client-visible outage, measured 0 failed requests across a restart vs 65.9s of connection-refused with the old stop-then-start flow) lives inside the script, so a supervisor stop first would kill the old process before the replacement boots and reintroduce the outage. `stop+start` services (Daemon specs, scripts without a restart verb) keep the two-phase stop → verify → start flow unchanged (issue #96/#134 semantics intact). Regression tests: `test_issue187_script_restart_single_invocation`, `test_issue96_restart_stops_then_starts` (now on a stop+start service), `test_issue134_stop_reissue_recovers` (same).
- **Stop escalation + live status pid (issue #189):** two lifecycle defects from the same service. (1) `fusion-sv restart <svc>` no longer dead-ends when the old process keeps holding the port: after the pidfile stop and both re-issues fail inside the verification window, a last-resort escalation runs the shared owned-port cleanup (`owned_port_kill_cmd` — listeners whose cwd or cmdline match the service repo dir get TERM → 5s grace → KILL; foreign owners are skipped with a note, kill-safety #110 attribution unchanged, no pattern-kill anywhere). The bail message names the surviving pid when even the escalation cannot free the port. The port-anchored orphan segment is now shared between `daemon_stop_cmd` and the new supervisor-internal `stop_orphans` verb. (2) `status` gains a real `pid` column (CLI + `/api/v1/status`): the tick preflight resolves the live pid concurrently outside the core lock — the alive pidfile pid wins; a Healthy service with a missing/dead pidfile falls back to the read-only registered-port listener query (adopted/foreign instance). This separates the service pid from the ManualStop *caller* pid that `last_restart` quotes (`cli pid=16219` is who ran the command, not who serves the port). Regression tests: `test_issue189_owned_port_kill_cmd`, `test_issue189_status_entry_carries_cached_pid`, `test_issue189_preflight_resolves_tracked_pid`, updated `test_issue96_restart_bails_when_stop_ineffective` (escalation fires once before the bail).
- **PG dump hard timeout + wedge watch (issue #192):** a `pg_dumpall` client stuck writing to a dead/stalled consumer holds `ACCESS SHARE` locks indefinitely and blocks other sessions' schema changes (2026-12-07 Mac incident: a wedged dump blocked the gateway's `ALTER TABLE` for over an hour). Two defenses in the backup path: (1) every dump child (native `pg_dumpall` and compose `docker exec`) runs with its own process group under a hard timeout (`dump_timeout_sec`, default 1800s, 0 = disabled) — at the deadline the whole group (pg_dumpall + its pg_dump workers) is SIGKILLed by pgid and the run fails closed with a `timed out` error instead of wedging forever; (2) native-plane pre-dump wedge check — a read-only `pg_stat_activity` query flags sessions stuck in `ClientWrite` for >5 minutes, emitting a `PgClientWedge` alert + warn event (alert only, never kills: the sessions may belong to the operator or other tools). psql resolution pairs with the resolved `pg_dump_bin` directory (brew multi-version coexistence); psql missing or query failing = INFO skip. The stderr side of the dump already writes straight to a file (issue #115), and the daemon is the sole live consumer of the stdout pipe (its own gzip stream), so a daemon death tears down the dump via EPIPE rather than wedging it.
- **Boot tier promotion for menu-resident backends (issue #91):** `architecture/port-registry.yaml` entries carry a `boot: T0|T1|T2` field (default T2 = on-demand; the daemon reads it at startup, so a tier change requires a daemon restart to take effect). `fusion-trainer-bridge`, `fusion-plugins-ecosystem`, and `fusion-plugins-ecosystem-console` are promoted T2→T1: all three back shell menu entries that are always expected (Trainer console, Capabilities hub), and a T2 service is never auto-started — after a fleet restart their dynamic shell registrations evaporated and the menus disappeared. Menu-tiering (MT-D) keeps *registered* entries visible when stopped, but cannot help a service that never registers. Regression test `test_boot_tier_parse_default_and_explicit` pins the parse (explicit T1 wins, absent field = T2).
- **Shell menu manifest alignment (issue #92):** `web/manifest.json` self-declaration updated to the approved taxonomy — `category: platform` (was legacy `infra`), `title: 服务编排` / `title_en: Supervisor`, `sort: 45`. The gateway-side static declaration in `config.yaml` (making the menu entry permanent, per the menu-inventory review decision D1) is tracked in fusion-gateway#466; legacy category values are normalized at aggregation time by gateway#463 regardless.
- **Detached service process groups (issue #60):** every service-start child (`exec_bash_script` + `StartSpec::Daemon` exec) is spawned with `process_group(0)` — it becomes its own process-group leader instead of inheriting the daemon's group. Why: reloading the launchd-managed daemon (`launchctl bootout`) signals the job's whole process group, which used to SIGTERM the entire supervised fleet in one shot (`nohup` only blocks SIGHUP, not a group signal). With detached groups a daemon reload touches only the daemon; the next boot re-adopts the still-running services via probe-first-skip-healthy, so recovery is a no-op instead of a mass restart. Stop paths are unaffected (they address processes by pidfile, not by group). Regression test asserts the exec'd child lands in a different pgid.
- **Non-blocking stderr capture (issue #51):** the issue #47 stderr tail is captured WITHOUT pipes — child stderr is redirected straight into the per-service log file and the tail is read back after `wait()`. The previous pipe + reader-thread implementation blocked forever on services whose `start.sh` daemonizes descendants (uvicorn workers, backgrounded servers inherit the pipe write end and never close it): the `join()` waited for pipe EOF, the start semaphore permit leaked, `up_all` stalled while holding the core mutex, and every RPC + `/api/v1/status` hung (only lock-free `/health` answered). Trigger: fresh host boot with `auto_up_on_start=true`. A regression test asserts `exec_bash_script` returns promptly even with a lingering grandchild holding stderr.
- **Per-service `.env` sourcing for daemonized overrides (issue #49):** `StartSpec::Daemon` gains an `env_file` field — before nohup, the command does `set -a; [ -f <file> ] || exit 1; source <file>; set +a` (path resolved against `FUSION_ROOT`; missing file = fail-closed refuse-to-start). `fusion-k12-teacher` uses it to source its own `.env` — the project's key material (`FUSION_MLX_API_KEY` etc.) lives there, and a bare `fusion-k12 serve` previously inherited the daemon's env snapshot with a stale rotated key: gateway 401 → `/api/health` 503 `backend: down` → probe restart loop every ~5 min. Also from #49: a non-restart-eligible probe failure (`BadPath`/`BadStatus`) now emits its `RestartFailed` alert only on the transition into `Unhealthy` — sustained-unhealthy silence instead of one alert per 2s tick; recovery re-arms it.
- **Secret placeholders in `.env.example` (issue #50):** the gateway key line is acquisition guidance (`obtain-via-gateway-admin-api`), not a fake usable key — the old `fg-admin-key` literal copied straight into real `.env` files produced 401s with a "correct-looking" config. Aligns with `architecture/config-conventions.md` §4. Since config Phase 3 (issue #74) the canonical name is `FUSION_CLIENT_KEY` (supervisor + compose consume only this name; the legacy `FUSION_MLX_API_KEY` alias is resolved by the fusion-core chain).
- **History:** SQLite (`~/.fusion-sv/history.db`, WAL mode), `health_check` + `event` tables, 7-day retention. The retention sweep is wired (issue #37): the daemon tick checks `prune_schedule_sec` (default hourly) and prunes rows older than `history_retention_days` (default 7) from BOTH tables; pruned-row count is logged per sweep and accumulated in `fusion_sv_events_pruned_total`. Failed sweeps also advance the schedule timestamp (no per-tick retry storm — same semantics as the backup schedule).
- **Alert persistence (issue #37):** every alert that survives dedup is persisted to the `event` table (kind, detail, ts, plane, severity) at the `Alerter::alert` chokepoint — native and compose alerts alike (compose services stored unprefixed with `plane="compose"`). The event table carries a `severity` column (`error` = container crash-loop, `info` = recovery/drain/backup, `warn` = the rest); old DBs are migrated idempotently (`ALTER TABLE ... DEFAULT 'warn'`). So the web console's Alerts page and `/api/v1/events` answer "what alerted last week". `fusion_sv_alerts_total` counts emitted alerts.
- **Alerts:** `ServiceDown` (deduped 5min/service), `ServiceBack`, `RestartFailed`, `RestartCapHit` → log + optional webhook.
- **Stop origin traceability (issue #82):** every `down` records WHO issued it, distinctly from crashes the supervisor detects itself. The CLI sends its own pid + argv (`origin: cli pid=123 argv: fusion-sv down`), the HTTP face stamps `http POST /api/v1/down from 127.0.0.1:xxxxx`, bare UDS RPC clients are labeled as origin-unknown. `down <svc>` logs a `manual stop (operator intent)` WARN and writes a `kind=ManualStop` event; stop-all (`down` with no service) additionally logs a loud 5-line banner before the wave and writes `kind=StopAll` (service `*`, severity warn) — post-incident triage reads the origin straight from the event table instead of inferring from timestamp correlation (2026-10-30 22:53 incident). `boot/group` stop waves carry the origin in their RPC log line too. Manual stops still stay down by design (#79-era) — no auto-recovery; use `fusion-sv up` to bring the fleet back.
- **Compose plane (optional):** `docker compose` wrapped behind `ComposeBackend` trait. `up` = sidecar (`--wait`) → native (layer-ordered) → business (`--wait`); `down` = compose `down --remove-orphans` → native reverse. `status` merges native + container rows (tagged by `plane`); `tick` alerts on exited/unhealthy containers (monitored, not crash-restarted — Docker restart policy owns that). Fail-closed on `FUSION_PG_PASSWORD`/`FUSION_CLIENT_KEY`. See `src/compose.rs`.
- **NAS backup (issue #10):** `fusion-sv backup` (CLI or RPC) dumps Postgres (`pg_dumpall` → gzip) and snapshots Qdrant (`storage` tar) to `FUSION_BACKUP_TARGET` (`{target}/fusion-pg-{date}.sql.gz`, `{target}/fusion-qdrant-{date}/`). Scheduled by the daemon tick loop via `backup_schedule_sec` (default daily); retention `backup_retention` (default 7) prunes older sets. **Fail-closed:** `FUSION_BACKUP_TARGET` unset → refuses + `BackupFailed` alert (production safety task never silently skipped). Outcome recorded in history.db as `kind=Backup`. See `src/backup.rs`.
- **Native-plane backup (issue #77):** with `compose.enabled = false` (the default) the backup runner targets the authoritative native brew PostgreSQL (`127.0.0.1:5432`, per `architecture/fusion-db-conventions-1030.md` §1) via local `pg_dumpall` instead of `docker compose exec postgres pg_dumpall` — the old compose-only path silently skipped the dev plane's real database. Binary resolution: `pg_dump_bin` config override → PATH → bare name (spawn failure surfaces fail-closed at run time). `FUSION_PG_USER` sets `-U` when present (omitted otherwise — brew trust auth defaults to the OS user); `FUSION_PG_PASSWORD` feeds `PGPASSWORD` when set. Qdrant on the native plane: the runner probes `docker ps` for a qdrant container and snapshots it if found; absence (no Docker, no container) is an INFO event skip, not an error. Event detail records `plane=native|compose`.
- **Remote shutdown (issue #20):** `fusion-sv shutdown` (CLI or RPC) sends a one-shot signal over the UDS socket. The daemon's main loop selects on `ctrl-c` OR this signal, so either triggers the same graceful path (abort tick loop, return). Idempotent: a second `shutdown` call returns `-32000 shutdown channel unavailable` (the signal can only be sent once). `top` is a client-side command (`fusion-sv top` loops `fusion-sv status` with a 1s clear-screen refresh) — its server RPC arm returns `-32601` with a message directing you to run `fusion-sv top` directly; no server RPC is needed.
- **Prometheus /metrics (issue #22):** the daemon serves a `/metrics` HTTP endpoint (Prometheus text exposition format v0.0.4) on `metrics_addr` (default `127.0.0.1:9100`, localhost-only — no auth, the binding is the security boundary). Set `metrics_addr = ""` (or omit) to disable. Hand-rolled HTTP server (`tokio::net::TcpListener` + `tokio::io`) — no hyper/axum/prometheus crate added. Lock discipline: handler locks core → `metrics::render` (pure function) → releases immediately, same short-lock pattern as RPC; never held across `.await`. Metrics: `fusion_sv_up 1` (daemon alive), `fusion_sv_services_total{plane}` (count by plane), `fusion_sv_service_healthy{service,port,plane}` (1/0), `fusion_sv_service_state{service,port,plane,state}` (1 for current state), `fusion_sv_crash_count{service}` (sliding-window crash count, native only), plus issue #37 counters `fusion_sv_alerts_total` (alerts emitted post-dedup) and `fusion_sv_events_pruned_total` (history rows pruned by retention sweeps). See `src/metrics.rs`.
- **Read-only HTTP status (issue #26):** the same HTTP listener also serves `GET /api/v1/status` — a JSON array mirroring the UDS `status` RPC (`[{name, state, port, plane}]`, wrapped as `{"ok": true, "services": [...]}`). Browser-reachable data source for web ops dashboards; loopback-bound with the metrics listener (the binding is the security boundary). Read-only by design: start/stop/restart stay on the token-authed UDS RPC; unknown paths 404. See `metrics::render_status_json` in `src/metrics.rs`.
- **Web console (issue #25):** the HTTP face grows into a full console surface on the same `:9100` listener (`src/http_server.rs`): `GET /api/v1/history?service=&limit=` (per-service health history from the SQLite store), `GET /api/v1/events?limit=` (global event stream — the alerts data source), `GET /api/v1/logs?service=` (log tail), and `POST /api/v1/{up,down,restart,drain,rollout,backup,shutdown}` — mutations reuse the UDS `dispatch` unchanged, so token semantics are identical (`Authorization: Bearer` / `x-token` header maps to the RPC `token` param). With `web_dir` configured the daemon also serves the built SPA from `web/dist` (`/` → `index.html`, path-traversal rejected, text assets only). The console itself lives in `web/` (React 18 + Vite + `@fusion/web-ui`, dev port 11473): Services page (status table + up/restart/drain/rollout with danger-confirm dialogs, spec S5), Health page (per-service latency chart), Alerts page (event stream). See `web/README.md`.
- **Factory dashboard event ingest (issue #209):** fusion-eval and fusion-cowork push complete `DashboardEventV1` envelopes to `POST http://127.0.0.1:9100/admin/api/dashboard/events` with bearer authentication. Set `FUSION_SV_DASHBOARD_TOKEN` to protect only dashboard ingestion and `GET /admin/api/stream/dashboard`; this does not enable authentication for UDS or orchestration routes. When the scoped variable is unset or blank, dashboard routes fall back to `FUSION_SV_TOKEN` for backward compatibility; nonblank values are trimmed before use. Accepted `eval.verdict` (`source: "fusion-eval"`, payload `adapter_id`, `pass_rate`, `waste`, `p95_ms`) and `quote.calibration` (`source: "cowork"`, payload `p80_anchor`, `complexity.{low,mid,high}`, `kv_discount`) are rebroadcast unchanged on `GET /admin/api/stream/dashboard`. `lease.state` remains supervisor-owned. Wrong schema/source/event types, invalid timestamps, and missing or out-of-range metrics return 400 without emitting. Envelopes are live-only and are not replayed after restart; producers retain their latest-event REST surfaces for recovery. Live producer wiring and the shell/gateway stream test are deployment acceptance, separate from this endpoint's merge.
- **Alert ingest (issue #139):** `POST /api/v1/alerts/ingest` accepts external alert producers (e.g. fusion-ops VPS health probes via `FUSION_OPS_ALERT_WEBHOOK`). Body: `{"source":"fusion-ops","kind":"fail","severity":"error","detail":"...","dedup_key":"optional"}` — `source`/`kind` required, `severity` clamped to `info|warn|error` (default `warn`), non-string `detail` is JSON-serialized. Token semantics match other mutations (`Authorization: Bearer` / `x-token`); invalid or missing token → 401 and no event recorded. Accepted alerts land in the history.db event stream with `plane="external"` (visible in `GET /api/v1/events` and `fusion-sv top`) and are re-emitted through the configured `alert_url` webhook (fire-and-forget, no double event record). Optional `dedup_key`: identical keys within `alert_dedup_sec` (default 300s) return `{"ok":true,"deduped":true}` without recording; no key = every POST records. In-memory dedup cursor only — a daemon restart re-opens the window. See `src/ingest.rs`.

- **Login-latency tripwire (issue #12):** automates the MANUAL tripwire from `~/actions-runner/RUNNERS.md` (fusion#8 login-outage postmortem: GitHub Actions self-hosted runners + fusion-mlx-server co-tenancy pushed gateway `:11432` auth latency to 16-18s). A resident loop (spawned by the daemon, detached from the core lock — same pattern as the backup task) checks CI-runner activity every `tripwire_window_sec` via `pgrep -f tripwire_ci_process` (default `Runner.Listener`); idle windows skip probing entirely (one INFO log per idle/active transition). During activity windows it measures time-to-response of `tripwire_gateway_url` (default `http://127.0.0.1:11432/healthz`) and `tripwire_identity_url` (default `http://127.0.0.1:11470/healthz`, answers 401 unauthenticated — the response still measures the auth-chain front door) with a `tripwire_timeout_ms` (default 5000) cap. A probe error counts as a breach. Breach = either endpoint above `tripwire_threshold_ms` (default 2000); `tripwire_consecutive` (default 3) consecutive breaches fire ONE `LoginLatencyBreach` alert through the standard alert channel (webhook `alert_url` + event table, service `login-tripwire`, severity warn) — the alert is episode-latched, so a sustained breach alerts once until a clean sample closes the episode. Every probed sample lands in the history.db `tripwire_sample` table (`ts, gateway_ms, identity_ms, ci_active, breach`; NULL latency = probe error) for postmortem latency graphs; retention sweeps prune it with the other history tables. `fusion-sv tripwire` runs the same loop standalone (no daemon lock, no supervision tick) for drills and launchd/cron-hosted operation. See `src/tripwire.rs`.

## Config

Optional `~/.fusion-sv/config.toml` (all fields have defaults). Override the path with `FUSION_SV_CONFIG`. Config-path resolution (issue #136): when `FUSION_SV_CONFIG` is unset and the default path does not exist but the deploy-convention path `/opt/fusion-sv/config.toml` does, the CLI adopts the deploy config (same file the systemd daemon reads); when both exist a WARN names both paths so silent divergence (different retention/schedule between one-shot CLI and daemon) is attributable. Always set `FUSION_SV_CONFIG` explicitly for one-shot CLI runs against a daemon launched with a custom config:

```toml
socket_path = "/tmp/fusion-sv.sock"
db_path = "~/.fusion-sv/history.db"
poll_healthy_sec = 15
poll_unhealthy_sec = 2
max_concurrent_start = 4
start_timeout_sec = 30
start_free_mem_floor_pct = 0   # issue #236: refuse new starts below this % free memory (0 = off)
restart_window_sec = 300
restart_max = 5
backoff_max_sec = 30
alert_url = ""        # empty = log only
alert_dedup_sec = 300
registry_path = "architecture/port-registry.yaml"
# issue #145: systemd-managed services (VPS deploys where systemd owns the
# lifecycle). Declared services are started/stopped via `systemctl` instead of
# start.sh — start.sh pidfiles cannot control systemd-spawned processes, so a
# plain restart there fakes a stop and then aborts on port-occupied.
# Leave unset on hosts where start.sh owns the lifecycle (e.g. the Mac).
[systemd_units]
# "fusion-identity" = "fusion-identity.service"
# Prerequisite: the daemon user must be allowed to run `systemctl start/stop`
# on the declared units. If the daemon does not run as root, grant it via a
# polkit rule, e.g. /etc/polkit-1/rules.d/50-fusion-sv.rules:
#   polkit.addRule(function(action, subject) {
#       if (subject.user == "ops" &&
#           action.id == "org.freedesktop.systemd1.manage-units") {
#           var allowed = ["fusion-identity.service" /*, ... */];
#           if (allowed.indexOf(action.lookup("unit")) >= 0) {
#               return polkit.Result.YES;
#           }
#       }
#   });
# Without it, systemctl fails with "Interactive authentication required" and
# restart falls back to the port-occupied abort (fail-visible, not a fake stop).
metrics_addr = "127.0.0.1:9100"   # Prometheus /metrics (issue #22) + /api/v1/* face + web console (issue #25); "" = disable all
web_dir = "~/fusion/fusion-supervisor/web/dist"  # optional: serve the built web console from the same listener; "" = off
auto_up_on_start = true            # issue #29/#62: daemon boot runs up_boot_set once — T0 (fixed core) + pin=auto services (probe-skips already-healthy); host-reboot self-healing when the daemon itself is launched at boot. Default false. BEHAVIOR CHANGE in #62: was up_all (everything).

# Compose plane orchestration (disabled by default — native-only)
[compose]
enabled = false                    # set true to orchestrate container planes too
sidecar_file = "docker-compose.sidecar.yml"
business_file = "docker-compose.business.yml"
env_file = ".env"                  # fail-closed: needs FUSION_PG_PASSWORD + FUSION_CLIENT_KEY

# NAS backup (issue #10) — fail-closed if FUSION_BACKUP_TARGET unset
backup_schedule_sec = 86400        # daemon tick checks; 0 = first run always due. Default daily.
backup_retention = 7               # keep newest N pg+qdrant backup sets, prune older (issue #10)
dump_timeout_sec = 1800            # issue #192: hard timeout for the dump child process group; 0 = off

# native-plane backup (issue #77) — used when compose.enabled = false
# pg_dump_bin = "/opt/homebrew/opt/postgresql@15/bin/pg_dumpall"  # default: resolve "pg_dumpall" from PATH
native_pg_host = "127.0.0.1"       # native brew PostgreSQL (authoritative dev instance)
native_pg_port = 5432

# daemon PATH augmentation (issue #80) — launchd PATH lacks Homebrew bin,
# node-based start.sh scripts fail under daemon launch. Appended (missing
# entries only) to the daemon's own PATH at start; children inherit. "" = off.
native_extra_path = "/opt/homebrew/bin:/usr/local/bin"

# history.db retention (issue #37) — sweep prunes health_check/event rows older than N days
history_retention_days = 7
prune_schedule_sec = 3600          # how often the sweep runs

# Login-latency tripwire (issue #12) — gateway/identity latency guard during CI-runner
# activity windows (policy: ~/actions-runner/RUNNERS.md, fusion#8 postmortem). Samples land
# in history.db tripwire_sample; a breach episode fires ONE LoginLatencyBreach alert.
tripwire_enabled = true            # resident daemon loop; false = off
tripwire_window_sec = 30           # probe cadence + CI-activity re-check cadence
tripwire_threshold_ms = 2000       # breach = endpoint above this (strictly greater)
tripwire_consecutive = 3           # consecutive breaching samples per alert episode
tripwire_timeout_ms = 5000         # per-probe timeout; a probe error counts as a breach
tripwire_gateway_url = "http://127.0.0.1:11432/healthz"
tripwire_identity_url = "http://127.0.0.1:11470/healthz"   # 401 unauth — response time is what matters
tripwire_ci_process = "Runner.Listener"                    # pgrep -f pattern; no match = idle, no probing

# Daemon log rotation (issue #168) — size-based copy-truncate, checked every tick.
# The launchd StandardOutPath file (logs/daemon.launchd.log) grows unbounded:
# launchd holds the fd, so rotation is copy-to-.N + truncate-in-place (rename
# would leave launchd writing into the rotated inode). Relative paths resolve
# against FUSION_ROOT (fallback CWD); `~` is expanded. 0 = disabled.
log_rotate_max_mb = 100            # rotate when a file exceeds this size in MB
log_rotate_keep = 3                # keep <file>.1 .. <file>.N backup snapshots
# log_rotate_paths = [             # defaults cover both launchd redirect targets
#   "fusion-supervisor/logs/daemon.launchd.log",
#   "fusion-supervisor/logs/daemon.launchd.err.log",
# ]

# Scheduled jobs (issue #137) — one-shot binaries on a supervisor-driven schedule.
# Exactly one of daily_at (local HH:MM) / every_sec per entry; validation is
# fail-closed (bad job config refuses daemon start). Cursor persists in the
# meta table (job_last:<name>) so a daemon reload never re-fires a job.
# stdout/stderr append to ~/.fusion-sv/logs/job-<name>.log; env overlay from
# ~/.fusion-sv/env/<name>.env; outcome recorded as a `Job` event (success=info,
# failure=error + JobFailed escalation alert). Timeout kills at timeout_sec.
[[jobs]]
name = "fusion-ops-retention"
bin = "fusion-ops/fusion-ops-job"  # contains '/' → resolved relative to FUSION_ROOT
args = ["-job=retention"]
daily_at = "03:30"
timeout_sec = 900

[[jobs]]
name = "fusion-ops-cluster"
bin = "fusion-ops/fusion-ops-job"
args = ["-job=cluster"]
every_sec = 3600
```

(The `fusion-ops` entries above are examples only — since issue #140 / fusion-ops#5 the API server and its jobs run on the VPS under systemd; the Mac-side service registration was removed and no longer appears in `fusion-sv status`.)

Every field is optional in the file — write only the keys you want to override (all have serde defaults since v0.1.1; partial configs used to fail with `missing field socket_path`).

Optional auth: set `FUSION_SV_TOKEN` env on daemon to protect UDS and HTTP orchestration operations; CLI/clients pass `params.token`. `FUSION_SV_DASHBOARD_TOKEN` independently protects dashboard ingestion and dashboard SSE without enabling orchestration authentication. If the scoped token is unset, those two dashboard routes use `FUSION_SV_TOKEN`; setting only the global token preserves the previous behavior.

Socket path override: `FUSION_SV_SOCKET` env wins over `socket_path` (issue #199) — applies to both the daemon bind and one-shot CLI clients.

## Memory lease runtime (issue #199)

Unified-memory mutual exclusion for Apple Silicon (protocol v1.0.0, source: `factory-research/docs/factory-archi.md`). Disabled by default; enable with:

```toml
[lease]
enabled = true
soft_pct = 20              # YELLOW: free memory below 20% denies NEW sandbox leases
hard_pct = 12              # RED: breaker opens + all sandbox leases revoked
heartbeat_interval_ms = 10000
drain_timeout_ms = 15000
factory_inference_mb = 65536   # FACTORY_MODE: inference role cap
factory_sandbox_mb = 32768     # FACTORY_MODE: sandbox role cap (concurrent allowed)
training_mb = 98304            # TRAINING_MODE: trainer exclusive cap
budget_over_streak = 2         # metal > 105% of granted for N consecutive renews → revoke
```

LeaseManager state machine (GRANTED/EXPIRED/REVOKED) with a global monotonic fencing token per grant; holders verify the token before allocating large Metal blocks (zombie-allocation guard). Modes: `FACTORY_MODE` (inference + sandbox), `TRAINING_MODE` (trainer only — entering it revokes factory leases and returns `QUEUED_DRAINING` until they drain). TTL reaper + watermark monitor run in the daemon tick (macOS unified-memory sampler: free+inactive+purgeable via `host_statistics64`).

UDS JSON-RPC face (same socket, JSON-RPC 2.0 per line):

| Method | Params | Result |
|---|---|---|
| `lease.acquire` | `holder_id, role(trainer\|inference\|sandbox), requested_mode, memory_budget_mb, ttl_ms, priority` | `status GRANTED/QUEUED_DRAINING/DENIED` + `lease_id, fencing_token, granted_budget_mb, expires_at_ms, heartbeat_interval_ms` |
| `lease.renew` | `lease_id, fencing_token, actual_rss_mb, actual_metal_mb` | `status RENEWED/REJECTED` (+`reason`, `expires_at_ms`) |
| `lease.release` | `lease_id, fencing_token` | `{"status":"RELEASED"}` |
| `lease.state` | — | mode/tier/breaker + all lease records |
| `lease.revoke` | `lease_id` | `{"status":"REVOKED", lease_id, holder_id}` — operator force-revoke (issue #202) |

CLI control plane (issue #202) — same socket, human-facing:

```bash
fusion-sv lease acquire <holder> --gb 8 --ttl 600000 [--role trainer] [--mode TRAINING_MODE] [--priority 10]
fusion-sv lease list          # mode/tier/breaker + all lease records
fusion-sv lease revoke <lease_id>   # force-revoke; drain window applies, holder sees REVOKED via lease.state
```

HTTP mirror (issue #202, for fusion-core `MemoryLeaseClient` reuse): `POST /api/v1/lease/{acquire,renew,release,revoke,state}` map to the same dispatch (token rules identical to other mutations). Lease lifecycle transitions (grant/release/operator-revoke) are recorded as `kind=Lease` rows in the history.db event table (issue #202 persistence).

Fail-closed semantics: stale fencing token / unknown / expired lease → `REJECTED`; revocation is learned by holders via `lease.state` polling and the `LeaseRevoked` alert (webhook push when `alert_url` is configured); a holder that cannot reach the UDS socket must unload its weights and exit — no lease, no allocation. Watermark tiers: YELLOW denies new sandbox leases, RED opens the tier-keyed breaker (denies all grants) and revokes sandbox leases (lowest priority first). Budget enforcement: `actual_metal_mb` above 105% of the granted budget for `budget_over_streak` consecutive renews revokes the lease (`BUDGET_EXCEEDED`, P0 leak signal).

## Deploy_id drift probe (issue #200)

Stale-build detection per supervised service (office-api 2026-12-14 incident: both prod instances served an old build and nothing noticed because `/healthz` version never changes). Services that stamp `deploy_id` (short SHA or the literal `dev`) on their health endpoint can be pinned:

```toml
[deploy_drift]
enabled = true

[deploy_drift.services.fusion-office-api]
expected = "abc1234"             # literal, or:
# stamp_file = "/opt/fusion-sv/office-api.deploy"   # file updated at deploy time
```

Exactly one of `expected` / `stamp_file` per service (validated fail-closed — bad config refuses daemon start, same semantics as jobs). The daemon tick fetches each configured service's health endpoint (the probe_map HTTP path + port, `no_proxy`, 2s cap — fetches run outside the core lock, same discipline as pending execs) and compares the `deploy_id` JSON field. Drift fires a `DeployIdDrift` alert + history.db event once per episode (edge-latched until the observed id matches again, recovery logs `DeployIdMatch`); fetch failure or a missing `deploy_id` field is skip-silent (reachability is the health probe's job). Services whose probe spec is not HTTP (TCP/UDS/PidFile) are skipped with a debug line.

## Shell-ecosystem takeover (issue #29)

Four shell module services are supervised with custom start commands + registration env (the 2026-10-24 incident: a host reboot silently killed them and the shell sidebar lost every product entry):

| Service | Port | Start command | Required env (injected, fail-closed) |
|---|---|---|---|
| fusion-cowork-web | 11461 | `fusion-cowork web serve --port 11461` (daemonized w/ pidfile) | `FUSION_SHELL_GATEWAY_URL`, `FUSION_ADMIN_KEY` |
| fusion-trainer-bridge | 8790 | `fusion-trainer/scripts/trainer-bridge.sh start` | `FUSION_TRAINER_BRIDGE_KEY` |
| fusion-plugins-ecosystem-console | 8795 | `fusion-plugin-console --port 8795` (daemonized w/ pidfile) | `FUSION_GATEWAY_BASE_URL`, `FUSION_ADMIN_KEY` |
| fusion-agent-studio | 11442 | `start.sh start` (default path) | — |

Env resolution: process env → `.env` (compose `env_file`) → fallback. `FUSION_ADMIN_KEY` (issue #54: renamed from `FUSION_GATEWAY_ADMIN_KEY` per env conventions Phase 2.2) falls back to read-only `web_shell.admin_key` from `fusion-gateway/config.yaml` (same pattern as trainer-bridge.sh); `FUSION_GATEWAY_BASE_URL` (issue #54: renamed from `FUSION_SHELL_GATEWAY_URL`) falls back to `http://127.0.0.1:11432`. `fusion-cowork`'s shell registry still reads the old URL name during the upstream transition window, so `fusion-cowork-web` keeps `FUSION_SHELL_GATEWAY_URL` + `FUSION_ADMIN_KEY`; the plugins console (v0.4.7) reads the new names only. `FUSION_TRAINER_BRIDGE_KEY` has no fallback — put it in `.env` (git-ignored). Gateway is Core layer, modules are App layer, so `up_all` brings up the gateway before the modules register against it.

## Boot tiering + desktop tray (issue #62)

Implements `architecture/fusion-supervisor-app-tiering-prd-1029.md`: services split into boot tiers so a host reboot brings up only what matters, plus an egui floating panel for fleet control.

**Tiers** (annotated as `boot: {tier, pin}` per service in `architecture/port-registry.yaml` — 88 entries):

- **T0 core** (10): mlx, gateway, memory, speech, identity, model-hub, rag, trainer, cowork, supervisor-adjacent core — always started at boot, cannot be skipped without a `manual` pin.
- **T1 platform** (~20): everyday work services — started at boot only when pinned `auto` (per-user override, stored in `~/.fusion-sv/history.db` table `boot_pin`), otherwise on-demand.
- **T2 app/domain** (rest): never started at boot; started on demand (tray / web console / CLI).

The boot set = T0 ∪ {pinned=auto}. `auto_up_on_start = true` in `~/.fusion-sv/config.toml` now runs **`up_boot_set`** (T0 + pins) instead of `up_all` — **behavior change**: previously every managed service was dragged up on daemon boot; now host-reboot recovery only restores the core + your pinned platform services, cutting boot memory footprint and start churn. `fusion-sv up` with no argument still means all services.

HTTP face additions (same token rules as other mutations):

- `GET /api/v1/boot` — one row per service: `{name, tier, pinned, state, port}` (single endpoint; the tray polls only this — it carries tier+pin+state, superset of `/api/v1/status`).
- `POST /api/v1/boot/pin` `{"service": "...", "mode": "auto"|"manual"|"clear"}` — per-user boot override; survives daemon restart (SQLite).
- `POST /api/v1/boot/group` `{"group": "T0"|"T1"|"T2", "action": "up"|"down"}` — tier-level bulk ops.

### Desktop tray (`fusion-tray`)

```bash
cargo build --release --workspace   # binary: target/release/fusion-tray
./target/release/fusion-tray        # no config needed; env overrides below
```

A 14px dot docked at the right screen edge (vertical center): green = all T0 healthy, yellow = T0 degraded, red = T0 down, gray = daemon unreachable. **Drag the dot anywhere** (press and hold; the window follows the pointer frame-by-frame) — on release it snaps to the nearest screen edge when within 20px and the position is persisted to `~/.fusion-sv/tray.json` and restored on next launch (out-of-range saved positions are clamped back on-screen, e.g. after a resolution change; a corrupt file falls back to the default position). Click → fan menu opening **away from the nearest screen edge** (dot on the right edge opens leftward, left edge opens rightward, top edge opens downward, bottom edge opens upward; nearest edge wins, horizontal on ties). The semicircle is always drawn as three tier sectors ordered from the expansion direction's leading side: top = CORE, middle = PLATFORM, bottom = APP for a leftward fan (mirrored for the other three directions) — 3 tier sectors with per-tier aggregate color and per-tier service dots → click a sector → service list (placed on the side of the dot with room, clamped on-screen; running-first sort, realtime search, per-service start/stop/pin, right-click restart/drain/rollout; CORE stop needs confirm). Each window-geometry change logs one `窗口几何已应用` line (state, chosen direction, dot and window position) so expansion direction is debuggable from `~/.fusion-sv/logs/tray.log` without screenshots. **Every tier has both one-click up and one-click stop** (`POST /api/v1/boot/group`; group stop is destructive and confirms first). ESC walks back list → fan → dot. Destructive ops (restart/drain/rollout/group-down/all-stop) confirm first.

When the daemon is unreachable the dot turns gray and the panel shows a "daemon 未运行" notice with one-click self-heal (`fusion-sv up`); no white screen. Unreachable is decided by a two-step probe: `GET /api/v1/boot` first, then `GET /health` (lock-free handler) as a busy-vs-dead discriminator — a timed-out `/boot` with a live `/health` keeps the current view and logs "daemon 忙" instead of flashing the unreachable notice (batch group ops hold the core mutex for seconds). Env: `FUSION_SV_BASE` (default `http://127.0.0.1:9100`), `FUSION_SV_TOKEN`, `FUSION_TRAY_THEME` (`dark`/`light`, default follows system appearance). Poll cadence: 5s panel open / 30s dot / 60s unreachable.

**Resident-process robustness + memory** (PRD audit hardening):

- **CJK font subset**: the tray embeds `tray/assets/cjk-subset.ttf` (~132KB, `include_bytes!` + `FontData::from_static`, zero-copy) instead of reading the 22.4MB system Hiragino Sans GB at runtime — the full font used to stay resident as 3 malloc copies (~70MB) plus glyph caches, pushing RSS to ~180MB. After subsetting: RSS ~100MB (GPU/GL baseline included), `MALLOC_LARGE` 69MB → 2MB. After adding new Chinese text run `bash tray/gen_font_subset.sh && cargo test -p fusion-tray`; `font_tests::test_subset_font_covers_source_charset` (ttf-parser) fails the build if the subset drifts from the source charset.
- **Panic isolation**: poller and worker threads wrap each iteration in `catch_unwind` (a panic logs ERROR and continues instead of killing the tray); the daemon tick loop spawns each round in an inner task so a `tick_all` panic cannot silently stop supervision while RPC/HTTP stay alive. All tray mutexes use poison-recovery locks (`.lock().unwrap_or_else(|p| p.into_inner())`) so a panicked thread cannot cascade.
- **Manual test checklist** (`tray/TESTING.md`, issue #76): the visual/interaction layer the unit tests cannot reach (dot color mapping, breathing, drag+snap, fan direction, optimistic toggles, pin semantics, confirm flows, daemon-down self-heal, single-instance guard, LaunchAgent login). Re-run relevant sections after any winit/egui upgrade or geometry refactor.
- **Transparent dot window**: the L1 dot window overrides `eframe::App::clear_color` to fully transparent (eframe's default `rgba(12,12,12,180)` painted a gray square behind the half-circle dot); fan/list/unreachable states keep their opaque panel backgrounds.
- **Single instance**: `main()` acquires a std-only UDS lock socket (`~/.fusion-sv/tray.lock`) before launching the GUI. A second launch detects the live first instance (connect probe) and exits with a log line; a stale socket file left by a crashed run is removed and re-bound. If the lock cannot be acquired at all the process refuses to start — never two floating dots. Note the stop boundary: group stop only reaches services the supervisor itself started — processes launched by their own LaunchAgents (KeepAlive restarts them anyway) or manual `nohup` are outside its reach. A launchd-managed service never writes the pidfile its `start.sh` reads, so `start.sh stop` prints "not running" and exits 0: the supervisor counts it as stopped, then flips it back to Healthy on the next probe. As of 2026-10-30, `fusion-comfyui` (was `com.fusion-comfyui.server`) and `fusion-gupiao` (was `com.fusion.gupiao`) were migrated off launchd to supervisor ownership — plists moved to `~/.fusion-sv/launchagents-disabled-20261030/`, services now started via `bash <repo>/start.sh start` (writes `.run/comfyui.pid` / `~/.fusion-gupiao/run.pid`), so `fusion-sv down <svc>`, the tray and group-stop all really stop them. gupiao's scheduler autostarts from its own config default (`FUSION_GUPIAO_SCHEDULER_AUTOSTART=1`). Known gap (closed v0.1.28): the old plist's `caffeinate -i` idle-sleep guard was lost in the migration. The supervisor now restores it as an interim escort: after a successful `start`/`restart` of `fusion-gupiao` it spawns a detached `caffeinate -i -w <service pid>` (`start_map::caffeinate_pidfile` table), which holds the `PreventUserIdleSystemSleep` assertion for the service's lifetime and releases it automatically when the service exits or is stopped — the 01:00 `daily_suggest` long scan is safe again, no manual command needed. Upstream fix (gupiao `start.sh` caffeinate option) tracked in fusion-gupiao#6; once it ships, the supervisor escort table entry can be dropped. To restore launchd ownership, `fusion-sv down <svc>` first, then move the plist back and `launchctl bootstrap gui/$UID <plist>`.

### LaunchAgent (log in → daemon + tray resident)

Two agents give full reboot self-healing: the daemon starts with its production env and `auto_up_on_start = true` brings up the boot set, then the tray connects to it.

```bash
# daemon agent (restored from ~/.fusion-sv/launchagents-backup-20261029/, carries prod env secrets, 600 perms)
cp ~/.fusion-sv/launchagents-backup-20261029/com.fusion.supervisor.plist ~/Library/LaunchAgents/
chmod 600 ~/Library/LaunchAgents/com.fusion.supervisor.plist
# tray agent (no secrets; generate from template)
sed "s|__FUSION_SUPERVISOR_DIR__|$(pwd)|" scripts/com.fusion.tray.plist.template \
    > ~/Library/LaunchAgents/com.fusion.tray.plist
launchctl load ~/Library/LaunchAgents/com.fusion.supervisor.plist
launchctl load ~/Library/LaunchAgents/com.fusion.tray.plist
```

## Boundary with existing supervisors

- **fusion-gateway** stays the inference routing entry. Its `auto_start` only starts fusion-mlx; supervisor manages all managed services (including mlx). Double-start avoided: supervisor probes first, skips if already healthy. (Boundary tracked in fusion-gateway issue.)
- **fusion-studio/Scripts/start.sh** → legacy. Supervisor uses registry truth, does not inherit the script's stale values. (Studio migration tracked in fusion-studio issue.)
- **fusion-cli** `service`/`rag`/`doc` start/stop remain for interactive convenience; supervisor is authoritative. (Optional thin `fusion net` subcommand tracked in fusion-cli issue, v1.1.)

## Test

```bash
cargo test --workspace --all-targets   # 227 test fns (unit + 13 integration files + tray)
cargo clippy --all-targets -- -D warnings
cargo fmt --all --check
```

## Acceptance (v1)

- [x] `cargo build --release` → `fusion-sv`, 0 warnings (clippy -D warnings)
- [x] `cargo test` layer 1+2 all pass (49 tests)
- [ ] `fusion-sv daemon` then `fusion-sv status` lists all managed services (real registry)
- [ ] `fusion-sv up` starts core (mlx+gateway), skips already-running (no double-start)
- [ ] Manually kill a non-core service → recovers within 30s, history recorded
- [ ] Kill same service 5x → `Failed` state, stops restart, `RestartCapHit` alert
- [ ] `fusion-sv down` reverse-order stop, confirms `Stopped`
- [ ] Probe path error (404) → no restart (anti-storm), alert only
- [ ] `fusion-sv top` readable live table, per-service log files
- [x] Process data cleaned after testing, only final binary + logs kept
- [x] README generated (this file)

## Non-goals (v1)

Cross-node Prometheus aggregation (v2), cross-node cluster orchestration, rewriting start.sh, launchd self-guard (v1.1), config hot-reload, multi-user. (Web console shipped anyway — see `web/`.)

## Container Multi-Node Deploy

Containerized multi-node commercial-deployment topology — extends
`architecture/fusion-deploy-container-multinode-0901.md`. Layered Docker
Compose: base cluster plane (`fusion-multi-nodes/docker-compose.yml`, network
pin #58 landed) + business-plane overlay (`docker-compose.business.yml` here).
Merge: `docker compose -f docker-compose.yml -f ../fusion-supervisor/docker-compose.business.yml up -d`.

**What's containerized:** cluster plane (Master + Agent) + HTTP business plane
(model-hub, cowork now; gateway/rag/artifacts/code/doc gated on upstream
Dockerfile PRs). **What stays bare-metal:** MLX (`localhost:11434`, Metal /
unified memory), UDS guardian plane (memory/speech — UDS doesn't cross the
container boundary).

### Prerequisites

1. MLX running bare-metal: `~/claude-home/fusion-mlx/start.sh start`
2. Cluster token + MLX API key exported inline (the base compose is fail-closed
   `${FUSION_CLUSTER_TOKEN:?}` / `${FUSION_MLX_API_KEY:?}` — no `.env` is
   created in `fusion-multi-nodes`):
   ```bash
   export FUSION_CLUSTER_TOKEN=$(openssl rand -hex 16)
   export FUSION_MLX_API_KEY=fg-admin-key   # matches fusion-mlx api_key
   ```
3. Smoke model cached: `mlx-community-Llama-3.2-1B-Instruct-4bit`
   (download via `HF_MIRROR=https://hf-mirror.com` if missing), available in MLX.
4. Docker Desktop running (v29.4+).
5. Stop any bare-metal `fusion-multi-node` master first (it holds port 11452):
   `cd fusion-multi-nodes `cd fusion-multi-node && bash start.sh stop``cd fusion-multi-node && bash start.sh stop` bash start.sh stop`.

### Build the smoke images

The overlay Dockerfiles COPY monorepo-root-relative paths (requirements.lock,
`fusion-core/`, `fusion-cowork/`), so the build context must be the monorepo
root — but that is 200G+ with no root `.dockerignore`, making a root-context
build infeasible. The harness stages a lean build context instead:

```bash
bash scripts/prepare-build-ctx.sh   # idempotent: populates .build-ctx/ (git-ignored)
```

Then the harness builds `fusion-cowork:smoke` (real upstream Dockerfile) and
`fusion-model-hub:smoke` (scoped wrapper `scripts/Dockerfile.model-hub-smoke`
that installs model-hub's own pyproject deps instead of the full monorepo
lock — see upstream issue dahai80/fusion-models-hub#52).

### Run smoke validation

The multi-node smoke harness (`scripts/smoke-container-multinode.sh`) was
**removed** in PR #24 — it depended on `fusion-multi-nodes/docker-compose.yml`,
which is no longer tested on the local single-machine deployment. The
sidecar-plane smoke (`bash scripts/smoke-sidecar.sh` + unit-only
`bash scripts/smoke-sidecar.test.sh`) remains the validated path.

### Bring up topology without smoke

```bash
cd fusion-multi-node
docker compose -f docker-compose.yml -f ../fusion-supervisor/docker-compose.business.yml up -d
```

Teardown: `docker compose -f docker-compose.yml -f ../fusion-supervisor/docker-compose.business.yml down --remove-orphans`

### Cleanup (process data)

Smoke harness auto-teardowns via `trap` — no persistent test data is kept,
only the `/tmp/fusion-smoke.*/smoke.log` run log remains (per CLAUDE.md:
keep only final output + logs). The `fusion-cluster` Docker network may
persist (harmless, reused across runs). For manual teardown + cert cleanup
(mTLS path): `docker compose ... down` + `rm -rf fusion-multi-nodes/tls/`.

## Production Sidecar (Traefik + Redis + Postgres + Qdrant)

Implements `architecture/fusion-deploy-0902.md` §1.1 — the OrbStack sidecar
middleware/data layer for the 10-person Phase 2 production deployment. The
native core (MLX + fusion-gateway, Metal/VRAM) stays on the host; sidecar runs
the reverse proxy, queue/lock/rate-limit store, relational metadata, and vector
DB in containers.

| Service | Image | Host port | Role |
| --- | --- | --- | --- |
| traefik | traefik:v3.1 | 80/443/8080 | TLS, domain routing, CORS, routes to native gateway + containerized apps |
| redis | redis:7-alpine | 6379 | quota/lock/rate-limit tokens (gateway `budget.go`, identity concurrency) |
| postgres | postgres:16-alpine | 5432 | shared relational DB (cowork/identity/rag/modelhub — one instance, per-app DBs) |
| qdrant | qdrant/qdrant:v1.12.4 | 6333/6334 | fusion-rag vector DB, tenant-prefix isolation |

Ports respect `architecture/port-registry.yaml` — sidecar middleware uses the
reserved standard ports, none collide with the fusion service ports (11xxx).

### One-command bring-up

```bash
cd fusion-supervisor
cp .env.example .env          # fill FUSION_PG_PASSWORD + FUSION_CLIENT_KEY (required)
bash scripts/prepare-build-ctx.sh   # stage lean build context for business images
docker compose -f docker-compose.sidecar.yml -f docker-compose.business.yml up -d
```

This brings up traefik + redis + postgres + qdrant + model-hub + cowork, all
healthy. The business overlay (`docker-compose.business.yml`) depends on the
sidecar services (redis/postgres healthy) and connects via shared
`DATABASE_URL`/`REDIS_URL` — no self-hosted Postgres per app (consolidates the
dev-only cowork postgres). The native MLX/gateway attach via
`host.docker.internal:11434` / `:11432`.

### Postgres multi-DB init

The single PG instance creates one DB per app at first boot
(`POSTGRES_MULTIPLE_DATABASES=cowork,identity,rag,modelhub`), via
`scripts/pg-init-multiple-db.sh`. Each app connects by DB name; RLS / per-tenant
isolation remains each app's responsibility.

### Traefik routing

Docker labels on each business service register Traefik routers (TLS on the
`websecure` entrypoint). A static dynamic config (`traefik/dynamic.yml`) routes
`/v1` + `/api/gateway` to the **native** fusion-gateway at
`host.docker.internal:11432`. API-key → tenant resolution stays in
fusion-identity (upstream) — Traefik forwards the key; the gateway stamps
`X-Fusion-Tenant` and rejects invalid keys (auth source-of-truth not duplicated
in compose).

### Sidecar smoke validation

```bash
bash scripts/smoke-sidecar.test.sh      # unit (no Docker): compose presence + guards
bash scripts/smoke-sidecar.sh           # live: 5-step sidecar bring-up + overlay merge
```

Live smoke (design §1.1): precheck → sidecar up → PG multi-DB check → business
overlay on shared PG/Redis → Traefik router table. Pass banner = `SMOKE PASS`.
Auto-teardown via `trap`. Log: `/tmp/fusion-smoke-sidecar.*/smoke.log`.

### Teardown

```bash
docker compose -f docker-compose.sidecar.yml -f docker-compose.business.yml down --remove-orphans
```

Volumes (`pg_data`, `qdrant_data`, `redis_data`, `traefik_letsencrypt`)
persist across `down` unless `-v` is passed. Nightly backup of PG/Qdrant to
shared NAS is an ops task (§5.4) — `FUSION_BACKUP_TARGET` documented in
`.env.example`.

