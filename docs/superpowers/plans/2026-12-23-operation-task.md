# Operation Task Subsystem Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make every mutating supervisor operation (rollout, backup) a DB-persisted task with current-step reporting, a rollback chain, per-resource mutual exclusion, and startup reconciliation of stuck states.

**Architecture:** New `src/task.rs` module defines the `OperationTask` model and a `TaskRegistry` (in-memory subtask graph + cancel handles, DB row per task). Existing `SupervisorCore::rollout` and `spawn_backup_task` are refactored into subtask sequences executed by a single `run_task` executor. CLI gains `task list` / `task status <id>` / `task cancel <id>` over the existing JSON-RPC UDS channel. No new dependencies.

**Tech Stack:** Rust 2024, rusqlite 0.32 (bundled, WAL), tokio, clap 4 derive, anyhow, tracing.

**Spec:** Borrowed model from `insight/2026-12-23-1panel-architecture-analysis.md` §2.1/§2.2 (1Panel `agent/app/task/task.go`, `app_operation_status.go`), adapted to fusion-supervisor's process model.

## Global Constraints

- Binary stays `fusion-sv`; all CLI/RPC/DB strings English-only (global repo constraint)
- Error handling: anyhow only, no new error framework (house style, `src/backup.rs` precedent)
- Never hold `Arc<Mutex<SupervisorCore>>` across `.await` sleep points (documented rule, `src/main.rs:300-302`)
- DB schema changes follow the existing pattern: `CREATE TABLE IF NOT EXISTS` in the open batch plus idempotent `ALTER TABLE` helpers that swallow duplicate-column errors (`src/store.rs:78-116,401-437`)
- Every comment anchored to a tracked issue number ("issue #TODO: ...") per house convention — executor replaces TODO with the filed issue number at task start
- Background work through the existing panic-isolated spawn patterns; no bare `tokio::spawn` outside established seams
- Tests: inline `#[cfg(test)]` for units + `tests/test_task_*.rs` integration files using `tempfile::TempDir` and env overrides, named `test_task_<behavior>` (issue-number prefix once assigned)
- No behavior change to commands not named in this plan

## Review Focus

- Stuck-state reconciliation correctness: a task row left `executing` after a daemon crash must become `failed` with a reason — never re-marked `success`; test in Task 6
- Per-resource exclusion must hold across the async boundary (the row-check, not a memory flag, is the lock); test in Task 4
- Cancellation must reach subtasks between steps and roll back completed steps; test in Task 5
- Rollback chain ordering: LIFO of *completed* steps only; a failing rollback must not abort remaining rollbacks; test in Task 3
- Backup schedule + rollout currently bypass each other (backup is detached `spawn_blocking`); the plan must not let a task row claim success when the detached work is still running; test in Task 7

---

### Task 1: OperationTask model + store persistence

**Files:**
- Create: `src/task.rs`
- Modify: `src/lib.rs` (add `pub mod task;` to the 24-module list)
- Modify: `src/store.rs` (extend open-batch DDL; add task-row methods near `get_meta`/`set_meta` at `src/store.rs:132-157`)
- Test: `src/task.rs` inline `#[cfg(test)]`

**Interfaces:**
- Consumes: `HistoryStore` (existing `Arc<HistoryStore>`, `conn: Mutex<Connection>`)
- Produces:
  - `pub enum TaskStatus { Pending, Executing, Success, Failed, Canceled }` (serde `#[serde(rename_all = "snake_case")]`)
  - `pub struct OperationTaskRow { pub id: String /* uuid */, pub name: String, pub operate: String /* "rollout"|"backup" */, pub resource: String /* service name or "global" */, pub status: TaskStatus, pub current_step: Option<String>, pub error_msg: Option<String>, pub log_file: Option<String>, pub resource_id: Option<String>, pub created_at: i64, pub updated_at: i64, pub ended_at: Option<i64> }`
  - `HistoryStore::create_task(&self, row: &OperationTaskRow) -> anyhow::Result<()>`
  - `HistoryStore::update_task(&self, id: &str, f: impl FnOnce(&mut OperationTaskRow)) -> anyhow::Result<()>` (loads, applies, CAS-writes by id + expected status)
  - `HistoryStore::get_task(&self, id: &str) -> anyhow::Result<Option<OperationTaskRow>>`
  - `HistoryStore::list_tasks(&self, limit: usize) -> anyhow::Result<Vec<OperationTaskRow>>` (ORDER BY created_at DESC)
  - `HistoryStore::find_executing_by_resource(&self, resource: &str) -> anyhow::Result<Option<OperationTaskRow>>`

- [ ] **Step 1: Write failing tests** in `src/task.rs` tests module: `test_task_row_roundtrip` (create → get → fields equal), `test_find_executing_by_resource_finds_only_executing` (one Executing + one Failed row for same resource → only Executing returned), `test_update_task_cas_status_transition` (update from Pending succeeds; update from Success is rejected with an anyhow error)

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib task::tests`
Expected: FAIL — module/methods do not exist

- [ ] **Step 3: Implement.** DDL appended to the open `execute_batch` (new table `operation_task`, index on `(resource, status)`); `update_task` does the load-modify-write inside one transaction on the existing `Mutex<Connection>`; CAS means the UPDATE includes `AND status = ?` against the loaded status

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib task::tests`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/task.rs src/lib.rs src/store.rs
git commit -m "feat: persist operation tasks in history store"
```

---

### Task 2: TaskRegistry + run_task executor

**Files:**
- Modify: `src/task.rs`
- Test: `src/task.rs` inline tests

**Interfaces:**
- Consumes: Task 1 row methods
- Produces:
  - `pub struct SubTask { pub name: &'static str, pub retry: u32, pub timeout: Duration, pub action: Box<dyn FnOnce(TaskContext) -> BoxFuture<'static, anyhow::Result<()>> + Send>, pub rollback: Option<Box<dyn FnOnce(TaskContext) -> BoxFuture<'static, anyhow::Result<()>> + Send>> }`
  - `pub struct TaskContext { pub task_id: String, pub cancel: CancellationToken, pub log: tracing::Span }` (uses `tokio_util::sync::CancellationToken` — add `tokio-util` dep, feature `rt`)
  - `pub struct TaskRegistry { /* map<task_id, CancellationToken> */ }` with `pub fn register(&self, id: &str, token: CancellationToken)`, `pub fn cancel(&self, id: &str) -> bool`
  - `pub async fn run_task(store: Arc<HistoryStore>, registry: Arc<TaskRegistry>, name: &str, operate: &str, resource: &str, subtasks: Vec<SubTask>) -> anyhow::Result<String /* task id */>`

- [ ] **Step 1: Write failing tests**: `test_run_task_happy_path_marks_success_and_steps` (2 subtasks → final row status Success, current_step = last step name), `test_run_task_failure_runs_rollbacks_lifo_and_marks_failed` (step 2 action fails after step 1 succeeded → row Failed, error_msg set, step-1 rollback executed, recorded in an `Arc<Mutex<Vec<&str>>>` the test injects), `test_run_task_failing_rollback_does_not_block_remaining_rollbacks` (first rollback errs, second still runs), `test_run_task_cancel_between_steps` (cancel token pre-fired → status Canceled, no further steps), `test_run_task_retry_then_succeed` (action with retry=2 fails once via injected atomic counter, succeeds on second call → Success)

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib task::tests`
Expected: FAIL — `run_task`/registry not defined

- [ ] **Step 3: Implement `run_task`.** Executor logic (the only non-obvious algorithm): create row (Pending→Executing), then per subtask: check `cancel.is_cancelled()` → Canceled + run accumulated rollbacks in reverse; else run action with retry loop and `tokio::time::timeout` (subtasks own their deadlines — on timeout treat as failure of that attempt); on final failure mark Failed, run rollbacks reverse-order, each rollback failure logged via `tracing::warn!` but never aborting the loop; on all success mark Success with `current_step` = last name. Success/Failed/Canceled all write `ended_at`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib task::tests`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/task.rs Cargo.toml Cargo.lock
git commit -m "feat: add task registry and subtask executor with rollback chain"
```

---

### Task 3: Per-resource exclusion + startup reconciliation

**Files:**
- Modify: `src/task.rs`
- Modify: `src/supervisor/mod.rs` (hook into `reconcile_on_boot`, currently called from `src/main.rs:275`)
- Test: `src/task.rs` inline + `tests/test_task_reconcile.rs`

**Interfaces:**
- Consumes: `run_task`, `find_executing_by_resource`, `reconcile_on_boot` signature
- Produces:
  - `pub async fn begin_task_exclusive(store: &Arc<HistoryStore>, operate: &str, resource: &str) -> anyhow::Result<String>` — returns new task id; `bail!`s `TaskIsExecutingFor(<resource>)` when `find_executing_by_resource` hits
  - `pub fn reconcile_stuck_tasks(store: &Arc<HistoryStore>) -> anyhow::Result<usize>` — rows stuck in `executing` or `pending` with `updated_at` older than 1h at daemon boot → status Failed, error_msg "stale executing state reconciled on boot"; returns count (wired into `reconcile_on_boot`)

- [ ] **Step 1: Write failing tests**: integration `tests/test_task_reconcile.rs` with `test_task_reconcile_marks_stale_executing_failed` (insert Executing row with old updated_at, run reconcile, assert Failed + reason) and `test_task_reconcile_leaves_fresh_rows` (Executing row with now timestamp stays Executing); inline `test_begin_task_exclusive_rejects_concurrent` (start `run_task` with a long-sleeping subtask in a spawned task, immediately call `begin_task_exclusive` same resource → error; different resource → ok)

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --test test_task_reconcile && cargo test --lib task::tests`
Expected: FAIL — functions missing

- [ ] **Step 3: Implement both functions.** Exclusion is row-based (Task 1's `find_executing_by_resource` inside the same write lock), not an in-memory flag — survives daemon restart by design.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --test test_task_reconcile && cargo test --lib task::tests`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/task.rs src/supervisor/mod.rs tests/test_task_reconcile.rs
git commit -m "feat: exclusive resource tasks and boot reconciliation"
```

---

### Task 4: Rollout as task subtask sequence

**Files:**
- Modify: `src/rpc/schema.rs` (no new method — `rollout` reused)
- Modify: `src/rpc/server.rs` (dispatch for `rollout` now creates a task; response shape gains `task_id`)
- Modify: `src/supervisor/mod.rs:1989-2071` (split `SupervisorCore::rollout` body into four free-standing async fns the executor wraps)
- Test: `tests/test_task_rollout.rs`

**Interfaces:**
- Consumes: `run_task`, `begin_task_exclusive`
- Produces:
  - Subtask sequence for operate=`rollout`, resource=`<service>`: `drain`, `stop_and_verify`, `invoke_start`, `prewarm` — each wrapping one existing step of the current `rollout` body; prewarm loop checks the task cancel token between 1s rounds
  - RPC `rollout` response gains `"task_id": "<uuid>"`; the RPC **returns immediately** (task runs detached) — `task status` becomes the progress source
  - Rollback: none for drain/stop (current behavior: "no rollback, caller decides"), but prewarm failure triggers existing `RolloutPrewarmFailed` alert path unchanged

- [ ] **Step 1: Write failing integration test** `tests/test_task_rollout.rs::test_task_rollout_creates_task_row_and_reaches_success` (fake service config as in `tests/test_rpc_restart.rs` fixtures; call RPC rollout → assert immediate response has task_id → poll `task status <id>` until terminal → Success, current_step `prewarm`); second test `test_task_rollout_rejects_concurrent_same_service` (two rapid rollout calls → second gets JSON-RPC error code -32000 with "task already executing")

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --test test_task_rollout`
Expected: FAIL — response has no task_id; second rollout not rejected

- [ ] **Step 3: Implement.** Split the rollout body at its existing four phases; keep the prewarm alert emission inside the `prewarm` subtask. RPC handler: `begin_task_exclusive` → build subtasks → `tokio::spawn(run_task(...))` → return task_id. Do not hold the core mutex in the RPC handler anymore; each subtask acquires it briefly like other call sites do.

- [ ] **Step 4: Run test to verify it passes** and full suite stays green

Run: `cargo test --test test_task_rollout && cargo test`
Expected: PASS, no regressions in existing restart/rollout tests (they may need to await terminal status instead of sleeping — adjust those call sites, not the sleeps' semantics)

- [ ] **Step 5: Commit**

```bash
git add src/rpc/schema.rs src/rpc/server.rs src/supervisor/mod.rs tests/test_task_rollout.rs
git commit -m "feat: rollout runs as persisted operation task"
```

---

### Task 5: Backup as task + RPC task commands

**Files:**
- Modify: `src/rpc/schema.rs:31-77` (add methods `task.list`, `task.status`, `task.cancel`)
- Modify: `src/rpc/server.rs` (dispatch)
- Modify: `src/supervisor/mod.rs:2654-2686` (`spawn_backup_task` creates a task row; detached work updates `current_step`: `pg_dumpall`, `qdrant_snapshot`, `finalize`)
- Modify: `src/main.rs:21-64` (CLI `Task { sub }` subcommand: `fusion-sv task list|status <id>|cancel <id>`)
- Test: `tests/test_task_commands.rs`

**Interfaces:**
- Consumes: Task 1 store methods, `TaskRegistry::cancel`
- Produces: CLI `fusion-sv task list` (last 20, table), `fusion-sv task status <id>` (JSON row), `fusion-sv task cancel <id>` (cancels via registry; unknown id → -32602)

- [ ] **Step 1: Write failing integration tests** in `tests/test_task_commands.rs`: `test_task_list_and_status_roundtrip` (spawn a fake long task through the registry, `task status` returns row with current_step), `test_task_cancel_marks_canceled` (cancel → poll until Canceled), `test_backup_creates_task_row` (backup with injectable DumpFn that sleeps 200ms → task row reaches Success with `current_step == "finalize"`)

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --test test_task_commands`
Expected: FAIL — RPC methods and CLI subcommand missing

- [ ] **Step 3: Implement** RPC methods (parse_method arm + dispatch) and clap `Task` variant; wire `spawn_backup_task` steps into `current_step` updates (the work stays `spawn_blocking`-detached, but the row is created synchronously before detach so the RPC returns a task id)

- [ ] **Step 4: Run tests to verify they pass** and full suite green

Run: `cargo test --test test_task_commands && cargo test`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/rpc/schema.rs src/rpc/server.rs src/supervisor/mod.rs src/main.rs tests/test_task_commands.rs
git commit -m "feat: backup task tracking and task RPC commands"
```

---

### Task 6: CLI docs + README

**Files:**
- Modify: `README.md` (new "Operation tasks" section: `task list/status/cancel`, rollout now returns task ids, stale-state reconciliation behavior)
- Test: none (docs)

- [ ] **Step 1: Write the README section** (English-only; include the reconciliation-on-boot semantics and the per-resource exclusion rule verbatim)

- [ ] **Step 2: Verify suite one last time**

Run: `cargo test && cargo clippy --all-targets -- -D warnings`
Expected: PASS

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs: document operation task subsystem"
```

---

## Deferred (not in this plan)

- Per-task dedicated log files (1Panel keeps `TaskDir/<taskID>.log`): supervisor logs through `tracing` with launchd redirect; per-task file sinks would duplicate rotation logic (`src/log_rotate.rs`). Task progress is carried by `current_step` + structured trace fields instead. Revisit if `task status` proves insufficient for post-mortem.
- Rollout rollback chain: current rollout contract is explicitly "no rollback, caller decides" (`src/supervisor/mod.rs:1987`); this plan adds the task/rollback *machinery* (Task 2) but keeps rollout semantics unchanged. Wiring rollback actions into rollout is a separate decision.
- Scheduled task definitions (cron): no consumer in supervisor today.


