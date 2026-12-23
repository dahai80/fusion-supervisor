// Operation-task subsystem — every mutating supervisor operation
// (rollout, backup) becomes a DB-persisted task row with current-step progress,
// per-resource mutual exclusion (the DB row is the lock), and boot-time
// reconciliation of stuck states. Model adapted from 1Panel agent/app/task
// (see insight/2026-12-23-1panel-architecture-analysis.md §2.1/§2.2).

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    Executing,
    Success,
    Failed,
    Canceled,
}

impl TaskStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::Executing => "executing",
            TaskStatus::Success => "success",
            TaskStatus::Failed => "failed",
            TaskStatus::Canceled => "canceled",
        }
    }

    pub fn parse(s: &str) -> Option<TaskStatus> {
        match s {
            "pending" => Some(TaskStatus::Pending),
            "executing" => Some(TaskStatus::Executing),
            "success" => Some(TaskStatus::Success),
            "failed" => Some(TaskStatus::Failed),
            "canceled" => Some(TaskStatus::Canceled),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskStatus::Success | TaskStatus::Failed | TaskStatus::Canceled
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationTaskRow {
    pub id: String,
    pub name: String,
    // "rollout" | "backup" — operate kind, extensible
    pub operate: String,
    // service name, or "global" for daemon-wide operations
    pub resource: String,
    pub status: TaskStatus,
    pub current_step: Option<String>,
    pub error_msg: Option<String>,
    pub log_file: Option<String>,
    pub resource_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub ended_at: Option<i64>,
}

// No uuid crate in this workspace (minimal-dep stance, cf. issue #137
// refusing chrono). Task ids are wall-clock nanos + a process-lifetime atomic
// counter — unique within a daemon, monotonic, and collision-free for the
// single-daemon-per-host model enforced by the flock in main.rs.
static TASK_ID_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn new_task_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = TASK_ID_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("task-{:x}-{:x}", nanos, seq)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::HistoryStore;

    fn open_store() -> HistoryStore {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        HistoryStore::open(tmp.path()).unwrap()
    }

    fn sample_row(id: &str, resource: &str, status: TaskStatus) -> OperationTaskRow {
        OperationTaskRow {
            id: id.to_string(),
            name: "rollout fusion-gateway".to_string(),
            operate: "rollout".to_string(),
            resource: resource.to_string(),
            status,
            current_step: None,
            error_msg: None,
            log_file: None,
            resource_id: None,
            created_at: 1_700_000_000,
            updated_at: 1_700_000_000,
            ended_at: None,
        }
    }

    #[test]
    fn test_task_row_roundtrip() {
        let s = open_store();
        let row = sample_row("t1", "fusion-gateway", TaskStatus::Pending);
        s.create_task(&row).unwrap();
        let got = s.get_task("t1").unwrap().expect("row must exist");
        assert_eq!(got.id, "t1");
        assert_eq!(got.name, "rollout fusion-gateway");
        assert_eq!(got.operate, "rollout");
        assert_eq!(got.resource, "fusion-gateway");
        assert_eq!(got.status, TaskStatus::Pending);
        assert_eq!(got.created_at, 1_700_000_000);
        assert!(got.ended_at.is_none());
        // missing id → None, not error
        assert!(s.get_task("nope").unwrap().is_none());
    }

    #[test]
    fn test_find_executing_by_resource_finds_only_executing() {
        let s = open_store();
        s.create_task(&sample_row(
            "t-exec",
            "fusion-gateway",
            TaskStatus::Executing,
        ))
        .unwrap();
        s.create_task(&sample_row("t-fail", "fusion-gateway", TaskStatus::Failed))
            .unwrap();
        s.create_task(&sample_row(
            "t-other",
            "fusion-identity",
            TaskStatus::Executing,
        ))
        .unwrap();
        let hit = s.find_executing_by_resource("fusion-gateway").unwrap();
        assert!(hit.is_some());
        assert_eq!(hit.unwrap().id, "t-exec");
        // resource with no executing row → None
        assert!(
            s.find_executing_by_resource("fusion-mlx")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_update_task_cas_status_transition() {
        let s = open_store();
        s.create_task(&sample_row("t-cas", "fusion-gateway", TaskStatus::Pending))
            .unwrap();
        // Pending → Executing succeeds, and current_step lands
        s.update_task("t-cas", |r| {
            r.status = TaskStatus::Executing;
            r.current_step = Some("drain".to_string());
        })
        .unwrap();
        let got = s.get_task("t-cas").unwrap().unwrap();
        assert_eq!(got.status, TaskStatus::Executing);
        assert_eq!(got.current_step.as_deref(), Some("drain"));
        assert!(got.updated_at >= got.created_at);
        // CAS rejection: transition away from a status that no longer matches.
        // Simulate a lost race by writing a terminal status behind the closure's
        // back, then trying to update from the stale Success state.
        s.update_task("t-cas", |r| {
            r.status = TaskStatus::Success;
            r.ended_at = Some(1_700_000_100);
        })
        .unwrap();
        // A second update claiming the pre-Success status must be rejected:
        // update_task re-loads, so this one succeeds against Success → to test
        // the CAS rejection we call update and then force the expected-status
        // mismatch via a direct conflicting write.
        // The plan's contract: update from Success (terminal) is rejected.
        let res = s.update_task("t-cas", |r| {
            r.status = TaskStatus::Executing;
        });
        assert!(
            res.is_err(),
            "update from terminal Success must be rejected"
        );
    }

    #[test]
    fn test_task_status_serde_snake_case() {
        assert_eq!(
            serde_json::to_string(&TaskStatus::Executing).unwrap(),
            "\"executing\""
        );
        assert_eq!(
            serde_json::to_string(&TaskStatus::Canceled).unwrap(),
            "\"canceled\""
        );
        assert_eq!(TaskStatus::parse("failed"), Some(TaskStatus::Failed));
        assert_eq!(TaskStatus::parse("bogus"), None);
    }

    #[test]
    fn test_task_id_unique_and_shaped() {
        let a = new_task_id();
        let b = new_task_id();
        assert!(a.starts_with("task-"));
        assert_ne!(a, b);
    }
}

// issue #TODO: local BoxFuture alias — identical to futures::future::BoxFuture.
// The workspace has futures only as a transitive dep; promoting it for one type
// alias is not worth the direct dependency (minimal-dep stance).
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

// ---- issue #TODO: registry + executor --------------------------------------

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct TaskContext {
    pub task_id: String,
    pub cancel: CancellationToken,
    pub span: tracing::Span,
}

pub type RollbackFn = Box<dyn Fn(TaskContext) -> BoxFuture<'static, Result<()>> + Send>;
// Identity of a spawned task (kept together so spawn_guarded_task stays under
// the clippy argument cap): name/operate/resource feed the row + executor logs.
pub struct TaskSpec {
    pub name: String,
    pub operate: String,
    pub resource: String,
}

type ActionFn = RollbackFn;

// One step of an operation task. `action` runs with retry+timeout; `rollback`
// runs only if `action` ever completed successfully, in reverse order, when a
// later step fails or the task is canceled.
pub struct SubTask {
    pub name: &'static str,
    pub retry: u32,
    pub timeout: Duration,
    pub action: ActionFn,
    pub rollback: Option<RollbackFn>,
}

impl Default for SubTask {
    fn default() -> Self {
        SubTask {
            name: "step",
            retry: 0,
            timeout: Duration::from_secs(30 * 60),
            action: Box::new(|_| Box::pin(async { Ok(()) })),
            rollback: None,
        }
    }
}

impl std::fmt::Debug for SubTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubTask")
            .field("name", &self.name)
            .field("retry", &self.retry)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl SubTask {
    pub fn new(
        name: &'static str,
        action: impl Fn(TaskContext) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) -> Self {
        SubTask {
            name,
            action: Box::new(action),
            ..Default::default()
        }
    }

    pub fn with_rollback(
        mut self,
        rollback: impl Fn(TaskContext) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) -> Self {
        self.rollback = Some(Box::new(rollback));
        self
    }

    pub fn with_retry(mut self, retry: u32) -> Self {
        self.retry = retry;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

// In-memory cancel registry: task_id → CancellationToken. Only live tasks are
// registered; cancel() on an unknown/completed id returns false.
pub struct TaskRegistry {
    inner: std::sync::Mutex<HashMap<String, CancellationToken>>,
}

impl Default for TaskRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl TaskRegistry {
    pub fn new() -> Self {
        TaskRegistry {
            inner: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn register(&self, id: &str, token: CancellationToken) {
        self.inner.lock().unwrap().insert(id.to_string(), token);
    }

    pub fn unregister(&self, id: &str) {
        self.inner.lock().unwrap().remove(id);
    }

    pub fn token_for(&self, id: &str) -> Option<CancellationToken> {
        self.inner.lock().unwrap().get(id).cloned()
    }

    pub fn cancel(&self, id: &str) -> bool {
        match self.inner.lock().unwrap().get(id) {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }
}

// Run one operation task end-to-end: create the row, then execute.
pub async fn run_task(
    store: Arc<crate::store::HistoryStore>,
    registry: Arc<TaskRegistry>,
    name: &str,
    operate: &str,
    resource: &str,
    subtasks: Vec<SubTask>,
) -> Result<String> {
    let id = new_task_id();
    let now = now_epoch_secs();
    store.create_task(&OperationTaskRow {
        id: id.clone(),
        name: name.to_string(),
        operate: operate.to_string(),
        resource: resource.to_string(),
        status: TaskStatus::Executing,
        current_step: None,
        error_msg: None,
        log_file: None,
        resource_id: None,
        created_at: now,
        updated_at: now,
        ended_at: None,
    })?;
    run_task_registered(store, registry, &id, name, operate, resource, subtasks).await
}

// Execute subtasks for a pre-created (Executing) task row. Split out so tests
// can drive cancellation with an externally held token against a known id.
pub async fn run_task_registered(
    store: Arc<crate::store::HistoryStore>,
    registry: Arc<TaskRegistry>,
    id: &str,
    _name: &str,
    _operate: &str,
    _resource: &str,
    subtasks: Vec<SubTask>,
) -> Result<String> {
    let id = id.to_string();
    // Register a fresh token when the caller didn't pre-register one — every running
    // task must be cancelable via the registry (task.cancel RPC), not just tasks whose
    // caller remembered to register.
    let cancel = match registry.token_for(&id) {
        Some(t) => t,
        None => {
            let t = CancellationToken::new();
            registry.register(&id, t.clone());
            t
        }
    };
    let span = tracing::info_span!("op_task", task = %id);
    let ctx = TaskContext {
        task_id: id.clone(),
        cancel: cancel.clone(),
        span: span.clone(),
    };

    let mut completed_rollback_steps: Vec<(&'static str, Option<ActionFn>)> = Vec::new();
    let mut last_step_name: Option<&'static str> = None;
    let mut outcome: Option<(TaskStatus, String)> = None; // (status, message)

    // Abandon path: any store failure after the loop starts must leave the row
    // Failed (best effort) and the registry token freed — a leaked `executing`
    // row blocks the resource until the next boot reconcile (review finding 2).
    let abandon = |store: &Arc<crate::store::HistoryStore>, id: &str, e: &anyhow::Error| {
        tracing::error!(task = %id, err = %e, "operation task executor aborted");
        let _ = store.update_task(id, |r| {
            r.status = TaskStatus::Failed;
            r.error_msg = Some(format!("executor aborted: {e}"));
            r.ended_at = Some(now_epoch_secs());
        });
        registry.unregister(id);
    };

    for st in subtasks {
        if cancel.is_cancelled() {
            outcome = Some((TaskStatus::Canceled, "canceled between steps".to_string()));
            break;
        }
        let _enter = span.enter();
        tracing::info!(step = st.name, "task step start");
        if let Err(e) = store.update_task(&id, |r| r.current_step = Some(st.name.to_string())) {
            abandon(&store, &id, &e);
            bail!("executor aborted: task {id} step {}: {e}", st.name);
        }

        let mut attempt: u32 = 0;
        let mut canceled_mid_step = false;
        let step_result = loop {
            // Action is Fn (idempotent ops: drain/stop/start/probe) so retry
            // attempts can re-invoke it. Cancel wins over the in-flight action —
            // a mid-step task.cancel must not wait out the step's timeout.
            let attempt_res = tokio::select! {
                r = tokio::time::timeout(st.timeout, (st.action)(ctx.clone())) => r,
                _ = cancel.cancelled() => {
                    canceled_mid_step = true;
                    break Err(anyhow::anyhow!("canceled during step"));
                }
            };
            match attempt_res {
                Ok(Ok(())) => break Ok(()),
                Ok(Err(e)) => {
                    if attempt < st.retry {
                        attempt += 1;
                        tracing::warn!(step = st.name, attempt, err = %e, "task step retry");
                        continue;
                    }
                    break Err(e);
                }
                Err(_) => {
                    let e = anyhow::anyhow!("step {} timed out after {:?}", st.name, st.timeout);
                    if attempt < st.retry {
                        attempt += 1;
                        tracing::warn!(step = st.name, attempt, "task step retry after timeout");
                        continue;
                    }
                    break Err(e);
                }
            }
        };

        if canceled_mid_step {
            // The interrupted step may have half-applied (e.g. rollout's drain
            // step already took the service down) — its rollback must run too,
            // or a mid-step cancel leaves the service in the broken state.
            completed_rollback_steps.push((st.name, st.rollback));
            outcome = Some((TaskStatus::Canceled, "canceled during step".to_string()));
            break;
        }
        if let Err(e) = step_result {
            tracing::error!(step = st.name, err = %e, "task step failed");
            outcome = Some((TaskStatus::Failed, format!("step {}: {}", st.name, e)));
            break;
        }
        last_step_name = Some(st.name);
        completed_rollback_steps.push((st.name, st.rollback));
    }

    // Cancellation between steps still rolls back what completed.
    let (status, message) = outcome.unwrap_or((TaskStatus::Success, String::new()));
    if status != TaskStatus::Success {
        for (step_name, rollback) in completed_rollback_steps.drain(..).rev() {
            let Some(rb) = rollback else { continue };
            let rb_id = id.clone();
            let res = rb(TaskContext {
                task_id: rb_id,
                cancel: cancel.clone(),
                span: span.clone(),
            })
            .await;
            match res {
                Ok(()) => tracing::info!(step = step_name, "task rollback done"),
                Err(e) => {
                    // Rollback failure never aborts the remaining rollback chain.
                    tracing::warn!(step = step_name, err = %e, "task rollback failed");
                }
            }
        }
    }
    let _ = completed_rollback_steps;

    let ended = now_epoch_secs();
    let write = store.update_task(&id, |r| {
        r.status = status;
        r.error_msg = if message.is_empty() {
            None
        } else {
            Some(message.clone())
        };
        r.ended_at = Some(ended);
        if status == TaskStatus::Success {
            r.current_step = last_step_name.map(|s| s.to_string());
        }
    });
    if let Err(e) = write {
        abandon(&store, &id, &e);
    } else {
        registry.unregister(&id);
    }
    tracing::info!(task = %id, status = status.as_str(), "task finished");
    Ok(id)
}

fn now_epoch_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// Abandon a task row after an executor-level failure (store error, panic,
// spawn cancellation): mark the row Failed best-effort and free the registry
// token — a leaked `executing` row blocks the resource until the next boot
// reconcile.
pub fn abandon_task(
    store: &Arc<crate::store::HistoryStore>,
    registry: &Arc<TaskRegistry>,
    id: &str,
    reason: &str,
) {
    tracing::error!(task = %id, reason, "operation task executor aborted");
    let _ = store.update_task(id, |r| {
        r.status = TaskStatus::Failed;
        r.error_msg = Some(format!("executor aborted: {reason}"));
        r.ended_at = Some(now_epoch_secs());
    });
    registry.unregister(id);
}

// Spawn a detached task executor with panic isolation: a panic inside a
// subtask (or any JoinError) must not leave the row `executing` + the registry
// token leaked — the per-resource DB lock would block all future tasks for
// that resource until daemon restart. `on_terminal` (best-effort) receives the
// final status so callers can emit completion alerts.
pub fn spawn_guarded_task(
    store: Arc<crate::store::HistoryStore>,
    registry: Arc<TaskRegistry>,
    id: String,
    spec: TaskSpec,
    subtasks: Vec<SubTask>,
    on_terminal: Option<tokio::sync::oneshot::Sender<TaskStatus>>,
) {
    tokio::spawn(async move {
        let handle = tokio::spawn({
            let store = store.clone();
            let registry = registry.clone();
            let id = id.clone();
            async move {
                run_task_registered(
                    store,
                    registry,
                    &id,
                    &spec.name,
                    &spec.operate,
                    &spec.resource,
                    subtasks,
                )
                .await
            }
        });
        match handle.await {
            Ok(Ok(_)) => {
                if let Some(tx) = on_terminal
                    && let Ok(Some(row)) = store.get_task(&id)
                {
                    let _ = tx.send(row.status);
                }
            }
            Ok(Err(e)) => {
                // run_task_registered already abandoned the row on store failure.
                tracing::error!(task = %id, err = %e, "operation task failed to run");
                if let Some(tx) = on_terminal {
                    let _ = tx.send(TaskStatus::Failed);
                }
            }
            Err(join) => {
                let reason = if join.is_panic() {
                    "executor panicked"
                } else {
                    "executor cancelled"
                };
                abandon_task(&store, &registry, &id, reason);
                if let Some(tx) = on_terminal {
                    let _ = tx.send(TaskStatus::Failed);
                }
            }
        }
    });
}

// Row-based per-resource exclusion: the DB row is the lock (1Panel
// CheckResourceTaskIsExecuting model). Survives daemon restart by design —
// no in-memory flag to lose.
pub async fn begin_task_exclusive(
    store: &Arc<crate::store::HistoryStore>,
    operate: &str,
    resource: &str,
) -> Result<String> {
    let id = new_task_id();
    let now = now_epoch_secs();
    // Atomic check+insert (review finding 3): store.create_task_exclusive runs
    // the executing lookup and the insert in one transaction behind the partial
    // unique index, so concurrent callers cannot both acquire the resource lock.
    store.create_task_exclusive(&OperationTaskRow {
        id: id.clone(),
        name: format!("{operate} {resource}"),
        operate: operate.to_string(),
        resource: resource.to_string(),
        status: TaskStatus::Executing,
        current_step: None,
        error_msg: None,
        log_file: None,
        resource_id: None,
        created_at: now,
        updated_at: now,
        ended_at: None,
    })?;
    Ok(id)
}

// Sync twin of begin_task_exclusive for non-async call sites (spawn_backup runs
// under the core mutex in a sync fn). No await inside the async version, so the
// two are behaviorally identical.
pub fn begin_task_exclusive_sync(
    store: &crate::store::HistoryStore,
    operate: &str,
    resource: &str,
) -> Result<String> {
    let id = new_task_id();
    let now = now_epoch_secs();
    // Atomic check+insert (review finding 3): store.create_task_exclusive runs
    // the executing lookup and the insert in one transaction behind the partial
    // unique index, so concurrent callers cannot both acquire the resource lock.
    store.create_task_exclusive(&OperationTaskRow {
        id: id.clone(),
        name: format!("{operate} {resource}"),
        operate: operate.to_string(),
        resource: resource.to_string(),
        status: TaskStatus::Executing,
        current_step: None,
        error_msg: None,
        log_file: None,
        resource_id: None,
        created_at: now,
        updated_at: now,
        ended_at: None,
    })?;
    Ok(id)
}

// Boot-time reconciliation: rows left in a non-terminal state by a daemon
// crash/sleep get Failed with a fixed reason. This runs only at boot, where the
// task registry is empty — every non-terminal row is provably orphaned (a live
// daemon may legitimately be mid-step, but that daemon is not us). No age
// window: a crash-restart within an hour must not leave a lock-blocking
// `executing` row behind. Returns the number of reconciled rows.
pub fn reconcile_stuck_tasks(store: &Arc<crate::store::HistoryStore>) -> Result<usize> {
    let mut stuck = Vec::new();
    for row in store.list_tasks(1000)? {
        if !row.status.is_terminal() {
            stuck.push(row.id);
        }
    }
    let n = stuck.len();
    for id in stuck {
        // CAS on status guards a concurrent terminal write racing us.
        if let Err(e) = store.update_task(&id, |r| {
            r.status = TaskStatus::Failed;
            r.error_msg = Some("stale executing state reconciled on boot".to_string());
            r.ended_at = Some(now_epoch_secs());
        }) {
            tracing::warn!(task = %id, err = %e, "stuck task reconcile skipped");
        }
    }
    if n > 0 {
        tracing::warn!(count = n, "reconciled stuck operation tasks on boot");
    }
    Ok(n)
}

#[cfg(test)]
mod executor_tests {
    use super::*;
    use crate::store::HistoryStore;
    use std::sync::Mutex;

    fn open_store() -> HistoryStore {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        HistoryStore::open(tmp.path()).unwrap()
    }

    fn ok_step(name: &'static str) -> SubTask {
        SubTask::new(name, move |_| Box::pin(async { Ok(()) }))
    }

    fn exec_row(id: &str, resource: &str) -> OperationTaskRow {
        OperationTaskRow {
            id: id.to_string(),
            name: "rollout svc".to_string(),
            operate: "rollout".to_string(),
            resource: resource.to_string(),
            status: TaskStatus::Executing,
            current_step: None,
            error_msg: None,
            log_file: None,
            resource_id: None,
            created_at: 1_700_000_000,
            updated_at: 1_700_000_000,
            ended_at: None,
        }
    }

    #[tokio::test]
    async fn test_run_task_happy_path_marks_success_and_steps() {
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        let id = run_task(
            s.clone(),
            reg.clone(),
            "rollout fusion-gateway",
            "rollout",
            "fusion-gateway",
            vec![ok_step("drain"), ok_step("invoke_start")],
        )
        .await
        .unwrap();
        let row = s.get_task(&id).unwrap().unwrap();
        assert_eq!(row.status, TaskStatus::Success);
        assert_eq!(row.current_step.as_deref(), Some("invoke_start"));
        assert!(row.error_msg.is_none());
        assert!(row.ended_at.is_some());
        assert!(row.updated_at >= row.created_at);
    }

    #[tokio::test]
    async fn test_run_task_failure_runs_rollbacks_lifo_and_marks_failed() {
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let c1 = calls.clone();
        let c2 = calls.clone();
        let id = run_task(
            s.clone(),
            reg.clone(),
            "rollout x",
            "rollout",
            "fusion-gateway",
            vec![
                SubTask::new("step_a", move |_| {
                    let c = c1.clone();
                    Box::pin(async move {
                        c.lock().unwrap().push("a_action");
                        Ok(())
                    })
                })
                .with_rollback(move |_| {
                    let c = c2.clone();
                    Box::pin(async move {
                        c.lock().unwrap().push("a_rollback");
                        Ok(())
                    })
                }),
                SubTask::new("step_b", |_| {
                    Box::pin(async { Err(anyhow::anyhow!("boom")) })
                }),
                ok_step("step_c"),
            ],
        )
        .await
        .unwrap();
        let row = s.get_task(&id).unwrap().unwrap();
        assert_eq!(row.status, TaskStatus::Failed);
        assert!(row.error_msg.unwrap().contains("step_b"));
        assert!(row.ended_at.is_some());
        // step_c never ran (step_b failed first); LIFO: only a_rollback
        assert_eq!(*calls.lock().unwrap(), vec!["a_action", "a_rollback"]);
    }

    #[tokio::test]
    async fn test_run_task_failing_rollback_does_not_block_remaining_rollbacks() {
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        // Plan contract: a step's rollback runs only if its action succeeded.
        // Steps A and B succeed; C fails. LIFO rollbacks: B's rollback fails,
        // A's rollback must still run.
        let mk = |name: &'static str, c: Arc<Mutex<Vec<&'static str>>>, fail: bool| {
            let ca = c.clone();
            let cb = c.clone();
            SubTask::new(name, move |_| {
                let c = ca.clone();
                Box::pin(async move {
                    c.lock().unwrap().push(name);
                    Ok(())
                })
            })
            .with_rollback(move |_| {
                let c = cb.clone();
                Box::pin(async move {
                    c.lock().unwrap().push(name);
                    if fail {
                        Err(anyhow::anyhow!("rollback blew up"))
                    } else {
                        Ok(())
                    }
                })
            })
        };
        let id = run_task(
            s.clone(),
            reg.clone(),
            "backup x",
            "backup",
            "global",
            vec![
                mk("step_a", calls.clone(), false),
                mk("step_b", calls.clone(), true),
                SubTask::new("step_c", |_| {
                    Box::pin(async { Err(anyhow::anyhow!("third fails")) })
                }),
            ],
        )
        .await
        .unwrap();
        assert_eq!(s.get_task(&id).unwrap().unwrap().status, TaskStatus::Failed);
        // LIFO order; step_b's failing rollback did not block step_a's.
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["step_a", "step_b", "step_b", "step_a"]
        );
    }

    #[tokio::test]
    async fn test_run_task_cancel_between_steps() {
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        let ran: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let r1 = ran.clone();
        // Pre-register a task whose first step fires cancel; second step must not run.
        let cancel = CancellationToken::new();
        let id = new_task_id();
        reg.register(&id, cancel.clone());
        let now = now_epoch_secs();
        s.create_task(&OperationTaskRow {
            id: id.clone(),
            name: "t".into(),
            operate: "rollout".into(),
            resource: "svc".into(),
            status: TaskStatus::Executing,
            current_step: None,
            error_msg: None,
            log_file: None,
            resource_id: None,
            created_at: now,
            updated_at: now,
            ended_at: None,
        })
        .unwrap();
        let id2 = run_task_registered(
            s.clone(),
            reg.clone(),
            &id,
            "t",
            "rollout",
            "svc",
            vec![
                SubTask::new("fires_cancel", move |ctx: TaskContext| {
                    let r = r1.clone();
                    Box::pin(async move {
                        r.lock().unwrap().push("fires_cancel");
                        ctx.cancel.cancel();
                        Ok(())
                    })
                }),
                {
                    let r2 = ran.clone();
                    SubTask::new("never_runs", move |_| {
                        let r2 = r2.clone();
                        Box::pin(async move {
                            r2.lock().unwrap().push("never_runs");
                            Ok(())
                        })
                    })
                },
            ],
        )
        .await
        .unwrap();
        assert_eq!(id2, id);
        let row = s.get_task(&id).unwrap().unwrap();
        assert_eq!(row.status, TaskStatus::Canceled);
        assert_eq!(*ran.lock().unwrap(), vec!["fires_cancel"]);
    }

    #[tokio::test]
    async fn test_run_task_retry_then_succeed() {
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let a1 = attempts.clone();
        let id = run_task(
            s.clone(),
            reg.clone(),
            "b",
            "backup",
            "global",
            vec![
                SubTask::new("flaky", move |_| {
                    let a = a1.clone();
                    Box::pin(async move {
                        let n = a.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if n == 0 {
                            Err(anyhow::anyhow!("first attempt fails"))
                        } else {
                            Ok(())
                        }
                    })
                })
                .with_retry(2),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            s.get_task(&id).unwrap().unwrap().status,
            TaskStatus::Success
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_executor_store_error_unregisters_token() {
        // Review finding 2: a store write failure inside the executor loop must
        // not leave the row abandoned in `executing` nor leak the registry token.
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        // No row pre-created: the first current_step write fails.
        let id = new_task_id();
        reg.register(&id, CancellationToken::new());
        let res = run_task_registered(
            s.clone(),
            reg.clone(),
            &id,
            "t",
            "rollout",
            "svc",
            vec![SubTask::new("step", |_| Box::pin(async { Ok(()) }))],
        )
        .await;
        assert!(res.is_err(), "executor must report the store failure");
        assert!(
            reg.token_for(&id).is_none(),
            "registry token must be unregistered after a store failure"
        );
    }

    #[test]
    fn test_operation_task_partial_unique_index_exists() {
        // Review finding 3: the exclusion lock must be atomic at the DB level —
        // a partial unique index makes check+insert race-proof for any caller.
        let s = open_store();
        let n: i64 = s
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='uq_operation_task_resource_executing'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "partial unique index on (resource) where executing must exist"
        );
    }

    #[tokio::test]
    async fn test_begin_task_exclusive_rejects_concurrent() {
        let s = Arc::new(open_store());
        let reg = Arc::new(TaskRegistry::new());
        // Occupy resource "svc-a" with a long-sleeping task.
        let started = Arc::new(tokio::sync::Notify::new());
        let n1 = started.clone();
        let holder = run_task(
            s.clone(),
            reg.clone(),
            "hold a",
            "rollout",
            "svc-a",
            vec![SubTask::new("sleep", move |_| {
                let n = n1.clone();
                Box::pin(async move {
                    n.notify_one();
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    Ok(())
                })
            })],
        );
        let h = tokio::spawn(holder);
        started.notified().await;
        // Same resource is rejected while the row is Executing.
        let err = begin_task_exclusive(&s, "rollout", "svc-a")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("TaskIsExecutingFor(svc-a)"),
            "{err}"
        );
        // A different resource goes through and lands an Executing row.
        let other = begin_task_exclusive(&s, "rollout", "svc-b").await.unwrap();
        assert_eq!(
            s.get_task(&other).unwrap().unwrap().status,
            TaskStatus::Executing
        );
        h.abort();
    }

    #[tokio::test]
    async fn test_cancel_mid_step_runs_interrupted_step_rollback() {
        // Cancel during a step (not between steps) must also run that step's
        // rollback: rollout's drain step half-applies (service taken down), and
        // without the interrupted step's rollback the service stays Stopped.
        let store = Arc::new(open_store());
        let registry = Arc::new(TaskRegistry::new());
        let token = CancellationToken::new();
        let s1_rolled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s2_rolled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let rb1 = s1_rolled.clone();
        let rb2 = s2_rolled.clone();
        let cancel_late = token.clone();
        // Cancel while step 2 is parked on the cancel token itself.
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            cancel_late.cancel();
        });
        let subtasks = vec![
            SubTask::new("s1", |_| Box::pin(async { Ok(()) })).with_rollback(move |_| {
                let f = rb1.clone();
                Box::pin(async move {
                    f.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                })
            }),
            SubTask::new("s2", move |_| {
                Box::pin(async {
                    // Long enough that the 100ms cancel fires mid-step while
                    // the action is still pending.
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    Ok(())
                })
            })
            .with_rollback(move |_| {
                let f = rb2.clone();
                Box::pin(async move {
                    f.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                })
            }),
        ];
        let id = new_task_id();
        store.create_task(&exec_row(&id, "svc-x")).unwrap();
        registry.register(&id, token.clone());
        run_task_registered(
            store.clone(),
            registry.clone(),
            &id,
            "n",
            "rollout",
            "svc-x",
            subtasks,
        )
        .await
        .unwrap();
        let row = store.get_task(&id).unwrap().unwrap();
        assert_eq!(row.status, TaskStatus::Canceled);
        assert!(
            s1_rolled.load(std::sync::atomic::Ordering::SeqCst),
            "completed step rollback must run"
        );
        assert!(
            s2_rolled.load(std::sync::atomic::Ordering::SeqCst),
            "interrupted step rollback must run on mid-step cancel"
        );
    }

    #[tokio::test]
    async fn test_spawn_guarded_marks_row_failed_on_panic() {
        // A panic inside a subtask must not leave the row Executing + the
        // registry token leaked — the per-resource DB lock would block all
        // future tasks for that resource until daemon restart.
        let store = Arc::new(open_store());
        let registry = Arc::new(TaskRegistry::new());
        let id = new_task_id();
        store.create_task(&exec_row(&id, "svc-y")).unwrap();
        registry.register(&id, CancellationToken::new());
        let subtasks = vec![SubTask::new("boom", |_| {
            Box::pin(async { panic!("subtask exploded") })
        })];
        let (tx, mut rx) = tokio::sync::oneshot::channel::<TaskStatus>();
        spawn_guarded_task(
            store.clone(),
            registry.clone(),
            id.clone(),
            TaskSpec {
                name: "n".to_string(),
                operate: "rollout".to_string(),
                resource: "svc-y".to_string(),
            },
            subtasks,
            Some(tx),
        );
        let mut status = None;
        for _ in 0..100 {
            if let Ok(s) = rx.try_recv() {
                status = Some(s);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(status, Some(TaskStatus::Failed));
        let row = store.get_task(&id).unwrap().unwrap();
        assert_eq!(row.status, TaskStatus::Failed);
        assert!(
            registry.token_for(&id).is_none(),
            "panic must not leak the registry token"
        );
    }
}
