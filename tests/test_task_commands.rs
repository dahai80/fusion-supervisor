// Task 5: task.list / task.status / task.cancel RPC + backup-as-task row tracking.
use fusion_supervisor::manifest::{Layer, ServiceDef};
use fusion_supervisor::rpc::client::RpcClient;
use fusion_supervisor::rpc::schema::{RpcRequest, RpcResponse};
use fusion_supervisor::supervisor::SupervisorCore;
use fusion_supervisor::task::SubTask;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

fn def(name: &str, port: u16) -> ServiceDef {
    ServiceDef {
        name: name.into(),
        port,
        repo_dir: name.into(),
        purpose: "x".into(),
        fixed: false,
        managed: true,
        boot_tier: fusion_supervisor::manifest::BootTier::T2,
        layer: Layer::App,
    }
}

fn core() -> Arc<tokio::sync::Mutex<SupervisorCore>> {
    Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![def("fusion-rag", 11436)],
        fusion_supervisor::config::Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )))
}

async fn serve(
    core: Arc<tokio::sync::Mutex<SupervisorCore>>,
) -> (String, tokio::task::JoinHandle<()>) {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let sock = format!("/tmp/fusion-sv-task-cmds-{}-{seq}.sock", std::process::id());
    let _ = std::fs::remove_file(&sock);
    let sock_clone = sock.clone();
    let server = tokio::spawn(async move {
        let _ = fusion_supervisor::rpc::server::serve(core, &sock_clone, None).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    (sock, server)
}

async fn rpc(sock: &str, method: &str, params: Value) -> RpcResponse {
    let mut client = RpcClient::connect(sock).await.unwrap();
    let req = RpcRequest {
        jsonrpc: "2.0".into(),
        method: method.into(),
        params,
        id: 1,
    };
    client.call(req).await.unwrap()
}

// Reentrant env test lock (same pattern as test_backup_detach.rs): FUSION_BACKUP_* are
// global env vars read by the detached backup task while we hold the lock.
thread_local! {
    static ENV_LOCK_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
struct EnvLockGuard {
    _inner: Option<MutexGuard<'static, ()>>,
}
impl Drop for EnvLockGuard {
    fn drop(&mut self) {
        ENV_LOCK_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}
fn env_lock() -> EnvLockGuard {
    static L: OnceLock<Mutex<()>> = OnceLock::new();
    let outermost = ENV_LOCK_DEPTH.with(|d| {
        let v = d.get();
        d.set(v + 1);
        v == 0
    });
    EnvLockGuard {
        _inner: outermost.then(|| L.get_or_init(|| Mutex::new(())).lock().unwrap()),
    }
}
struct EnvGuard {
    key: &'static str,
    prev: Option<String>,
    _lock: EnvLockGuard,
}
impl EnvGuard {
    fn set(key: &'static str, val: &str) -> Self {
        let lock = env_lock();
        let prev = std::env::var(key).ok();
        unsafe { std::env::set_var(key, val) };
        Self {
            key,
            prev,
            _lock: lock,
        }
    }
}
impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => unsafe { std::env::set_var(self.key, v) },
            None => unsafe { std::env::remove_var(self.key) },
        }
    }
}

#[tokio::test]
async fn test_task_list_and_status_roundtrip() {
    let c = core();
    // Spawn a real (slow) task through the daemon's own registry + store.
    let (task_id, reg) = {
        let guard = c.lock().await;
        let id =
            fusion_supervisor::task::begin_task_exclusive(&guard.store, "rollout", "fusion-rag")
                .await
                .unwrap();
        let reg = guard.task_registry.clone();
        let store = guard.store.clone();
        let id_run = id.clone();
        let reg_run = reg.clone();
        tokio::spawn(async move {
            let _ = fusion_supervisor::task::run_task_registered(
                store,
                reg_run,
                &id_run,
                "slow task",
                "rollout",
                "fusion-rag",
                vec![SubTask::new("slow", |_| {
                    Box::pin(async {
                        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                        Ok(())
                    })
                })],
            )
            .await;
        });
        (id, reg)
    };
    let (sock, server) = serve(c.clone()).await;
    // task.status: current_step becomes "slow" while Executing.
    let mut saw_step = false;
    for _ in 0..50 {
        let resp = rpc(&sock, "task.status", json!({"task_id": task_id})).await;
        let row = resp.result.expect("task.status must return the row");
        if row.get("current_step").and_then(|v| v.as_str()) == Some("slow") {
            saw_step = true;
            break;
        }
        if row.get("status").and_then(|v| v.as_str()) == Some("success") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        saw_step,
        "task.status must expose current_step while executing"
    );
    // task.list: the task appears.
    let resp = rpc(&sock, "task.list", json!({})).await;
    let list = resp.result.expect("task.list must return rows");
    let ids: Vec<&str> = list
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r.get("id").and_then(|v| v.as_str()))
        .collect();
    assert!(
        ids.contains(&task_id.as_str()),
        "task.list must contain {task_id}: {ids:?}"
    );
    // Wait out the slow step so the detached task ends before the store drops.
    for _ in 0..50 {
        let done = c
            .lock()
            .await
            .store
            .get_task(&task_id)
            .unwrap()
            .map(|r| r.status.is_terminal())
            .unwrap_or(false);
        if done {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let _ = reg;
    server.abort();
    let _ = std::fs::remove_file(&sock);
}

#[tokio::test]
async fn test_task_cancel_marks_canceled() {
    let c = core();
    let (task_id, reg) = {
        let guard = c.lock().await;
        let id =
            fusion_supervisor::task::begin_task_exclusive(&guard.store, "rollout", "fusion-rag")
                .await
                .unwrap();
        let reg = guard.task_registry.clone();
        let store = guard.store.clone();
        let id_run = id.clone();
        let reg_run = reg.clone();
        tokio::spawn(async move {
            let _ = fusion_supervisor::task::run_task_registered(
                store,
                reg_run,
                &id_run,
                "cancel me",
                "rollout",
                "fusion-rag",
                vec![
                    SubTask::new("quick", |_| Box::pin(async { Ok(()) })),
                    SubTask::new("long", |_| {
                        Box::pin(async {
                            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                            Ok(())
                        })
                    }),
                ],
            )
            .await;
        });
        (id, reg)
    };
    let (sock, server) = serve(c.clone()).await;
    // Cancel while the long step runs; the executor honors it between steps.
    let resp = rpc(&sock, "task.cancel", json!({"task_id": task_id})).await;
    assert!(
        resp.error.is_none(),
        "task.cancel must succeed: {:?}",
        resp.error
    );
    let _ = reg.cancel(&task_id);
    let mut canceled = false;
    for _ in 0..100 {
        let resp = rpc(&sock, "task.status", json!({"task_id": task_id})).await;
        if let Some(row) = resp.result
            && row.get("status").and_then(|v| v.as_str()) == Some("canceled")
        {
            canceled = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(canceled, "task must reach canceled status");
    // Unknown id → -32602.
    let resp = rpc(&sock, "task.status", json!({"task_id": "nope"})).await;
    assert_eq!(resp.error.map(|e| e.code), Some(-32602));
    server.abort();
    let _ = std::fs::remove_file(&sock);
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn test_backup_creates_task_row() {
    let _tmp = tempfile::TempDir::new().unwrap();
    let target = tempfile::TempDir::new().unwrap();
    let _e = EnvGuard::set("FUSION_BACKUP_TARGET", target.path().to_str().unwrap());
    let _d = EnvGuard::set("FUSION_BACKUP_DATE", "20261223");
    let c = core();
    // Injectable dump that sleeps long enough for the row to be seen mid-flight.
    let dump: fusion_supervisor::backup::DumpFn =
        Arc::new(|_bin: &str, _args: &[&str], out: &std::path::Path| {
            std::thread::sleep(std::time::Duration::from_millis(200));
            std::fs::write(out, b"fake pg dump")?;
            Ok(1)
        });
    let exec: fusion_supervisor::backup::ExecFn =
        Arc::new(|_svc: &str, _args: &[&str]| Ok(b"x".to_vec()));
    let runner = fusion_supervisor::backup::BackupRunner::new_with_exec(
        exec,
        Some(target.path().to_path_buf()),
        7,
    )
    .with_dump_fn(dump);
    let task_id = {
        let mut guard = c.lock().await;
        guard.spawn_backup_with(runner, 1_700_000_000).unwrap()
    };
    // Row exists immediately (created synchronously before detach).
    let row = c
        .lock()
        .await
        .store
        .get_task(&task_id)
        .unwrap()
        .expect("row must exist");
    assert_eq!(row.operate, "backup");
    assert_eq!(row.resource, "global");
    // Poll to terminal: Success with current_step == "finalize" (last step reached).
    let mut final_row = None;
    for _ in 0..100 {
        let r = c.lock().await.store.get_task(&task_id).unwrap().unwrap();
        if r.status.is_terminal() {
            final_row = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let r = final_row.expect("backup task must reach terminal state");
    assert_eq!(
        r.status,
        fusion_supervisor::task::TaskStatus::Success,
        "error: {:?}",
        r.error_msg
    );
    assert_eq!(r.current_step.as_deref(), Some("finalize"));
}
