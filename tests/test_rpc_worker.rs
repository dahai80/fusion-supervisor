// issue #238: worker.* RPC face e2e — real UDS server + real client driving the
// staged worker DAG (worker.up / worker.list / worker.down). HOME is routed to a
// temp dir so the guard-shell pid/log/rc files never touch the real ~/.fusion-sv.
use fusion_supervisor::config::{Config, WorkerConfig, WorkerReadiness};
use fusion_supervisor::rpc::client::RpcClient;
use fusion_supervisor::rpc::schema::RpcRequest;
use fusion_supervisor::supervisor::SupervisorCore;
use serde_json::json;
use std::sync::{Mutex, OnceLock};

thread_local! {
    static ENV_LOCK_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
struct EnvLockGuard {
    _inner: Option<std::sync::MutexGuard<'static, ()>>,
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
    fn set(key: &'static str, val: &std::path::Path) -> Self {
        let lock = env_lock();
        let prev = std::env::var(key).ok();
        unsafe { std::env::set_var(key, val.display().to_string()) };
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

fn worker(name: &str, depends_on: &[&str]) -> WorkerConfig {
    WorkerConfig {
        name: name.to_string(),
        cmd: "/bin/sleep".to_string(),
        args: vec!["6".to_string()],
        env: vec![],
        cwd: None,
        memory_limit_mb: 0,
        readiness: WorkerReadiness::Http { url: String::new() },
        depends_on: depends_on.iter().map(|s| s.to_string()).collect(),
        recycle_exit_code: None,
    }
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let parent = path.parent().unwrap_or(std::path::Path::new("."));
    if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
        let _ = std::fs::remove_file(parent.join(format!("{stem}.db-wal")));
        let _ = std::fs::remove_file(parent.join(format!("{stem}.db-shm")));
    }
}

#[tokio::test]
async fn test_issue238_worker_rpc_up_list_down() {
    let dir = std::env::temp_dir().join(format!("issue238-rpc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let pids = dir.join(".fusion-sv/pids");
    let logs = dir.join(".fusion-sv/logs");
    std::fs::create_dir_all(&pids).unwrap();
    std::fs::create_dir_all(&logs).unwrap();
    let _home = EnvGuard::set("HOME", &dir);

    let cfg = Config {
        db_path: dir.join("history.db"),
        workers: vec![worker("stage-a", &[]), worker("stage-b", &["stage-a"])],
        ..Config::default()
    };
    let core = SupervisorCore::new_with_fns(
        vec![],
        cfg.clone(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        move |_svc, _verb, _env| Ok(()),
    );
    let sock = format!("/tmp/fusion-sv-worker-{}.sock", std::process::id());
    let _ = std::fs::remove_file(&sock);
    let core = std::sync::Arc::new(tokio::sync::Mutex::new(core));
    let server_core = core.clone();
    let sock_clone = sock.clone();
    tokio::spawn(async move {
        let _ = fusion_supervisor::rpc::server::serve(server_core, &sock_clone, None).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut client = RpcClient::connect(&sock).await.unwrap();

    // 1. unknown worker name → fail-loud error, nothing started
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.up".into(),
            params: json!({"service": "no-such-worker"}),
            id: 1,
        })
        .await
        .unwrap();
    assert!(resp.error.is_some(), "unknown worker must error");

    // 2. full DAG staged (no service param): deps first, all ready
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.up".into(),
            params: json!({}),
            id: 2,
        })
        .await
        .unwrap();
    let started = resp.result.expect("worker.up ok");
    let started = started["started"].as_array().unwrap();
    assert_eq!(started.len(), 2, "both workers started: {started:?}");
    assert!(started.iter().all(|s| s["ready"] == json!(true)));

    // 3. worker.list shows ready state for both
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.list".into(),
            params: json!({}),
            id: 3,
        })
        .await
        .unwrap();
    let rows = resp.result.unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r["state"] == json!("ready")));
    assert!(rows.iter().all(|r| r["pid"].is_u64()));

    // 4. worker.down requires a service param
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.down".into(),
            params: json!({}),
            id: 4,
        })
        .await
        .unwrap();
    assert_eq!(resp.error.unwrap().code, -32602);

    // 5. worker.down stops the worker (state settles on the next list)
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.down".into(),
            params: json!({"service": "stage-b"}),
            id: 5,
        })
        .await
        .unwrap();
    assert!(resp.result.is_some(), "worker.down ok");

    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.list".into(),
            params: json!({}),
            id: 6,
        })
        .await
        .unwrap();
    let rows = resp.result.unwrap();
    let b = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == json!("stage-b"))
        .unwrap()
        .clone();
    assert_eq!(b["state"], json!("stopped"), "stopped worker reported");

    // cleanup: stop the remaining worker tree, remove temp state
    let _ = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "worker.down".into(),
            params: json!({"service": "stage-a"}),
            id: 7,
        })
        .await;
    let _ = std::fs::remove_file(&sock);
    cleanup_db(&cfg.db_path);
    let _ = std::fs::remove_dir_all(&dir);
}
