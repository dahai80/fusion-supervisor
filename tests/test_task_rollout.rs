// Rollout-as-task: RPC rollout returns task_id immediately, the four subtasks
// (drain→stop_and_verify→invoke_start→prewarm) run detached and persist progress;
// a second rollout on the same service is rejected while the first is Executing.
use fusion_supervisor::manifest::{Layer, ServiceDef};
use fusion_supervisor::probe::{ProbeResult, UnhealthyReason};
use fusion_supervisor::rpc::client::RpcClient;
use fusion_supervisor::rpc::schema::{RpcRequest, RpcResponse};
use fusion_supervisor::supervisor::SupervisorCore;
use fusion_supervisor::task::TaskStatus;
use serde_json::{Value, json};
use std::sync::Arc;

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

fn cfg(prewarm_timeout: u64) -> fusion_supervisor::config::Config {
    fusion_supervisor::config::Config {
        max_concurrent_start: 2,
        start_timeout_sec: 5,
        rollout_prewarm_timeout_sec: prewarm_timeout,
        ..fusion_supervisor::config::Config::default()
    }
}

async fn rpc_call(client: &mut RpcClient, method: &str, params: Value, id: i64) -> RpcResponse {
    let req = RpcRequest {
        jsonrpc: "2.0".into(),
        method: method.into(),
        params,
        id,
    };
    client.call(req).await.unwrap()
}

async fn serve(
    core: SupervisorCore,
) -> (
    Arc<tokio::sync::Mutex<SupervisorCore>>,
    String,
    tokio::task::JoinHandle<()>,
) {
    let core_arc = Arc::new(tokio::sync::Mutex::new(core));
    // Unique per call: parallel tests in one process share the pid, and a reused
    // UDS path lets the second bind steal the first server's socket.
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let sock = format!(
        "/tmp/fusion-sv-task-rollout-{}-{seq}.sock",
        std::process::id()
    );
    let _ = std::fs::remove_file(&sock);
    let core_serve = core_arc.clone();
    let sock_clone = sock.clone();
    let server = tokio::spawn(async move {
        let _ = fusion_supervisor::rpc::server::serve(core_serve, &sock_clone, None).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    (core_arc, sock, server)
}

#[tokio::test]
async fn test_task_rollout_creates_task_row_and_reaches_success() {
    // Probe sequence: Unhealthy lets stop_and_verify pass (old process died),
    // Healthy lets prewarm succeed on its first round.
    let q: Arc<std::sync::Mutex<std::collections::VecDeque<ProbeResult>>> =
        Arc::new(std::sync::Mutex::new(
            [
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                },
                ProbeResult::Healthy { latency_ms: 1 },
            ]
            .into_iter()
            .collect(),
        ));
    let qc = q.clone();
    let core = SupervisorCore::new_with_fns(
        vec![def("fusion-rag", 11436)],
        cfg(15),
        move |_: &fusion_supervisor::probe::ProbeSpec| {
            qc.lock()
                .unwrap()
                .pop_front()
                .unwrap_or(ProbeResult::Healthy { latency_ms: 1 })
        },
        |_, _, _| Ok(()),
    );
    let (core_arc, sock, server) = serve(core).await;
    // Drain step requires the runner to be Healthy/Starting/Unhealthy; default is Stopped.
    core_arc.lock().await.runners[0].state = fusion_supervisor::supervisor::runner::State::Healthy;
    let mut client = RpcClient::connect(&sock).await.unwrap();
    let resp = rpc_call(&mut client, "rollout", json!({"service": "fusion-rag"}), 1).await;
    let task_id = resp
        .result
        .as_ref()
        .and_then(|r| r.get("task_id"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    assert!(
        task_id.is_some(),
        "rollout response must carry task_id, got {:?}",
        resp.result
    );
    let task_id = task_id.unwrap();
    // Poll the persisted row (through the same store the daemon writes) until terminal.
    let mut terminal = None;
    for _ in 0..100 {
        let row = core_arc
            .lock()
            .await
            .store
            .get_task(&task_id)
            .unwrap()
            .unwrap();
        if row.status.is_terminal() {
            terminal = Some(row);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let row = terminal.expect("rollout task must reach a terminal state");
    assert_eq!(
        row.status,
        TaskStatus::Success,
        "error: {:?}",
        row.error_msg
    );
    assert_eq!(row.operate, "rollout");
    assert_eq!(row.resource, "fusion-rag");
    assert_eq!(row.current_step.as_deref(), Some("prewarm"));
    server.abort();
    let _ = std::fs::remove_file(&sock);
}

#[tokio::test]
async fn test_task_rollout_rejects_concurrent_same_service() {
    // Keep the first rollout in prewarm long enough (Unhealthy probes) that the
    // second call lands while the task row is still Executing.
    let q: Arc<std::sync::Mutex<std::collections::VecDeque<ProbeResult>>> =
        Arc::new(std::sync::Mutex::new(
            [
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                },
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                },
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                },
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                },
                ProbeResult::Healthy { latency_ms: 1 },
            ]
            .into_iter()
            .collect(),
        ));
    let qc = q.clone();
    let core = SupervisorCore::new_with_fns(
        vec![def("fusion-rag", 11436)],
        cfg(20),
        move |_: &fusion_supervisor::probe::ProbeSpec| {
            qc.lock()
                .unwrap()
                .pop_front()
                .unwrap_or(ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                })
        },
        |_, _, _| Ok(()),
    );
    let (core_arc, sock, server) = serve(core).await;
    // Drain step requires the runner to be Healthy/Starting/Unhealthy; default is Stopped.
    core_arc.lock().await.runners[0].state = fusion_supervisor::supervisor::runner::State::Healthy;
    let mut client = RpcClient::connect(&sock).await.unwrap();
    let first = rpc_call(&mut client, "rollout", json!({"service": "fusion-rag"}), 1).await;
    assert!(
        first.error.is_none(),
        "first rollout must be accepted: {:?}",
        first.error
    );
    let second = rpc_call(&mut client, "rollout", json!({"service": "fusion-rag"}), 2).await;
    let err = second
        .error
        .expect("second concurrent rollout must be rejected");
    assert_eq!(err.code, -32000);
    assert!(
        err.message.contains("task already executing"),
        "error must name the conflict: {}",
        err.message
    );
    // Different service is not blocked by the first task.
    let third = rpc_call(&mut client, "rollout", json!({"service": "fusion-mlx"}), 3).await;
    assert!(
        third
            .error
            .as_ref()
            .map(|e| e.message.contains("unknown service"))
            .unwrap_or(false),
        "different service must not hit the exclusion (unknown service expected here): {:?}",
        third.error
    );
    // Let the first rollout finish or abort cleanly; store must still be readable.
    let _ = core_arc.lock().await.store.list_tasks(10);
    server.abort();
    let _ = std::fs::remove_file(&sock);
}

#[tokio::test]
async fn test_task_rollout_cancel_runs_drain_rollback_and_alerts() {
    // Always-Unhealthy probes keep prewarm looping until the operator cancels.
    // Cancel mid-prewarm must: mark the row Canceled, run the drain-step
    // rollback (start re-invoked — down-sticky Stopped must not persist), and
    // record the RolloutCanceled alert event.
    let starts: Arc<std::sync::atomic::AtomicUsize> =
        Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sc = starts.clone();
    let core = SupervisorCore::new_with_fns(
        vec![def("fusion-rag", 11436)],
        cfg(30),
        move |_: &fusion_supervisor::probe::ProbeSpec| ProbeResult::Unhealthy {
            reason: UnhealthyReason::ConnectionRefused,
        },
        move |_, verb, _| {
            // invoke_start on this service maps to a single "restart" verb call;
            // stop_and_verify may issue "stop" verbs — count starts only.
            if verb == "restart" {
                sc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(())
        },
    );
    let (core_arc, sock, server) = serve(core).await;
    core_arc.lock().await.runners[0].state = fusion_supervisor::supervisor::runner::State::Healthy;
    let mut client = RpcClient::connect(&sock).await.unwrap();
    let resp = rpc_call(&mut client, "rollout", json!({"service": "fusion-rag"}), 1).await;
    let task_id = resp
        .result
        .as_ref()
        .and_then(|r| r.get("task_id"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .expect("rollout response must carry task_id");

    // Wait until the executor reached prewarm (registered + mid-flight).
    let mut in_prewarm = false;
    for _ in 0..200 {
        let step = core_arc
            .lock()
            .await
            .store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .current_step;
        if step.as_deref() == Some("prewarm") {
            in_prewarm = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(in_prewarm, "task must reach prewarm before cancel");

    let cancel = rpc_call(&mut client, "task.cancel", json!({"task_id": task_id}), 2).await;
    assert!(
        cancel.error.is_none(),
        "cancel must be accepted: {:?}",
        cancel.error
    );

    // Poll to terminal.
    let mut row = None;
    for _ in 0..100 {
        let r = core_arc
            .lock()
            .await
            .store
            .get_task(&task_id)
            .unwrap()
            .unwrap();
        if r.status.is_terminal() {
            row = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let row = row.expect("task must reach terminal state after cancel");
    assert_eq!(
        row.status,
        TaskStatus::Canceled,
        "canceled rollout row must end Canceled, got {} ({})",
        row.status.as_str(),
        row.error_msg.unwrap_or_default()
    );

    // Rollback ran: invoke_start (1) + drain rollback re-invoke (2+).
    let n = starts.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        n >= 2,
        "drain rollback must re-invoke start after cancel, saw {n} starts"
    );

    // RolloutCanceled alert landed in the event table.
    let events = core_arc.lock().await.store.recent_events_all(50).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.kind == "RolloutCanceled" && e.service == "fusion-rag"),
        "RolloutCanceled event must be recorded, events: {:?}",
        events.iter().map(|e| &e.kind).collect::<Vec<_>>()
    );
    server.abort();
    let _ = std::fs::remove_file(&sock);
}
