use fusion_supervisor::manifest::{Layer, ServiceDef};
use fusion_supervisor::probe::ProbeResult;
use fusion_supervisor::rpc::server::dispatch_http_with_checker;
use fusion_supervisor::supervisor::{SupervisorCore, runner::State};
use serde_json::{Value, json};
use std::sync::Arc;

fn def(name: &str, port: u16) -> ServiceDef {
    ServiceDef {
        name: name.into(),
        port,
        repo_dir: name.into(),
        purpose: "test".into(),
        fixed: true,
        managed: true,
        boot_tier: fusion_supervisor::manifest::BootTier::T0,
        layer: Layer::Core,
    }
}

fn core() -> Arc<tokio::sync::Mutex<SupervisorCore>> {
    Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![
            def("fusion-agent-studio", 11460),
            def("fusion-cowork", 11438),
        ],
        fusion_supervisor::config::Config::default(),
        |_| ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )))
}

async fn call(
    core: &Arc<tokio::sync::Mutex<SupervisorCore>>,
    method: &str,
    params: Value,
    checker: fusion_supervisor::active_work::ActiveWorkChecker,
) -> fusion_supervisor::rpc::schema::RpcResponse {
    dispatch_http_with_checker(
        method,
        params,
        core,
        &None,
        &Arc::new(tokio::sync::Mutex::new(None)),
        checker,
    )
    .await
}

fn refusal(response: &fusion_supervisor::rpc::schema::RpcResponse) -> String {
    response
        .error
        .as_ref()
        .expect("operation must refuse")
        .message
        .clone()
}

#[tokio::test]
async fn test_issue232_active_work_zero_sessions_permits_drain() {
    let core = core();
    core.lock().await.runners[0].state = State::Healthy;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let response = call(
        &core,
        "drain",
        json!({"service": "fusion-agent-studio"}),
        Arc::new(move |service| {
            assert_eq!(service, "fusion-agent-studio");
            observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(0)
        }),
    )
    .await;
    assert!(
        response.error.is_none(),
        "zero sessions permits drain: {:?}",
        response.error
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(core.lock().await.runners[0].state, State::Draining);
}

#[tokio::test]
async fn test_issue232_active_work_positive_sessions_refuses_before_mutation() {
    for (method, operation) in [
        ("restart", "restart"),
        ("drain", "drain"),
        ("rollout", "rollout"),
    ] {
        let core = core();
        core.lock().await.runners[0].state = State::Healthy;
        let response = call(
            &core,
            method,
            json!({"service": "fusion-agent-studio"}),
            Arc::new(|_| Ok(3)),
        )
        .await;
        let message = refusal(&response);
        assert!(
            message.starts_with(&format!("{operation} refused")),
            "{message}"
        );
        assert!(message.contains("3 active sessions"), "{message}");
        assert_eq!(
            core.lock().await.runners[0].state,
            State::Healthy,
            "{method} mutated state"
        );
    }
}

#[tokio::test]
async fn test_issue232_active_work_unavailable_refuses_all_disruptive_operations() {
    for method in ["restart", "drain", "rollout"] {
        let core = core();
        core.lock().await.runners[0].state = State::Healthy;
        let response = call(
            &core,
            method,
            json!({"service": "fusion-agent-studio"}),
            Arc::new(|_| Err("daemon.active_sessions unsupported".into())),
        )
        .await;
        let message = refusal(&response);
        assert!(
            message.contains("active-work inspection unavailable"),
            "{message}"
        );
        assert!(message.contains("fail-closed"), "{message}");
        assert!(
            message.contains("docs/agent-studio-recovery.md"),
            "{message}"
        );
        assert_eq!(core.lock().await.runners[0].state, State::Healthy);
    }
}

#[tokio::test]
async fn test_issue232_active_work_drain_all_refuses_before_fleet_mutation() {
    let core = core();
    let response = call(&core, "drain", json!({}), Arc::new(|_| Ok(1))).await;
    assert!(refusal(&response).contains("1 active sessions"));
    let core = core.lock().await;
    assert!(
        core.runners
            .iter()
            .all(|runner| runner.state != State::Draining)
    );
}

#[tokio::test]
async fn test_issue232_active_work_checker_runs_before_core_lock() {
    let core = core();
    let held = core.clone();
    let guard = held.lock().await;
    let waiter = tokio::spawn(async move {
        call(
            &core,
            "drain",
            json!({"service": "fusion-agent-studio"}),
            Arc::new(|_| Err("inspection unavailable".into())),
        )
        .await
    });
    let response = tokio::time::timeout(std::time::Duration::from_millis(250), waiter)
        .await
        .expect("checker blocked on the supervisor core lock")
        .unwrap();
    assert!(refusal(&response).contains("inspection unavailable"));
    drop(guard);
}

#[tokio::test]
async fn test_issue232_active_work_other_services_not_gated() {
    let core = core();
    core.lock().await.runners[1].state = State::Healthy;
    let response = call(
        &core,
        "drain",
        json!({"service": "fusion-cowork"}),
        Arc::new(|_| panic!("unaffected services must not query agent-studio sessions")),
    )
    .await;
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(core.lock().await.runners[1].state, State::Draining);
}

#[tokio::test]
async fn test_issue232_active_work_automatic_recovery_never_queries_sessions() {
    let core = SupervisorCore::new_with_fns(
        vec![def("fusion-agent-studio", 11460)],
        fusion_supervisor::config::Config::default(),
        |_| ProbeResult::Unhealthy {
            reason: fusion_supervisor::probe::UnhealthyReason::UdsConnectFailed,
        },
        |_, _, _| Ok(()),
    );
    let core = Arc::new(tokio::sync::Mutex::new(core));
    let response = call(
        &core,
        "drain",
        json!({"service": "fusion-agent-studio"}),
        Arc::new(|_| Err("automatic recovery does not inspect active sessions".into())),
    )
    .await;
    assert!(response.error.is_some());
    let mut core = core.lock().await;
    core.runners[0].state = State::Unhealthy;
    core.runners[0].fail_streak = 2;
    core.tick_all(100).await;
    assert_eq!(core.runners[0].restart_after, Some(101));
    core.tick_all(101).await;
    assert_eq!(core.runners[0].state, State::Restarting);
}

#[cfg(unix)]
#[tokio::test]
async fn test_issue232_active_work_real_socket_timeout_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("studio.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let _stream = std::os::unix::net::UnixStream::connect(&socket).unwrap();
    let checker = fusion_supervisor::active_work::socket_checker(socket);
    let core = core();
    let started = std::time::Instant::now();
    let response = call(
        &core,
        "drain",
        json!({"service": "fusion-agent-studio"}),
        checker,
    )
    .await;
    assert!(refusal(&response).contains("timed out or failed"));
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

#[cfg(unix)]
#[test]
fn test_issue232_active_work_peer_uid_must_match_current_user() {
    let (stream, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
    assert!(fusion_supervisor::active_work::peer_uid_matches(
        &stream,
        unsafe { libc::geteuid() }
    ));
    let other_uid = unsafe { libc::geteuid() }.wrapping_add(1);
    assert!(!fusion_supervisor::active_work::peer_uid_matches(
        &stream, other_uid
    ));
}

#[cfg(unix)]
#[test]
fn test_issue232_active_work_peer_uid_failure_refuses() {
    let error = fusion_supervisor::active_work::validate_peer_uid(Err(std::io::Error::new(
        std::io::ErrorKind::Other,
        "credentials unavailable",
    )))
    .unwrap_err();
    assert!(error.contains("peer uid unavailable"));
    assert!(!error.contains("credentials unavailable"));
}
