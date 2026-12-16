use fusion_supervisor::config::Config;
use fusion_supervisor::manifest::{BootTier, Layer, ServiceDef};
use fusion_supervisor::probe::{ProbeResult, ProbeSpec, probe};
use fusion_supervisor::supervisor::{SupervisorCore, runner::State};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Fixture {
    child: Option<std::process::Child>,
    socket: String,
    wedged: bool,
}

impl Fixture {
    fn spawn_process(socket: &str, wedged: bool) -> std::process::Child {
        let _ = std::fs::remove_file(socket);
        std::process::Command::new("python3")
            .args(["-I", "-u", "-c", FIXTURE_SOURCE, socket])
            .env("FUSION_TEST_UDS_WEDGED", if wedged { "1" } else { "0" })
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap()
    }

    async fn spawn(socket: String, wedged: bool) -> Self {
        let child = Self::spawn_process(&socket, wedged);
        let mut fixture = Self {
            child: Some(child),
            socket,
            wedged,
        };
        for _ in 0..50 {
            if wedged {
                let connected = tokio::net::UnixStream::connect(&fixture.socket)
                    .await
                    .is_ok();
                if connected {
                    return fixture;
                }
            } else if matches!(
                probe(&ProbeSpec::uds(&fixture.socket)).await,
                ProbeResult::Healthy { .. }
            ) {
                return fixture;
            }
            if let Some(status) = fixture.child.as_mut().unwrap().try_wait().unwrap() {
                panic!("fixture exited early: {status}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("fixture did not become healthy at {}", fixture.socket);
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    fn restart(&mut self) {
        self.stop();
        self.wedged = false;
        self.child = Some(Self::spawn_process(&self.socket, self.wedged));
    }

    fn kill_recorded_pid(&mut self) {
        let pid = self.pid();
        let status = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .unwrap();
        assert!(
            status.success(),
            "failed to kill recorded fixture pid {pid}"
        );
        self.child.take().unwrap().wait().unwrap();
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_file(&self.socket);
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop();
    }
}

const FIXTURE_SOURCE: &str = r#"
import os
import signal
import socket
import sys

path = sys.argv[1]
try:
    os.unlink(path)
except FileNotFoundError:
    pass
server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
server.bind(path)
server.listen()
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
while True:
    conn, _ = server.accept()
    with conn:
        conn.recv(4096)
        if os.environ.get("FUSION_TEST_UDS_WEDGED") != "1":
            conn.sendall(b'{"jsonrpc":"2.0","result":"pong","id":1}\n')
"#;

async fn recover_fixture(wedged: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("uds.sock").to_str().unwrap().to_owned();
    let fixture = Arc::new(Mutex::new(Fixture::spawn(socket.clone(), wedged).await));
    let killed_pid = fixture.lock().unwrap().pid();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let calls_start = calls.clone();
    let fixture_start = fixture.clone();
    let socket_for_probe = socket.clone();
    let mut core = SupervisorCore::new_with_fns(
        vec![ServiceDef {
            name: "uds-issue220-fixture".into(),
            port: 0,
            repo_dir: "uds-issue220-fixture".into(),
            purpose: "isolated UDS crash recovery".into(),
            fixed: false,
            managed: true,
            boot_tier: BootTier::T2,
            layer: Layer::App,
        }],
        Config::default(),
        move |_: &ProbeSpec| {
            let spec = ProbeSpec::uds(&socket_for_probe);
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(probe(&spec)))
        },
        move |svc, verb, _| {
            assert_eq!(svc, "uds-issue220-fixture");
            calls_start.lock().unwrap().push(verb.to_owned());
            match verb {
                "restart" => fixture_start.lock().unwrap().restart(),
                other => anyhow::bail!("unexpected verb {other}"),
            }
            Ok(())
        },
    );
    core.runners[0].state = State::Healthy;

    core.drive(100).await;
    core.drive(102).await;
    core.drive(104).await;
    assert!(
        calls.lock().unwrap().is_empty(),
        "healthy fixture must not restart"
    );

    fixture.lock().unwrap().kill_recorded_pid();
    core.runners[0].state = State::Healthy;
    core.runners[0].fail_streak = 0;
    core.runners[0].restart_after = None;
    core.drive(106).await;
    core.drive(108).await;
    assert!(
        calls.lock().unwrap().is_empty(),
        "two failures must not restart"
    );
    core.drive(110).await;
    assert!(calls.lock().unwrap().is_empty(), "backoff must not restart");
    core.drive(111).await;
    assert_eq!(core.runners[0].policy.crash_count(), 1);
    assert_eq!(
        *calls.lock().unwrap(),
        vec!["restart"],
        "restart must run once"
    );

    for _ in 0..50 {
        if matches!(
            probe(&ProbeSpec::uds(&socket)).await,
            ProbeResult::Healthy { .. }
        ) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    core.drive(112).await;
    assert!(matches!(core.runners[0].state, State::Healthy));
    let restarted_pid = fixture.lock().unwrap().pid();
    assert_ne!(restarted_pid, killed_pid);

    for now in [114, 116, 118, 120, 122, 124] {
        core.drive(now).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(fixture.lock().unwrap().pid(), restarted_pid);
    assert_eq!(core.runners[0].policy.crash_count(), 0);
    assert_eq!(
        *calls.lock().unwrap(),
        vec!["restart"],
        "no healthy restart loop"
    );

    let events = core.store.recent_events_all(100).unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "AutoRestart")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "ServiceBack")
            .count(),
        1
    );
    assert!(events.iter().any(|event| {
        event.kind == "ServiceDown"
            && event.detail.contains(if wedged {
                "UdsBadReply"
            } else {
                "UdsConnectFailed"
            })
    }));
    tracing::info!(
        wedged,
        killed_pid,
        restarted_pid,
        "isolated UDS crash recovery passed"
    );
    fixture.lock().unwrap().stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_issue220_real_uds_killed_pid_auto_restarts() {
    recover_fixture(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_issue220_real_uds_wedged_daemon_auto_restarts() {
    recover_fixture(true).await;
}
