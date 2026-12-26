// issue #238: worker runtime — state tracking and exec/readiness primitives
// for the duplex worker DAG. Pure decision logic here follows the repo's
// deterministic-test convention (injected timestamps); the staged bring-up
// executor and the tick-side dead/restart flow are consumed by
// SupervisorCore (prepare/finish off-lock, same lock discipline as pending
// execs).
use anyhow::{Result, bail};

use crate::config::{WorkerConfig, WorkerReadiness};
use crate::workers::{WorkerExit, classify_exit, rc_path, worker_start_cmd, worker_stop_cmd};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WState {
    Idle,
    Starting,
    Ready,
    Stopped,
    Failed,
}

#[derive(Debug, Clone)]
pub struct WorkerRun {
    pub state: WState,
    pub pid: Option<u32>,
    pub restart_count: u32,
    pub restart_after: Option<u64>,
}

impl Default for WorkerRun {
    fn default() -> Self {
        Self {
            state: WState::Idle,
            pid: None,
            restart_count: 0,
            restart_after: None,
        }
    }
}

// Recycle restarts immediately (fresh state, by design of RECYCLE_EXIT);
// crashes back off 5s; a worker that dies this way more than CRASH_CAP times
// in a row is marked Failed (needs manual `fusion-sv worker up <name>`).
pub const WORKER_CRASH_CAP: u32 = 10;
pub const WORKER_RECYCLE_DELAY_SEC: u64 = 1;
pub const WORKER_CRASH_DELAY_SEC: u64 = 5;

#[derive(Debug, PartialEq, Eq)]
pub enum DeadDecision {
    ScheduleRestart { delay_sec: u64, recycle: bool },
    MarkStopped,
    CapHit,
}

// Pure: apply a worker-death observation to the run state and decide what the
// tick should do. `run.restart_count` counts consecutive crash restarts and
// resets on any ready transition.
pub fn on_worker_dead(run: &mut WorkerRun, exit: WorkerExit, now_ts: u64) -> DeadDecision {
    match exit {
        WorkerExit::Clean => {
            run.state = WState::Stopped;
            run.pid = None;
            run.restart_count = 0;
            DeadDecision::MarkStopped
        }
        WorkerExit::Recycle => {
            run.restart_after = Some(now_ts + WORKER_RECYCLE_DELAY_SEC);
            run.pid = None;
            DeadDecision::ScheduleRestart {
                delay_sec: WORKER_RECYCLE_DELAY_SEC,
                recycle: true,
            }
        }
        WorkerExit::Crash => {
            run.restart_count += 1;
            run.pid = None;
            if run.restart_count > WORKER_CRASH_CAP {
                run.state = WState::Failed;
                run.restart_after = None;
                return DeadDecision::CapHit;
            }
            run.restart_after = Some(now_ts + WORKER_CRASH_DELAY_SEC);
            DeadDecision::ScheduleRestart {
                delay_sec: WORKER_CRASH_DELAY_SEC,
                recycle: false,
            }
        }
    }
}

// Read the exit code the guard shell wrote to the rc sidecar (None = missing
// or unparseable — the daemon died before the shell could record it).
pub fn read_rc_exit_at(path: &std::path::Path) -> Option<i32> {
    let body = std::fs::read_to_string(path).ok()?;
    body.trim().parse::<i32>().ok()
}

pub fn read_rc_exit(name: &str) -> Option<i32> {
    read_rc_exit_at(&rc_path(name))
}

// Process-alive check over the supervisor pidfile (kill -0 semantics, pass-open).
pub fn worker_pid_alive(name: &str) -> bool {
    let pid_file = crate::start_map::pid_path(&format!("worker-{name}"));
    let Some(body) = std::fs::read_to_string(pid_file).ok() else {
        return false;
    };
    match body.trim().parse::<i32>() {
        Ok(pid) => unsafe { libc::kill(pid, 0) == 0 },
        Err(_) => false,
    }
}

// Blocking readiness poll: empty readiness url/path = process-alive only
// (pidfile); Http = 2xx body check on the full URL; Uds = probe ping on the
// socket path. Polls every 500ms up to timeout_sec; TCP port-open alone is
// never accepted (RFC contract).
pub fn worker_ready_blocking(w: &WorkerConfig, timeout_sec: u64) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_sec);
    loop {
        if ready_once(w) {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
}

fn ready_once(w: &WorkerConfig) -> bool {
    match &w.readiness {
        WorkerReadiness::Http { url } if !url.trim().is_empty() => match parse_http_url(url) {
            Some((port, path)) => probe_http_ok(port, &path),
            None => false,
        },
        WorkerReadiness::Uds { path } if !path.trim().is_empty() => probe_uds_ok(path),
        _ => worker_pid_alive(&w.name),
    }
}

// Full-URL HTTP readiness: parse "http://host:port/path" into port + path and
// probe with the shared no_proxy client (loopback probing must not depend on
// machine proxy state, issue #150).
fn parse_http_url(url: &str) -> Option<(u16, String)> {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))?;
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].to_string()),
        None => (rest, "/".to_string()),
    };
    let port = match authority.rsplit_once(':') {
        Some((_, p)) => p.parse().ok()?,
        None => 80,
    };
    Some((port, path))
}

#[cfg(unix)]
fn probe_http_ok(port: u16, path: &str) -> bool {
    let spec = crate::probe::ProbeSpec::http_with_timeout(port, path, 2);
    matches!(
        tokio::task::block_in_place(|| tokio::runtime::Handle::try_current()
            .ok()
            .map(|h| h.block_on(async { crate::probe::probe(&spec).await }))),
        Some(crate::probe::ProbeResult::Healthy { .. })
    )
}

#[cfg(not(unix))]
fn probe_http_ok(_port: u16, _path: &str) -> bool {
    false
}

#[cfg(unix)]
fn probe_uds_ok(path: &str) -> bool {
    let spec = crate::probe::ProbeSpec::uds(path);
    matches!(
        tokio::task::block_in_place(|| tokio::runtime::Handle::try_current()
            .ok()
            .map(|h| h.block_on(async { crate::probe::probe(&spec).await }))),
        Some(crate::probe::ProbeResult::Healthy { .. })
    )
}

#[cfg(not(unix))]
fn probe_uds_ok(_path: &str) -> bool {
    false
}

// Spawn the guard shell detached (its own process group, like every other
// exec path) and return immediately — the shell outlives this call, runs the
// watchdog and writes the rc sidecar when the worker eventually exits.
pub fn exec_worker_start(w: &WorkerConfig, daemon_pid: u32) -> Result<()> {
    let cmd = worker_start_cmd(w, daemon_pid);
    let mut child = std::process::Command::new("bash")
        .arg("-c")
        .arg(&cmd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|e| anyhow::anyhow!("worker {} spawn failed: {e}", w.name))?;
    // Detach: the guard shell is a long-lived companion; leaking the handle
    // is intentional (no zombie — launchd re-parents it once we exit; while
    // the daemon lives, the shell is reaped by waitpid(-1) in the daemon's
    // runtime? No: std Child has no auto-reap. Use a detached reaper thread.)
    std::thread::spawn(move || {
        let _ = child.wait();
    });
    Ok(())
}

// Run the TERM->KILL escalation stop command synchronously (bounded ~5s).
pub fn exec_worker_stop(w: &WorkerConfig) -> Result<()> {
    let cmd = worker_stop_cmd(w);
    let out = std::process::Command::new("bash")
        .arg("-c")
        .arg(&cmd)
        .stdin(std::process::Stdio::null())
        .output()
        .map_err(|e| anyhow::anyhow!("worker {} stop failed: {e}", w.name))?;
    if !out.status.success() {
        bail!(
            "worker {} stop exit code={}: {}",
            w.name,
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(())
}

// Staged bring-up: for each topological stage, spawn every worker in the
// stage and block until all are ready (or timeout — later stages are then
// skipped, fail-loud). `gate` runs before each spawn (lease admission);
// Err = fail-closed, that worker is not started and its stage fails.
pub async fn up_staged(
    workers: &[WorkerConfig],
    daemon_pid: u32,
    readiness_timeout_sec: u64,
    gate: &(dyn Fn(&WorkerConfig) -> Result<()> + Sync),
) -> Result<Vec<(String, bool)>> {
    let stages = crate::workers::stage_order(workers)?;
    let mut results: Vec<(String, bool)> = Vec::new();
    for stage in &stages {
        for name in stage {
            let Some(w) = workers.iter().find(|w| &w.name == name) else {
                bail!("worker {name} vanished from config");
            };
            gate(w)?;
            let spawn_w = w.clone();
            let spawn_pid = daemon_pid;
            tokio::task::spawn_blocking(move || exec_worker_start(&spawn_w, spawn_pid))
                .await
                .map_err(|e| anyhow::anyhow!("worker {name} spawn task panicked: {e}"))??;
            let ready_w = w.clone();
            let ready = tokio::task::spawn_blocking(move || {
                worker_ready_blocking(&ready_w, readiness_timeout_sec)
            })
            .await
            .map_err(|e| anyhow::anyhow!("worker {name} readiness task panicked: {e}"))?;
            results.push((name.clone(), ready));
        }
        if results.iter().any(|(_, ready)| !ready) {
            bail!(
                "worker stage did not reach readiness, later stages skipped: {:?}",
                stage
            );
        }
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> WorkerRun {
        WorkerRun::default()
    }

    #[test]
    fn issue238_recycle_schedules_immediate_restart() {
        let mut r = run();
        let d = on_worker_dead(&mut r, WorkerExit::Recycle, 1000);
        assert_eq!(
            d,
            DeadDecision::ScheduleRestart {
                delay_sec: WORKER_RECYCLE_DELAY_SEC,
                recycle: true
            }
        );
        assert_eq!(r.restart_after, Some(1000 + WORKER_RECYCLE_DELAY_SEC));
        assert_eq!(r.restart_count, 0, "recycle does not burn crash budget");
    }

    #[test]
    fn issue238_crash_schedules_backoff_restart_and_counts() {
        let mut r = run();
        let d = on_worker_dead(&mut r, WorkerExit::Crash, 1000);
        assert_eq!(
            d,
            DeadDecision::ScheduleRestart {
                delay_sec: WORKER_CRASH_DELAY_SEC,
                recycle: false
            }
        );
        assert_eq!(r.restart_count, 1);
        assert_eq!(r.restart_after, Some(1000 + WORKER_CRASH_DELAY_SEC));
    }

    #[test]
    fn issue238_clean_exit_marks_stopped() {
        let mut r = run();
        r.state = WState::Ready;
        let d = on_worker_dead(&mut r, WorkerExit::Clean, 1000);
        assert_eq!(d, DeadDecision::MarkStopped);
        assert_eq!(r.state, WState::Stopped);
    }

    #[test]
    fn issue238_crash_cap_marks_failed() {
        let mut r = run();
        r.restart_count = WORKER_CRASH_CAP;
        let d = on_worker_dead(&mut r, WorkerExit::Crash, 1000);
        assert_eq!(d, DeadDecision::CapHit);
        assert_eq!(r.state, WState::Failed);
    }

    #[test]
    fn issue238_read_rc_exit_parses_sidecar() {
        let dir = std::env::temp_dir().join(format!("issue238-rc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("w.rc");
        std::fs::write(&p, "42\n").unwrap();
        assert_eq!(read_rc_exit_at(&p), Some(42));
        std::fs::write(&p, " 9 \n").unwrap();
        assert_eq!(read_rc_exit_at(&p), Some(9));
        std::fs::write(&p, "garbage").unwrap();
        assert_eq!(read_rc_exit_at(&p), None);
        assert_eq!(read_rc_exit_at(&dir.join("missing.rc")), None);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn issue238_read_rc_exit_missing_sidecar_is_none() {
        // No HOME trickery: rc_path for a name that was never started.
        assert_eq!(read_rc_exit("issue238-never-started-worker"), None);
    }
}
