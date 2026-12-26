// issue #238: worker runtime — state tracking and exec/readiness primitives
// for the duplex worker DAG. Pure decision logic here follows the repo's
// deterministic-test convention (injected timestamps); the staged bring-up
// executor and the tick-side dead/restart flow are consumed by
// SupervisorCore (prepare/finish off-lock, same lock discipline as pending
// execs).
use anyhow::{Result, bail};
use std::collections::HashMap;

use crate::config::{WorkerConfig, WorkerReadiness};
use crate::workers::{WorkerExit, classify_exit, rc_path, worker_start_cmd, worker_stop_cmd};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WState {
    Idle,
    Starting,
    Ready,
    // A restart is scheduled (backoff/recycle window); not re-detected as dead.
    Restarting,
    Stopped,
    Failed,
}

pub fn state_label(s: &WState) -> &'static str {
    match s {
        WState::Idle => "idle",
        WState::Starting => "starting",
        WState::Restarting => "restarting",
        WState::Ready => "ready",
        WState::Stopped => "stopped",
        WState::Failed => "failed",
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct WorkerStatusEntry {
    pub name: String,
    pub state: String,
    pub pid: Option<u32>,
    pub restart_count: u32,
    pub memory_limit_mb: u32,
}

#[derive(Debug, Clone)]
pub struct WorkerRun {
    pub state: WState,
    pub pid: Option<u32>,
    pub restart_count: u32,
    pub restart_after: Option<u64>,
    // issue #238: memory lease held for the worker slot (acquired at admission).
    // Held across recycle/crash restarts (same budget, avoids re-admission races);
    // released on clean exit, operator stop, and crash-cap failure.
    pub lease_id: Option<String>,
    pub fencing_token: Option<u64>,
}

impl Default for WorkerRun {
    fn default() -> Self {
        Self {
            state: WState::Idle,
            pid: None,
            restart_count: 0,
            restart_after: None,
            lease_id: None,
            fencing_token: None,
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
            run.state = WState::Restarting;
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
            run.state = WState::Restarting;
            DeadDecision::ScheduleRestart {
                delay_sec: WORKER_CRASH_DELAY_SEC,
                recycle: false,
            }
        }
    }
}

// Tick-side supervision state for the configured worker DAG. Lives on
// SupervisorCore; alive/rc readers are injected so tests stay deterministic
// without touching real pidfiles.
#[derive(Default)]
pub struct WorkerSup {
    pub runs: HashMap<String, WorkerRun>,
}

// One observed worker death: what exited, how it was classified, what the
// state machine decided. The caller turns this into alerts (Crash →
// WorkerCrashed, Recycle → WorkerRecycled, CapHit → WorkerCrashed with cap
// detail).
pub struct WorkerDeadEvent {
    pub name: String,
    pub exit: WorkerExit,
    pub decision: DeadDecision,
}

impl WorkerSup {
    pub fn new() -> Self {
        Self::default()
    }

    // Detect deaths among workers the supervisor believes are running
    // (Starting/Ready). `alive` is normally worker_pid_alive (pidfile kill -0);
    // `read_rc` the rc-sidecar reader. A dead worker with no parseable sidecar
    // counts as Crash (the guard shell writes rc on every orderly exit).
    pub fn detect_deaths(
        &mut self,
        now_ts: u64,
        workers: &[WorkerConfig],
        alive: &dyn Fn(&str) -> bool,
        read_rc: &dyn Fn(&str) -> Option<i32>,
    ) -> Vec<WorkerDeadEvent> {
        let mut events = Vec::new();
        for w in workers {
            let Some(run) = self.runs.get_mut(&w.name) else {
                continue;
            };
            if !matches!(run.state, WState::Starting | WState::Ready) {
                continue;
            }
            if alive(&w.name) {
                continue;
            }
            let code = read_rc(&w.name);
            let exit = classify_exit(code.unwrap_or(-1), w.recycle_exit_code);
            let decision = on_worker_dead(run, exit.clone(), now_ts);
            tracing::info!(
                worker = %w.name,
                exit_code = code.unwrap_or(-1),
                "worker death detected"
            );
            events.push(WorkerDeadEvent {
                name: w.name.clone(),
                exit,
                decision,
            });
        }
        events
    }

    // Collect workers whose scheduled restart is due (clears restart_after,
    // flips state to Starting). Failed/Stopped workers never re-collect.
    pub fn collect_due_restarts(&mut self, now_ts: u64, workers: &[WorkerConfig]) -> Vec<String> {
        let mut due = Vec::new();
        for w in workers {
            let Some(run) = self.runs.get_mut(&w.name) else {
                continue;
            };
            match run.restart_after {
                Some(at) if at <= now_ts => {
                    run.restart_after = None;
                    run.state = WState::Starting;
                    due.push(w.name.clone());
                }
                _ => {}
            }
        }
        if !due.is_empty() {
            tracing::info!(n = due.len(), "worker restarts due this tick");
        }
        due
    }

    // Settle an off-lock start attempt. Ok → Ready (crash streak resets on any
    // ready transition); failure → treated as a crash (backoff, cap → Failed).
    // Returns true when the worker is Ready.
    pub fn finish_start(&mut self, name: &str, ok: bool, now_ts: u64) -> bool {
        let Some(run) = self.runs.get_mut(name) else {
            return false;
        };
        if ok {
            run.state = WState::Ready;
            run.restart_count = 0;
            run.restart_after = None;
            run.pid = read_pidfile_pid(name);
            tracing::info!(worker = %name, "worker ready");
            return true;
        }
        run.restart_count += 1;
        if run.restart_count > WORKER_CRASH_CAP {
            run.state = WState::Failed;
            run.restart_after = None;
            tracing::error!(worker = %name, "worker start-fail cap hit, marked Failed");
            return false;
        }
        run.restart_after = Some(now_ts + WORKER_CRASH_DELAY_SEC);
        false
    }

    // A spawn was dispatched off-lock (state Starting until the readiness
    // settle arrives).
    pub fn mark_started(&mut self, name: &str) {
        let run = self.runs.entry(name.to_string()).or_default();
        run.state = WState::Starting;
        run.restart_after = None;
    }

    // Readiness confirmed later (worker_up path settles via pidfile pid).
    pub fn mark_ready(&mut self, name: &str) {
        let run = self.runs.entry(name.to_string()).or_default();
        run.state = WState::Ready;
        run.restart_count = 0;
        run.restart_after = None;
        run.pid = read_pidfile_pid(name);
    }

    // Operator stop (or clean-exit settle): sticky, tick never re-fires it.
    pub fn mark_stopped(&mut self, name: &str) {
        let run = self.runs.entry(name.to_string()).or_default();
        run.state = WState::Stopped;
        run.restart_after = None;
        run.pid = None;
    }
}

fn read_pidfile_pid(name: &str) -> Option<u32> {
    let pid_file = crate::start_map::pid_path(&format!("worker-{name}"));
    std::fs::read_to_string(pid_file).ok()?.trim().parse().ok()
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

    // ---- WorkerSup (tick-side supervision state) ----

    fn wcfg(name: &str, recycle: Option<i32>) -> WorkerConfig {
        WorkerConfig {
            name: name.to_string(),
            cmd: "sleep".to_string(),
            args: vec!["30".to_string()],
            env: Vec::new(),
            cwd: None,
            memory_limit_mb: 0,
            readiness: WorkerReadiness::default(),
            depends_on: Vec::new(),
            recycle_exit_code: recycle,
        }
    }

    #[test]
    fn issue238_detect_death_crash_schedules_restart() {
        let cfgs = vec![wcfg("asr", None)];
        let mut sup = WorkerSup::new();
        sup.mark_started("asr");
        let alive = |_n: &str| false;
        let read_rc = |_n: &str| Some(1);
        let events = sup.detect_deaths(1000, &cfgs, &alive, &read_rc);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].exit, WorkerExit::Crash);
        assert!(matches!(
            events[0].decision,
            DeadDecision::ScheduleRestart { recycle: false, .. }
        ));
        assert_eq!(
            sup.runs["asr"].restart_after,
            Some(1000 + WORKER_CRASH_DELAY_SEC)
        );
    }

    #[test]
    fn issue238_detect_death_recycle_classified_from_sidecar() {
        let cfgs = vec![wcfg("vlm", Some(42))];
        let mut sup = WorkerSup::new();
        sup.mark_started("vlm");
        let read_rc = |_n: &str| Some(42);
        let events = sup.detect_deaths(2000, &cfgs, &|_| false, &read_rc);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].exit, WorkerExit::Recycle);
    }

    #[test]
    fn issue238_alive_worker_no_event() {
        let cfgs = vec![wcfg("asr", None)];
        let mut sup = WorkerSup::new();
        sup.mark_started("asr");
        let events = sup.detect_deaths(1000, &cfgs, &|_| true, &|_| None);
        assert!(events.is_empty());
    }

    #[test]
    fn issue238_stopped_worker_not_detected() {
        let cfgs = vec![wcfg("asr", None)];
        let mut sup = WorkerSup::new();
        sup.mark_started("asr");
        sup.mark_stopped("asr");
        let events = sup.detect_deaths(1000, &cfgs, &|_| false, &|_| Some(0));
        assert!(events.is_empty(), "clean-stopped workers must not re-fire");
    }

    #[test]
    fn issue238_missing_sidecar_counts_as_crash() {
        let cfgs = vec![wcfg("asr", None)];
        let mut sup = WorkerSup::new();
        sup.mark_started("asr");
        let events = sup.detect_deaths(1000, &cfgs, &|_| false, &|_| None);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].exit, WorkerExit::Crash);
    }

    #[test]
    fn issue238_collect_due_restarts_only_due() {
        let cfgs = vec![wcfg("a", None), wcfg("b", None)];
        let mut sup = WorkerSup::new();
        sup.runs.insert(
            "a".into(),
            WorkerRun {
                restart_after: Some(500),
                ..Default::default()
            },
        );
        sup.runs.insert(
            "b".into(),
            WorkerRun {
                restart_after: Some(1500),
                ..Default::default()
            },
        );
        let due = sup.collect_due_restarts(1000, &cfgs);
        assert_eq!(due, vec!["a".to_string()]);
        assert_eq!(sup.runs["a"].restart_after, None);
        assert_eq!(sup.runs["a"].state, WState::Starting);
        assert_eq!(sup.runs["b"].restart_after, Some(1500), "not yet due");
    }

    #[test]
    fn issue238_finish_start_ready_resets_crash_count() {
        let mut sup = WorkerSup::new();
        sup.mark_started("asr");
        sup.runs.get_mut("asr").unwrap().restart_count = 4;
        assert!(sup.finish_start("asr", true, 1000));
        let r = &sup.runs["asr"];
        assert_eq!(r.state, WState::Ready);
        assert_eq!(r.restart_count, 0);
    }

    #[test]
    fn issue238_finish_start_failure_backs_off_then_caps() {
        let cfgs = vec![wcfg("asr", None)];
        let mut sup = WorkerSup::new();
        sup.mark_started("asr");
        assert!(!sup.finish_start("asr", false, 1000));
        assert_eq!(
            sup.runs["asr"].restart_after,
            Some(1000 + WORKER_CRASH_DELAY_SEC)
        );
        assert_eq!(sup.runs["asr"].restart_count, 1);
        // burn to the cap (cap trips when count exceeds WORKER_CRASH_CAP)
        sup.runs.get_mut("asr").unwrap().restart_count = WORKER_CRASH_CAP;
        sup.finish_start("asr", false, 2000);
        assert_eq!(sup.runs["asr"].state, WState::Failed);
        // failed worker never re-collected
        assert!(sup.collect_due_restarts(9999, &cfgs).is_empty());
    }

    #[test]
    fn issue238_mark_ready_updates_pid_from_pidfile() {
        // uses the real pidfile path only in shape: no pidfile → pid stays None
        let mut sup = WorkerSup::new();
        sup.mark_started("issue238-ghost");
        sup.mark_ready("issue238-ghost");
        assert_eq!(sup.runs["issue238-ghost"].state, WState::Ready);
        assert_eq!(sup.runs["issue238-ghost"].pid, None);
    }
}
