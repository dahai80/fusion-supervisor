// issue #238: worker runtime end-to-end over real processes — guard-shell
// spawn, pidfile readiness, stop escalation, daemon-death orphan prevention,
// and the RECYCLE_EXIT sidecar contract. All paths are routed through a
// temp HOME so the supervisor pid/log/rc files never touch the real
// ~/.fusion-sv. The env lock is held for each whole test (sync tests, no
// await inside the env window).
use fusion_supervisor::config::{WorkerConfig, WorkerReadiness};
use fusion_supervisor::supervisor::worker_runtime::{
    exec_worker_start, exec_worker_stop, worker_pid_alive, worker_ready_blocking,
};
use fusion_supervisor::workers::{WorkerExit, classify_exit, rc_path};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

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

fn tmp_home(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("issue238-wt-{}-{}", tag, std::process::id()));
    let pids = dir.join(".fusion-sv/pids");
    let logs = dir.join(".fusion-sv/logs");
    std::fs::create_dir_all(&pids).unwrap();
    std::fs::create_dir_all(&logs).unwrap();
    dir
}

fn worker(name: &str, cmd: &str, args: &[&str], recycle: Option<i32>) -> WorkerConfig {
    WorkerConfig {
        name: name.to_string(),
        cmd: cmd.to_string(),
        args: args.iter().map(|s| s.to_string()).collect(),
        env: vec![],
        cwd: None,
        memory_limit_mb: 0,
        readiness: WorkerReadiness::Http { url: String::new() },
        depends_on: vec![],
        recycle_exit_code: recycle,
    }
}

fn wait_until(deadline_ms: u64, f: impl Fn() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed().as_millis() < deadline_ms as u128 {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    f()
}

#[test]
fn issue238_worker_spawn_ready_stop_lifecycle() {
    let dir = tmp_home("lifecycle");
    let _home = EnvGuard::set("HOME", &dir);
    let w = worker("issue238-e2e", "/bin/sleep", &["30"], None);

    exec_worker_start(&w, std::process::id()).expect("spawn guard shell");
    assert!(
        wait_until(8000, || worker_pid_alive("issue238-e2e")),
        "worker pidfile must appear and the process must be alive"
    );
    assert!(
        worker_ready_blocking(&w, 2),
        "alive-only readiness must pass for a live worker"
    );

    exec_worker_stop(&w).expect("stop escalation");
    assert!(
        wait_until(8000, || !worker_pid_alive("issue238-e2e")),
        "worker must be dead after stop"
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn issue238_worker_watchdog_kills_orphan_on_daemon_death() {
    let dir = tmp_home("orphan");
    let _home = EnvGuard::set("HOME", &dir);
    let w = worker("issue238-orphan", "/bin/sleep", &["30"], None);

    // Daemon pid = a process that dies immediately: the guard-shell watchdog
    // must notice (kill -0 polling) and TERM the worker's whole group. The
    // stand-in is reaped by a detached thread — an unreaped zombie would keep
    // kill -0 true forever.
    let mut dying_child = std::process::Command::new("/bin/sleep")
        .arg("0.1")
        .spawn()
        .expect("spawn dying daemon stand-in");
    let dying = dying_child.id();
    std::thread::spawn(move || {
        let _ = dying_child.wait();
    });
    exec_worker_start(&w, dying).expect("spawn guard shell");
    assert!(
        wait_until(4000, || worker_pid_alive("issue238-orphan")),
        "worker starts before the watchdog fires"
    );
    assert!(
        wait_until(12000, || !worker_pid_alive("issue238-orphan")),
        "watchdog must kill the worker after the daemon stand-in dies"
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn issue238_recycle_exit_sidecar_classification() {
    let dir = tmp_home("recycle");
    let _home = EnvGuard::set("HOME", &dir);
    let w = worker("issue238-rc", "/bin/sh", &["-c", "exit 42"], Some(42));

    exec_worker_start(&w, std::process::id()).expect("spawn guard shell");
    let rc = rc_path("issue238-rc");
    assert!(
        wait_until(8000, || rc.exists()),
        "guard shell must write the rc sidecar when the worker exits"
    );
    let code: i32 = std::fs::read_to_string(&rc)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(
        classify_exit(code, w.recycle_exit_code),
        WorkerExit::Recycle
    );
    std::fs::remove_dir_all(&dir).ok();
}
