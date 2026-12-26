// issue #238: duplex worker DAG orchestration.
//
// The full-duplex stack (gateway event bus, ASR/router, grounding VLM, TTS,
// osagent capture/actuation) runs as separate supervised worker processes with
// three guarantees the registry-service runner does not provide:
//
// 1. Staggered DAG startup: workers declare `depends_on`; stages start in
//    topological order and each worker's readiness probe (HTTP or UDS body
//    check, never port-open-only) must pass before the next stage starts, so
//    simultaneous Metal model allocations cannot spike.
// 2. Orphan prevention: every worker is spawned under a guard shell that
//    watches the daemon pid and kills the worker's whole process group when
//    the daemon dies — no GPU memory survives `fusion-sv down` or a crash.
// 3. RECYCLE_EXIT contract: a worker exiting with its designated recycle code
//    is restarted with fresh state WITHOUT cascading restarts of its
//    dependents (crash-domain isolation: a TTS crash never restarts the VLM).
//
// This module holds the pure decision logic; the spawn/readiness/stop runtime
// lives in supervisor::worker_runtime.
use anyhow::{Result, bail};

use crate::config::WorkerConfig;

// Pure: topological staging of workers by depends_on. Returns stages; stage 0
// has no dependencies, stage N's workers depend only on earlier stages.
// Cycle or missing dependency = config fatal (bail). Preserve declaration
// order within a stage.
pub fn stage_order(workers: &[WorkerConfig]) -> Result<Vec<Vec<String>>> {
    let mut remaining: Vec<&WorkerConfig> = workers.iter().collect();
    let mut done: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut stages: Vec<Vec<String>> = Vec::new();
    while !remaining.is_empty() {
        let mut stage: Vec<String> = Vec::new();
        for w in &remaining {
            if w.depends_on.iter().all(|d| done.contains(d)) {
                stage.push(w.name.clone());
            }
        }
        if stage.is_empty() {
            let unmet: Vec<String> = remaining
                .iter()
                .map(|w| {
                    let missing: Vec<&str> = w
                        .depends_on
                        .iter()
                        .filter(|d| !done.contains(*d))
                        .map(|d| d.as_str())
                        .collect();
                    format!("{} (unresolved: {})", w.name, missing.join(", "))
                })
                .collect();
            bail!(
                "worker depends_on cycle or missing reference: {}",
                unmet.join("; ")
            );
        }
        for name in &stage {
            done.insert(name.clone());
        }
        let stage_names: std::collections::HashSet<&str> =
            stage.iter().map(|s| s.as_str()).collect();
        remaining.retain(|w| !stage_names.contains(w.name.as_str()));
        stages.push(stage);
    }
    Ok(stages)
}

// Pure: validate the DAG shape itself (called from config::load alongside
// validate_workers — a cycle is a config fatal even before any start).
pub fn validate_worker_dag(workers: &[WorkerConfig]) -> Result<()> {
    stage_order(workers).map(|_| ())
}

// Pure: RECYCLE_EXIT decision. A worker exiting with its designated recycle
// code recycles fresh (restart WITHOUT cascading to dependents); zero is a
// clean exit; any other non-zero exit is a crash. Workers never cascade
// restarts to dependents at all — that is the crash-domain isolation point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerExit {
    Clean,
    Recycle,
    Crash,
}

pub fn classify_exit(exit_code: i32, recycle_exit_code: Option<i32>) -> WorkerExit {
    if exit_code == 0 {
        return WorkerExit::Clean;
    }
    if recycle_exit_code == Some(exit_code) {
        return WorkerExit::Recycle;
    }
    WorkerExit::Crash
}

// Pure: build the guard-shell command that runs a worker under orphan
// protection. The worker is backgrounded in its own process group (`set -m`),
// a watchdog subshell polls the daemon pid and TERM-kills the worker's group
// when the daemon disappears (parent-death signals are not portable to macOS;
// kill -0 polling is). The watchdog survives the daemon (re-parented to
// launchd), which is exactly what lets it reap the orphaned group.
pub fn worker_start_cmd(w: &WorkerConfig, daemon_pid: u32) -> String {
    let bin = crate::start_map::resolve_bin(&w.cmd);
    let pid = crate::start_map::pid_path(&format!("worker-{}", w.name));
    let log = crate::start_map::log_path(&format!("worker-{}", w.name));
    let piddir = pid
        .parent()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    let logdir = log
        .parent()
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    let mut pre: Vec<String> = vec![format!("mkdir -p '{}' '{}'", piddir, logdir)];
    if let Some(cwd) = &w.cwd {
        pre.push(format!("cd '{}' || exit 1", cwd));
    }
    if w.memory_limit_mb > 0 {
        pre.push(format!(
            "export FUSION_WORKER_MEMORY_LIMIT_MB={}",
            w.memory_limit_mb
        ));
    }
    for (k, v) in &w.env {
        pre.push(format!("export {}='{}'", k, shell_quote(v)));
    }
    let args: Vec<String> = w
        .args
        .iter()
        .map(|a| format!("'{}'", shell_quote(a)))
        .collect();
    let rc = rc_path(&w.name);
    format!(
        "{}; set -m; '{}' {} >'{}' 2>&1 & wpid=$!; echo $wpid >'{}'; ( while kill -0 {} 2>/dev/null; do sleep 1; done; kill -TERM -- -$wpid 2>/dev/null || kill -TERM $wpid 2>/dev/null ) & wait $wpid; rc=$?; echo $rc >'{}'; exit $rc",
        pre.join("; "),
        bin,
        args.join(" "),
        log.display(),
        pid.display(),
        daemon_pid,
        rc.display()
    )
}

// Pure: stop command for a worker — TERM its process group (pidfile), wait,
// then KILL; mirrors daemon_stop_cmd's escalation but simpler (workers have
// no port-anchored orphan cleanup: the guard shell already reaps them).
pub fn worker_stop_cmd(w: &WorkerConfig) -> String {
    let pid = crate::start_map::pid_path(&format!("worker-{}", w.name));
    format!(
        "p=$(cat '{}' 2>/dev/null) || exit 0; [ -n \"$p\" ] || exit 0; kill -TERM -- -$p 2>/dev/null || kill -TERM \"$p\" 2>/dev/null; i=0; while [ $i -lt 25 ]; do kill -0 \"$p\" 2>/dev/null || break; sleep 0.2; i=$((i+1)); done; kill -0 \"$p\" 2>/dev/null && {{ kill -KILL -- -$p 2>/dev/null || kill -KILL \"$p\" 2>/dev/null; }}; rm -f '{}'",
        pid.display(),
        pid.display()
    )
}

// Exit-code sidecar next to the pidfile: the guard shell writes the worker's
// wait status here after `wait $wpid`, so the tick loop can classify
// Clean/Recycle/Crash without holding a Child handle across ticks.
pub fn rc_path(name: &str) -> std::path::PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    std::path::PathBuf::from(home)
        .join(".fusion-sv/pids")
        .join(format!("worker-{name}.rc"))
}

fn shell_quote(s: &str) -> String {
    s.replace('\'', "'\\''")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(name: &str, depends_on: &[&str]) -> WorkerConfig {
        WorkerConfig {
            name: name.to_string(),
            cmd: "fusion-testd".to_string(),
            args: vec![],
            env: vec![],
            cwd: None,
            memory_limit_mb: 8192,
            readiness: crate::config::WorkerReadiness::Http {
                url: format!("http://127.0.0.1:1/healthz/{}", name),
            },
            depends_on: depends_on.iter().map(|s| s.to_string()).collect(),
            recycle_exit_code: Some(42),
        }
    }

    // --- stage_order -------------------------------------------------------

    #[test]
    fn issue238_stages_follow_dependency_layers() {
        // gateway <- asr <- vlm; tts depends on gateway; osagent on asr+tts.
        let ws = vec![
            worker("gateway", &[]),
            worker("asr", &["gateway"]),
            worker("vlm", &["asr"]),
            worker("tts", &["gateway"]),
            worker("osagent", &["asr", "tts"]),
        ];
        let stages = stage_order(&ws).unwrap();
        assert_eq!(stages.len(), 3, "gateway / asr+tts / vlm+osagent");
        assert_eq!(stages[0], vec!["gateway"]);
        assert_eq!(stages[1].len(), 2, "asr and tts are both stage 1");
        assert!(stages[1].contains(&"asr".to_string()));
        assert!(stages[1].contains(&"tts".to_string()));
        assert_eq!(stages[2].len(), 2, "vlm and osagent both ready at stage 2");
        assert!(stages[2].contains(&"vlm".to_string()));
        assert!(stages[2].contains(&"osagent".to_string()));
    }

    #[test]
    fn issue238_stage_order_preserves_declaration_order_within_stage() {
        let ws = vec![worker("b", &[]), worker("a", &[]), worker("c", &[])];
        let stages = stage_order(&ws).unwrap();
        assert_eq!(stages[0], vec!["b", "a", "c"]);
    }

    #[test]
    fn issue238_cycle_is_config_fatal() {
        let mut a = worker("a", &[]);
        a.depends_on = vec!["b".to_string()];
        let mut b = worker("b", &[]);
        b.depends_on = vec!["a".to_string()];
        let err = stage_order(&[a, b]).unwrap_err();
        assert!(
            err.to_string().contains("cycle") || err.to_string().contains("missing"),
            "error should name the problem: {err}"
        );
    }

    #[test]
    fn issue238_unknown_dependency_is_config_fatal() {
        let ws = vec![worker("a", &["ghost"])];
        let err = stage_order(&ws).unwrap_err();
        assert!(err.to_string().contains("ghost"), "error: {err}");
    }

    #[test]
    fn issue238_empty_table_yields_no_stages() {
        assert!(stage_order(&[]).unwrap().is_empty());
    }

    // --- classify_exit -----------------------------------------------------

    #[test]
    fn issue238_recycle_exit_code_recycles() {
        assert_eq!(classify_exit(42, Some(42)), WorkerExit::Recycle);
    }

    #[test]
    fn issue238_other_nonzero_exit_is_crash() {
        assert_eq!(classify_exit(1, Some(42)), WorkerExit::Crash);
    }

    #[test]
    fn issue238_zero_exit_is_clean_even_with_recycle_code_set() {
        assert_eq!(classify_exit(0, Some(42)), WorkerExit::Clean);
    }

    #[test]
    fn issue238_no_recycle_code_every_nonzero_is_crash() {
        assert_eq!(classify_exit(9, None), WorkerExit::Crash);
        assert_eq!(classify_exit(0, None), WorkerExit::Clean);
    }

    #[test]
    fn issue238_recycle_code_zero_is_never_recycle() {
        // validate_workers rejects recycle_exit_code=0 at load; classify is
        // defensive: 0 must always stay Clean.
        assert_eq!(classify_exit(0, Some(0)), WorkerExit::Clean);
    }

    // --- worker_start_cmd --------------------------------------------------

    #[test]
    fn issue238_start_cmd_carries_memory_limit_env_and_guard() {
        let mut w = worker("asr", &[]);
        w.env = vec![("FUSION_ASR_PORT".to_string(), "11590".to_string())];
        let cmd = worker_start_cmd(&w, 1234);
        assert!(cmd.contains("FUSION_WORKER_MEMORY_LIMIT_MB=8192"), "{cmd}");
        assert!(cmd.contains("export FUSION_ASR_PORT='11590'"), "{cmd}");
        assert!(
            cmd.contains("kill -0 1234"),
            "watchdog polls daemon pid: {cmd}"
        );
        assert!(
            cmd.contains("set -m"),
            "worker must be its own process group: {cmd}"
        );
        assert!(
            cmd.contains("kill -TERM -- -$wpid"),
            "group kill on daemon death: {cmd}"
        );
        assert!(cmd.contains("echo $wpid >"), "pidfile written: {cmd}");
    }

    #[test]
    fn issue238_start_cmd_cd_guards_cwd_relative_to_fusion_root() {
        let mut w = worker("vlm", &[]);
        w.cwd = Some("fusion-osagent".to_string());
        let cmd = worker_start_cmd(&w, 7);
        assert!(
            cmd.contains("cd '") && cmd.contains("fusion-osagent"),
            "{cmd}"
        );
        assert!(cmd.contains("|| exit 1"), "cd must be guarded: {cmd}");
    }

    #[test]
    fn issue238_start_cmd_quotes_args() {
        let mut w = worker("tts", &[]);
        w.args = vec![
            "serve".to_string(),
            "--voice".to_string(),
            "zh-female".to_string(),
        ];
        let cmd = worker_start_cmd(&w, 7);
        assert!(cmd.contains("'serve' '--voice' 'zh-female'"), "{cmd}");
    }

    #[test]
    fn issue238_start_cmd_records_exit_code_file() {
        let w = worker("asr", &[]);
        let cmd = worker_start_cmd(&w, 7);
        assert!(cmd.contains("rc=$?; echo $rc >'"), "{cmd}");
        assert!(cmd.contains(".rc'"), "sidecar rc file: {cmd}");
        assert!(cmd.contains("exit $rc"), "{cmd}");
    }

    #[test]
    fn issue238_rc_path_lives_next_to_pidfile() {
        let p = rc_path("asr");
        assert!(p.to_string_lossy().contains("worker-asr.rc"), "{p:?}");
    }

    #[test]
    fn issue238_start_cmd_omits_memory_limit_when_zero() {
        let mut w = worker("osagent", &[]);
        w.memory_limit_mb = 0;
        let cmd = worker_start_cmd(&w, 7);
        assert!(
            !cmd.contains("FUSION_WORKER_MEMORY_LIMIT_MB"),
            "0 = no budget, no env: {cmd}"
        );
    }

    // --- worker_stop_cmd ---------------------------------------------------

    #[test]
    fn issue238_stop_cmd_escalates_term_then_kill_group() {
        let w = worker("asr", &[]);
        let cmd = worker_stop_cmd(&w);
        assert!(cmd.contains("kill -TERM -- -$p"), "{cmd}");
        assert!(cmd.contains("kill -KILL -- -$p"), "{cmd}");
        assert!(cmd.contains("rm -f '"), "pidfile removed: {cmd}");
        assert!(
            cmd.contains("|| exit 0"),
            "missing pidfile is a no-op: {cmd}"
        );
    }

    // --- config validation ---------------------------------------------------

    #[test]
    fn issue238_validate_rejects_duplicate_names() {
        let ws = vec![worker("dup", &[]), worker("dup", &[])];
        assert!(crate::config::validate_workers(&ws).is_err());
    }

    #[test]
    fn issue238_empty_readiness_means_process_alive_only() {
        // Default WorkerReadiness (Http with empty url) = no body-check probe;
        // readiness gating degenerates to "pidfile process alive". Valid.
        let mut w = worker("a", &[]);
        w.readiness = crate::config::WorkerReadiness::Http { url: String::new() };
        assert!(crate::config::validate_workers(&[w]).is_ok());
    }

    #[test]
    fn issue238_validate_rejects_unknown_dependency() {
        let ws = vec![worker("a", &["ghost"])];
        assert!(crate::config::validate_workers(&ws).is_err());
    }

    #[test]
    fn issue238_validate_rejects_recycle_code_zero() {
        let mut w = worker("a", &[]);
        w.recycle_exit_code = Some(0);
        assert!(crate::config::validate_workers(&[w]).is_err());
    }

    #[test]
    fn issue238_validate_accepts_zero_memory_limit_as_no_budget() {
        let mut w = worker("a", &[]);
        w.memory_limit_mb = 0;
        assert!(crate::config::validate_workers(&[w]).is_ok());
    }

    #[test]
    fn issue238_load_rejects_worker_cycle_fail_closed() {
        // Full config load path: a cycle in [[workers]] must refuse daemon start.
        let mut a = worker("a", &[]);
        a.depends_on = vec!["b".to_string()];
        let mut b = worker("b", &[]);
        b.depends_on = vec!["a".to_string()];
        let err = crate::config::validate_workers(&[a.clone(), b.clone()])
            .and_then(|()| crate::workers::validate_worker_dag(&[a, b]))
            .unwrap_err();
        assert!(!err.to_string().is_empty());
    }
}
