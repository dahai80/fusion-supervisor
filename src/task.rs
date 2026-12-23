// issue #TODO: operation-task subsystem — every mutating supervisor operation
// (rollout, backup) becomes a DB-persisted task row with current-step progress,
// per-resource mutual exclusion (the DB row is the lock), and boot-time
// reconciliation of stuck states. Model adapted from 1Panel agent/app/task
// (see insight/2026-12-23-1panel-architecture-analysis.md §2.1/§2.2).

use anyhow::{Result, bail};
use rusqlite::params;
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

// issue #TODO: no uuid crate in this workspace (minimal-dep stance, cf. issue #137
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
        s.create_task(&sample_row("t-exec", "fusion-gateway", TaskStatus::Executing)).unwrap();
        s.create_task(&sample_row("t-fail", "fusion-gateway", TaskStatus::Failed)).unwrap();
        s.create_task(&sample_row("t-other", "fusion-identity", TaskStatus::Executing)).unwrap();
        let hit = s.find_executing_by_resource("fusion-gateway").unwrap();
        assert!(hit.is_some());
        assert_eq!(hit.unwrap().id, "t-exec");
        // resource with no executing row → None
        assert!(s.find_executing_by_resource("fusion-mlx").unwrap().is_none());
    }

    #[test]
    fn test_update_task_cas_status_transition() {
        let s = open_store();
        s.create_task(&sample_row("t-cas", "fusion-gateway", TaskStatus::Pending)).unwrap();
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
        assert!(res.is_err(), "update from terminal Success must be rejected");
    }

    #[test]
    fn test_task_status_serde_snake_case() {
        assert_eq!(serde_json::to_string(&TaskStatus::Executing).unwrap(), "\"executing\"");
        assert_eq!(serde_json::to_string(&TaskStatus::Canceled).unwrap(), "\"canceled\"");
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
