use fusion_supervisor::store::HistoryStore;
use fusion_supervisor::task::{OperationTaskRow, TaskStatus};

fn open_store() -> (tempfile::TempDir, std::sync::Arc<HistoryStore>) {
    let tmp = tempfile::TempDir::new().unwrap();
    let store = std::sync::Arc::new(HistoryStore::open(&tmp.path().join("hist.db")).unwrap());
    (tmp, store)
}

fn executing_row(id: &str, resource: &str, updated_at: i64) -> OperationTaskRow {
    OperationTaskRow {
        id: id.to_string(),
        name: "rollout x".to_string(),
        operate: "rollout".to_string(),
        resource: resource.to_string(),
        status: TaskStatus::Executing,
        current_step: Some("drain".to_string()),
        error_msg: None,
        log_file: None,
        resource_id: None,
        created_at: updated_at - 60,
        updated_at,
        ended_at: None,
    }
}

#[test]
fn test_task_reconcile_marks_stale_executing_failed() {
    let (_tmp, store) = open_store();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    store
        .create_task(&executing_row("stale-1", "fusion-gateway", now - 7200))
        .unwrap();
    let n = fusion_supervisor::task::reconcile_stuck_tasks(&store).unwrap();
    assert_eq!(n, 1);
    let row = store.get_task("stale-1").unwrap().unwrap();
    assert_eq!(row.status, TaskStatus::Failed);
    assert_eq!(
        row.error_msg.as_deref(),
        Some("stale executing state reconciled on boot")
    );
    assert!(row.ended_at.is_some());
}

#[test]
fn test_task_reconcile_fails_all_non_terminal_rows() {
    // Review finding 1: reconcile runs only at boot, where the task registry is
    // empty — every non-terminal row is provably orphaned, regardless of age. A
    // crash-restart within 1h must not leave a lock-blocking `executing` row.
    let (_tmp, store) = open_store();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    store
        .create_task(&executing_row("fresh-1", "fusion-gateway", now))
        .unwrap();
    store
        .create_task(&executing_row("fresh-2", "fusion-mlx", now - 3599))
        .unwrap();
    store
        .create_task(&executing_row("stale-1", "fusion-rag", now - 7200))
        .unwrap();
    let n = fusion_supervisor::task::reconcile_stuck_tasks(&store).unwrap();
    assert_eq!(n, 3);
    for id in ["fresh-1", "fresh-2", "stale-1"] {
        let row = store.get_task(id).unwrap().unwrap();
        assert_eq!(row.status, TaskStatus::Failed, "{id}");
        assert_eq!(
            row.error_msg.as_deref(),
            Some("stale executing state reconciled on boot")
        );
    }
}
