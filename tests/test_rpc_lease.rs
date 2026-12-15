// issue #199: lease.* RPC face e2e — real UDS server + real client against the LeaseManager
use fusion_supervisor::config::{Config, LeaseConfig};
use fusion_supervisor::manifest::{Layer, ServiceDef};
use fusion_supervisor::rpc::client::RpcClient;
use fusion_supervisor::rpc::schema::RpcRequest;
use fusion_supervisor::supervisor::SupervisorCore;
use serde_json::json;
use std::sync::Arc;

fn one_def() -> Vec<ServiceDef> {
    vec![ServiceDef {
        name: "fusion-mlx".into(),
        port: 11434,
        repo_dir: "fusion-mlx".into(),
        purpose: "x".into(),
        fixed: true,
        managed: true,
        boot_tier: fusion_supervisor::manifest::BootTier::T2,
        layer: Layer::Core,
    }]
}

fn lease_cfg(enabled: bool) -> Config {
    lease_cfg_tag(enabled, "main")
}

// issue #205 fix: cargo runs the tests in one process concurrently — a shared db path
// keyed by (pid, enabled) made two enabled-lease tests collide on the SQLite lock
// ("database is locked"). Each test passes a unique tag.
fn lease_cfg_tag(enabled: bool, tag: &str) -> Config {
    let db_path = std::env::temp_dir().join(format!(
        "fusion-sv-lease-{}-{}-{}.db",
        std::process::id(),
        enabled as u8,
        tag
    ));
    Config {
        db_path,
        lease: LeaseConfig {
            enabled,
            ..LeaseConfig::default()
        },
        ..Config::default()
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

async fn spawn_server(core: SupervisorCore, sock: &str) -> Arc<tokio::sync::Mutex<SupervisorCore>> {
    let _ = std::fs::remove_file(sock);
    let core = Arc::new(tokio::sync::Mutex::new(core));
    let server_core = core.clone();
    let sock_clone = sock.to_string();
    tokio::spawn(async move {
        let _ = fusion_supervisor::rpc::server::serve(server_core, &sock_clone, None).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    core
}

#[tokio::test]
async fn test_issue199_lease_rpc_disabled_rejects() {
    let cfg = lease_cfg(false);
    let core = SupervisorCore::new(one_def(), cfg.clone()).unwrap();
    let sock = format!("/tmp/fusion-sv-lease-off-{}.sock", std::process::id());
    spawn_server(core, &sock).await;
    let mut client = RpcClient::connect(&sock).await.unwrap();
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.acquire".into(),
            params: json!({
                "holder_id": "h", "role": "sandbox", "requested_mode": "FACTORY_MODE",
                "memory_budget_mb": 1024, "ttl_ms": 30000, "priority": 1
            }),
            id: 1,
        })
        .await
        .unwrap();
    assert_eq!(resp.error.unwrap().code, -32000);
    server_cleanup(&sock, &cfg.db_path);
}

#[tokio::test]
async fn test_issue199_lease_rpc_acquire_renew_release_state() {
    let cfg = lease_cfg(true);
    let core = SupervisorCore::new(one_def(), cfg.clone()).unwrap();
    let sock = format!("/tmp/fusion-sv-lease-on-{}.sock", std::process::id());
    let _core = spawn_server(core, &sock).await;
    let mut client = RpcClient::connect(&sock).await.unwrap();

    // acquire → GRANTED with fencing token
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.acquire".into(),
            params: json!({
                "holder_id": "mlx-1", "role": "inference", "requested_mode": "FACTORY_MODE",
                "memory_budget_mb": 1024, "ttl_ms": 30000, "priority": 1
            }),
            id: 2,
        })
        .await
        .unwrap();
    let grant = resp.result.unwrap();
    assert_eq!(grant["status"], "GRANTED");
    let lease_id = grant["lease_id"].as_str().unwrap().to_string();
    let token = grant["fencing_token"].as_u64().unwrap();

    // unknown method-shaped params must be rejected (deny_unknown_fields)
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.renew".into(),
            params: json!({"lease_id": lease_id, "fencing_token": token + 1,
                           "actual_rss_mb": 1, "actual_metal_mb": 1, "extra": true}),
            id: 3,
        })
        .await
        .unwrap();
    assert_eq!(resp.error.unwrap().code, -32602);

    // renew with the right token → RENEWED
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.renew".into(),
            params: json!({"lease_id": lease_id, "fencing_token": token,
                           "actual_rss_mb": 512, "actual_metal_mb": 900}),
            id: 4,
        })
        .await
        .unwrap();
    assert_eq!(resp.result.unwrap()["status"], "RENEWED");

    // state shows the lease
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.state".into(),
            params: json!({}),
            id: 5,
        })
        .await
        .unwrap();
    let state = resp.result.unwrap();
    assert_eq!(state["leases"].as_array().unwrap().len(), 1);
    assert_eq!(state["mode"], "FACTORY_MODE");

    // release → ok, map empties
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.release".into(),
            params: json!({"lease_id": lease_id, "fencing_token": token}),
            id: 6,
        })
        .await
        .unwrap();
    assert_eq!(resp.result.unwrap()["status"], "RELEASED");
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.state".into(),
            params: json!({}),
            id: 7,
        })
        .await
        .unwrap();
    assert_eq!(resp.result.unwrap()["leases"].as_array().unwrap().len(), 0);

    // release again → unknown lease error
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.release".into(),
            params: json!({"lease_id": lease_id, "fencing_token": token}),
            id: 8,
        })
        .await
        .unwrap();
    assert!(resp.error.unwrap().message.contains("unknown lease"));

    server_cleanup(&sock, &cfg.db_path);
}

#[tokio::test]
async fn test_issue202_lease_rpc_operator_revoke() {
    let cfg = lease_cfg_tag(true, "revoke");
    let core = SupervisorCore::new(one_def(), cfg.clone()).unwrap();
    let sock = format!("/tmp/fusion-sv-lease-revoke-{}.sock", std::process::id());
    let _core = spawn_server(core, &sock).await;
    let mut client = RpcClient::connect(&sock).await.unwrap();

    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.acquire".into(),
            params: json!({
                "holder_id": "trainer-nightly", "role": "trainer", "requested_mode": "TRAINING_MODE",
                "memory_budget_mb": 4096, "ttl_ms": 60000, "priority": 5
            }),
            id: 2,
        })
        .await
        .unwrap();
    let grant = resp.result.unwrap();
    assert_eq!(grant["status"], "GRANTED");
    let lease_id = grant["lease_id"].as_str().unwrap().to_string();

    // operator revoke → REVOKED with holder attribution
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.revoke".into(),
            params: json!({"lease_id": lease_id}),
            id: 3,
        })
        .await
        .unwrap();
    let rev = resp.result.unwrap();
    assert_eq!(rev["status"], "REVOKED");
    assert_eq!(rev["holder_id"], "trainer-nightly");

    // holder polling lease.state sees REVOKED
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.state".into(),
            params: json!({}),
            id: 4,
        })
        .await
        .unwrap();
    let state = resp.result.unwrap();
    let entry = state["leases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["lease_id"] == lease_id.as_str())
        .unwrap()
        .clone();
    assert_eq!(entry["state"], "REVOKED");

    // double revoke → error; missing lease_id → -32602
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.revoke".into(),
            params: json!({"lease_id": lease_id}),
            id: 5,
        })
        .await
        .unwrap();
    assert!(resp.error.unwrap().message.contains("already revoked"));
    let resp = client
        .call(RpcRequest {
            jsonrpc: "2.0".into(),
            method: "lease.revoke".into(),
            params: json!({}),
            id: 6,
        })
        .await
        .unwrap();
    assert_eq!(resp.error.unwrap().code, -32602);

    server_cleanup(&sock, &cfg.db_path);
}

fn server_cleanup(sock: &str, db: &std::path::Path) {
    let _ = std::fs::remove_file(sock);
    cleanup_db(db);
}
