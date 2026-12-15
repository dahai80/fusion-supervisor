// issue #204/#206: SSE dashboard stream e2e — GET /admin/api/stream/dashboard pushes
// DashboardEventV1 lease.state frames live (no polling), plus token validation when
// FUSION_SV_TOKEN is configured. Real http_server + real lease RPC arms over the HTTP face.
use fusion_supervisor::config::Config;
use fusion_supervisor::supervisor::SupervisorCore;
use std::sync::Arc;
use std::time::Duration;

fn cfg_lease() -> Config {
    let mut c = Config::default();
    c.lease.enabled = true;
    c
}

fn def(name: &str, port: u16) -> fusion_supervisor::manifest::ServiceDef {
    fusion_supervisor::manifest::ServiceDef {
        name: name.into(),
        port,
        repo_dir: name.into(),
        purpose: "x".into(),
        fixed: false,
        managed: true,
        boot_tier: fusion_supervisor::manifest::BootTier::T2,
        layer: fusion_supervisor::manifest::Layer::App,
    }
}

async fn start_server(
    core: Arc<tokio::sync::Mutex<SupervisorCore>>,
    token: Option<String>,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    let addr2 = addr.clone();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    tokio::spawn(async move {
        let _ = fusion_supervisor::http_server::serve(core, &addr2, token, None, shutdown).await;
    });
    addr
}

async fn connect_retry(addr: &str) -> tokio::net::TcpStream {
    for _ in 0..50 {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(s) => return s,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    panic!("server not ready: {addr}");
}

// read from the stream until `needle` appears in the accumulated text (or timeout)
async fn read_until(stream: &mut tokio::net::TcpStream, needle: &str, buf: &mut String) -> String {
    use tokio::io::AsyncReadExt;
    let deadline = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if buf.contains(needle) {
                break;
            }
            let mut chunk = [0u8; 4096];
            let n = stream.read(&mut chunk).await.expect("stream read");
            assert!(n > 0, "stream closed before {needle}");
            buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
        }
    })
    .await;
    assert!(deadline.is_ok(), "timeout waiting for {needle}; got: {buf}");
    buf.clone()
}

async fn post_json(addr: &str, path: &str, body: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = connect_retry(addr).await;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: t\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    String::from_utf8_lossy(&resp).to_string()
}

#[tokio::test]
async fn test_issue204_sse_streams_lease_frames_live() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![def("fusion-mlx", 11434)],
        cfg_lease(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let addr = start_server(core.clone(), None).await;

    // subscriber first — frames published before it connects must still arrive
    // (broadcast buffers from subscribe; the subscribe happens inside the handler
    // after headers, so a tiny sleep makes the ordering deterministic)
    let mut stream_a = connect_retry(&addr).await;
    use tokio::io::AsyncWriteExt;
    stream_a
        .write_all(b"GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut buf_a = String::new();
    let head = read_until(&mut stream_a, "text/event-stream", &mut buf_a).await;
    assert!(head.contains("200 OK"), "SSE handshake: {head}");
    let hello = read_until(&mut stream_a, "dashboard stream", &mut buf_a).await;
    assert!(hello.contains(": dashboard stream"), "hello comment");

    // grant a lease through the HTTP lease face on a separate connection
    let body = serde_json::json!({
        "holder_id": "nightly-flywheel",
        "role": "trainer",
        "requested_mode": "TRAINING_MODE",
        "memory_budget_mb": 8192,
        "ttl_ms": 30000,
        "priority": 10
    })
    .to_string();
    let resp = post_json(&addr, "/api/v1/lease/acquire", &body).await;
    assert!(resp.contains("200 OK"), "acquire resp: {resp}");
    assert!(resp.contains("GRANTED"), "acquire resp: {resp}");

    // frame arrives on the SSE conn without any polling
    let got = read_until(&mut stream_a, "GRANTED", &mut buf_a).await;
    let line = got
        .lines()
        .find(|l| l.starts_with("data: "))
        .expect("data line");
    let env: serde_json::Value =
        serde_json::from_str(line.trim_start_matches("data: ")).expect("envelope json");
    assert_eq!(env["schema_version"], "1.0.0");
    assert_eq!(env["event_type"], "lease.state");
    assert_eq!(env["source"], "supervisor");
    assert_eq!(env["payload"]["holder_id"], "nightly-flywheel");
    assert_eq!(env["payload"]["state"], "GRANTED");
    assert_eq!(env["payload"]["budget_mb"], 8192);
    assert_eq!(env["payload"]["role"], "trainer");
    assert!(env["ts"].as_str().unwrap().ends_with('Z'));

    // revoke push (issue #206 acceptance): operator revoke reaches the subscriber
    // immediately — well within one tick, no lease.state polling needed
    let lease_id = env["payload"]["lease_id"].as_str().unwrap().to_string();
    let resp = post_json(
        &addr,
        "/api/v1/lease/revoke",
        &serde_json::json!({ "lease_id": lease_id }).to_string(),
    )
    .await;
    assert!(resp.contains("REVOKED"), "revoke resp: {resp}");
    let got2 = read_until(&mut stream_a, "REVOKED", &mut buf_a).await;
    assert!(got2.contains("event: lease.state"));
    let line2 = got2
        .lines()
        .rfind(|l| l.starts_with("data: "))
        .expect("revoke data line");
    let env2: serde_json::Value =
        serde_json::from_str(line2.trim_start_matches("data: ")).expect("envelope json");
    assert_eq!(env2["payload"]["state"], "REVOKED");
    assert_eq!(env2["payload"]["lease_id"], lease_id.as_str());
}

#[tokio::test]
async fn test_issue204_sse_requires_token_when_configured() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![def("fusion-mlx", 11434)],
        cfg_lease(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let addr = start_server(core, Some("sekret".into())).await;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // no token → 401
    let mut s = connect_retry(&addr).await;
    s.write_all(b"GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut resp)).await;
    let resp = String::from_utf8_lossy(&resp);
    assert!(resp.contains("401"), "missing token: {resp}");

    // correct token → stream opens
    let mut s2 = connect_retry(&addr).await;
    s2.write_all(
        b"GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: t\r\nAuthorization: Bearer sekret\r\n\r\n",
    )
    .await
    .unwrap();
    let mut resp2 = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), s2.read_to_end(&mut resp2)).await;
    let resp2 = String::from_utf8_lossy(&resp2);
    assert!(resp2.contains("200 OK"), "token'd stream: {resp2}");
    assert!(resp2.contains("text/event-stream"), "content type");
}

#[tokio::test]
async fn test_issue204_sse_denied_frame_pushed() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![def("fusion-mlx", 11434)],
        cfg_lease(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let addr = start_server(core.clone(), None).await;

    let mut stream_a = connect_retry(&addr).await;
    use tokio::io::AsyncWriteExt;
    stream_a
        .write_all(b"GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut buf_a = String::new();
    let _ = read_until(&mut stream_a, "dashboard stream", &mut buf_a).await;

    // trainer lease in FACTORY_MODE → DENIED (no lease exists, payload from the request)
    let body = serde_json::json!({
        "holder_id": "trainer-denied",
        "role": "trainer",
        "requested_mode": "FACTORY_MODE",
        "memory_budget_mb": 4096,
        "ttl_ms": 30000,
        "priority": 10
    })
    .to_string();
    let resp = post_json(&addr, "/api/v1/lease/acquire", &body).await;
    assert!(resp.contains("DENIED"), "acquire resp: {resp}");
    let got = read_until(&mut stream_a, "DENIED", &mut buf_a).await;
    let line = got
        .lines()
        .rfind(|l| l.starts_with("data: "))
        .expect("denied data line");
    let env: serde_json::Value =
        serde_json::from_str(line.trim_start_matches("data: ")).expect("envelope json");
    assert_eq!(env["payload"]["state"], "DENIED");
    assert_eq!(env["payload"]["holder_id"], "trainer-denied");
    assert_eq!(env["payload"]["lease_id"], "");
}
