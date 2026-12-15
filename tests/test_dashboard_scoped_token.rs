// issue #218: dashboard authentication can be scoped independently from the
// supervisor-wide orchestration token. This keeps orchestration compatibility
// while protecting producer ingestion and the SSE stream on deployments where
// FUSION_SV_TOKEN is intentionally unset.
use fusion_supervisor::config::Config;
use fusion_supervisor::supervisor::SupervisorCore;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn start_server() -> String {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![],
        Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let addr2 = addr.clone();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    tokio::spawn(async move {
        let _ = fusion_supervisor::http_server::serve_on_with_dashboard_token(
            core,
            listener,
            None,
            Some("dashboard-only".into()),
            None,
            shutdown,
        )
        .await;
    });
    for _ in 0..50 {
        if TcpStream::connect(&addr2).await.is_ok() {
            return addr;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server not ready: {addr}");
}

async fn request(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &Value,
) -> String {
    let body = body.to_string();
    let auth = token
        .map(|value| format!("Authorization: Bearer {value}\r\n"))
        .unwrap_or_default();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: local\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("request must terminate")
        .unwrap();
    String::from_utf8_lossy(&response).to_string()
}

fn quote_event() -> Value {
    json!({
        "schema_version": "1.0.0",
        "event_type": "quote.calibration",
        "ts": "2026-12-15T06:00:00.000Z",
        "source": "cowork",
        "payload": {
            "p80_anchor": 0.0,
            "complexity": {"low": 1.0, "mid": 1.6, "high": 2.8},
            "kv_discount": 0.15
        }
    })
}

#[tokio::test]
async fn scoped_token_protects_ingest_without_enabling_orchestration_auth() {
    let addr = start_server().await;
    for token in [None, Some("wrong-token")] {
        let response = request(
            &addr,
            "POST",
            "/admin/api/dashboard/events",
            token,
            &quote_event(),
        )
        .await;
        assert!(
            response.contains("401 Unauthorized"),
            "dashboard ingest token={token:?}: {response}"
        );
    }
    let response = request(
        &addr,
        "POST",
        "/admin/api/dashboard/events",
        Some("dashboard-only"),
        &quote_event(),
    )
    .await;
    assert!(response.contains("200 OK"), "valid ingest: {response}");

    let response = request(&addr, "POST", "/api/v1/up", None, &json!({})).await;
    assert!(
        response.contains("200 OK"),
        "orchestration must retain no-global-token behavior: {response}"
    );
}

#[tokio::test]
async fn global_token_remains_dashboard_fallback() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![],
        Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    tokio::spawn(async move {
        let _ = fusion_supervisor::http_server::serve_on_with_dashboard_token(
            core,
            listener,
            Some("global-token".into()),
            None,
            None,
            shutdown,
        )
        .await;
    });
    let mut response = String::new();
    for _ in 0..50 {
        response = request(
            &addr,
            "POST",
            "/admin/api/dashboard/events",
            Some("global-token"),
            &quote_event(),
        )
        .await;
        if response.contains("200 OK") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        response.contains("200 OK"),
        "existing global-token behavior must remain compatible: {response}"
    );
}

#[tokio::test]
async fn scoped_token_does_not_change_other_global_auth() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![],
        Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    tokio::spawn(async move {
        let _ = fusion_supervisor::http_server::serve_on_with_dashboard_token(
            core,
            listener,
            Some("global-token".into()),
            Some("dashboard-only".into()),
            None,
            shutdown,
        )
        .await;
    });

    for (path, body) in [
        ("/api/v1/up", json!({})),
        (
            "/api/v1/alerts/ingest",
            json!({"source": "test", "kind": "probe"}),
        ),
    ] {
        let mut response = String::new();
        for _ in 0..50 {
            response = request(&addr, "POST", path, Some("dashboard-only"), &body).await;
            if response.contains("HTTP/1.1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            response.contains("401 Unauthorized")
                || response.contains("\"message\":\"unauthorized\""),
            "scoped credential must not authorize {path}: {response}"
        );

        let response = request(&addr, "POST", path, Some("global-token"), &body).await;
        assert!(
            response.contains("200 OK"),
            "global credential must retain {path} behavior: {response}"
        );
    }
}

#[tokio::test]
async fn scoped_token_protects_dashboard_sse() {
    let addr = start_server().await;
    for token in [None, Some("wrong-token")] {
        let response = request(
            &addr,
            "GET",
            "/admin/api/stream/dashboard",
            token,
            &json!({}),
        )
        .await;
        assert!(
            response.contains("401 Unauthorized"),
            "dashboard SSE token={token:?}: {response}"
        );
    }

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream
        .write_all(
            b"GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer dashboard-only\r\n\r\n",
        )
        .await
        .unwrap();
    let mut text = String::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !text.contains("dashboard stream") {
            let mut chunk = [0u8; 1024];
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "stream closed before handshake: {text}");
            text.push_str(&String::from_utf8_lossy(&chunk[..n]));
        }
    })
    .await
    .expect("valid scoped token must open SSE");
    assert!(text.contains("200 OK"), "SSE handshake: {text}");
}
