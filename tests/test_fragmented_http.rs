// Cross-repo live integration found that the hand-written HTTP face parsed a
// single TCP read as a complete request. A client that writes headers and JSON
// body separately gets its valid dashboard frame rejected as an empty body.
use fusion_supervisor::config::Config;
use fusion_supervisor::supervisor::SupervisorCore;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn fragmented_json_body_is_read_to_content_length() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![],
        Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    tokio::spawn(async move {
        let _ = fusion_supervisor::http_server::serve_on(
            core,
            listener,
            Some("integration-token".into()),
            None,
            shutdown,
        )
        .await;
    });
    let body = serde_json::json!({
        "schema_version": "1.0.0",
        "event_type": "quote.calibration",
        "ts": "2026-12-15T05:00:00.000Z",
        "source": "cowork",
        "payload": {
            "p80_anchor": 12.5,
            "complexity": {"low": 1.0, "mid": 1.6, "high": 2.8},
            "kv_discount": 0.15
        }
    })
    .to_string();
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let headers = format!(
        "POST /admin/api/dashboard/events HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer integration-token\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    stream.write_all(body.as_bytes()).await.unwrap();

    let mut response = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        stream.read_to_end(&mut response),
    )
    .await
    .expect("server must not close or respond before the body arrives")
    .unwrap();
    let response = String::from_utf8_lossy(&response);
    assert!(
        response.contains("200 OK"),
        "fragmented request: {response}"
    );
}

#[tokio::test]
async fn heartbeat_is_flushed_before_client_write_deadline() {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![],
        Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    tokio::spawn(async move {
        let _ =
            fusion_supervisor::http_server::serve_on(core, listener, None, None, shutdown).await;
    });

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: local\r\n\r\n")
        .await
        .unwrap();
    let mut text = String::new();
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while !text.contains(": ping") {
            let mut chunk = [0u8; 4096];
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "SSE closed before heartbeat: {text}");
            text.push_str(&String::from_utf8_lossy(&chunk[..n]));
        }
    })
    .await
    .expect("heartbeat must arrive within the client write deadline");
}
