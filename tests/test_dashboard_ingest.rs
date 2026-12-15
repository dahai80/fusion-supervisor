// issue #209: authenticated producer ingestion into the shared DashboardEventV1 SSE
// stream. The HTTP parser and validation stay in http_server; this file covers
// authenticated eval.verdict and quote.calibration publication end to end.
use fusion_supervisor::config::Config;
use fusion_supervisor::supervisor::SupervisorCore;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn start_server(token: Option<String>) -> (Arc<tokio::sync::Mutex<SupervisorCore>>, String) {
    let core = Arc::new(tokio::sync::Mutex::new(SupervisorCore::new_with_fns(
        vec![],
        Config::default(),
        |_| fusion_supervisor::probe::ProbeResult::Healthy { latency_ms: 1 },
        |_, _, _| Ok(()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    let addr2 = addr.clone();
    let shutdown = Arc::new(tokio::sync::Mutex::new(None));
    let server_core = core.clone();
    tokio::spawn(async move {
        let _ = fusion_supervisor::http_server::serve(core, &addr2, token, None, shutdown).await;
    });
    (server_core, addr)
}

async fn connect(addr: &str) -> TcpStream {
    for _ in 0..50 {
        if let Ok(stream) = TcpStream::connect(addr).await {
            return stream;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server not ready: {addr}");
}

async fn post_event(addr: &str, body: &Value, token: Option<&str>) -> String {
    let body = body.to_string();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST /admin/api/dashboard/events HTTP/1.1\r\nHost: local\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = connect(addr).await;
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8_lossy(&response).to_string()
}

async fn subscribe(addr: &str, token: &str) -> (TcpStream, String) {
    let mut stream = connect(addr).await;
    stream
        .write_all(
            format!(
                "GET /admin/api/stream/dashboard HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer {token}\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut text = String::new();
    read_until(&mut stream, "dashboard stream", &mut text).await;
    (stream, text)
}

async fn read_until(stream: &mut TcpStream, needle: &str, text: &mut String) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !text.contains(needle) {
            let mut chunk = [0u8; 4096];
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "stream closed before {needle}");
            text.push_str(&String::from_utf8_lossy(&chunk[..n]));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timeout waiting for {needle}; got: {text}"));
    text.clone()
}

fn event(event_type: &str, source: &str, payload: Value) -> Value {
    json!({
        "schema_version": "1.0.0",
        "event_type": event_type,
        "ts": "2026-12-15T03:59:00.000Z",
        "source": source,
        "payload": payload,
    })
}

fn eval_event() -> Value {
    event(
        "eval.verdict",
        "fusion-eval",
        json!({"adapter_id": "adapter-v2", "pass_rate": 0.93, "waste": 12.5, "p95_ms": 640}),
    )
}

fn quote_event() -> Value {
    event(
        "quote.calibration",
        "cowork",
        json!({
            "p80_anchor": 12.5,
            "complexity": {"low": 1.0, "mid": 1.4, "high": 2.1},
            "kv_discount": 0.15
        }),
    )
}

#[tokio::test]
async fn authenticated_events_reach_sse_with_original_source() {
    let (_core, addr) = start_server(Some("test-token".into())).await;
    let (mut stream, mut text) = subscribe(&addr, "test-token").await;

    let eval_response = post_event(&addr, &eval_event(), Some("test-token")).await;
    assert!(
        eval_response.contains("200 OK"),
        "eval ingest: {eval_response}"
    );
    let quote_response = post_event(&addr, &quote_event(), Some("test-token")).await;
    assert!(
        quote_response.contains("200 OK"),
        "quote ingest: {quote_response}"
    );

    read_until(&mut stream, "quote.calibration", &mut text).await;
    let frames: Vec<Value> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    assert_eq!(frames.len(), 2, "all frames: {frames:?}");
    assert_eq!(frames[0], eval_event());
    assert_eq!(frames[1], quote_event());
}

#[tokio::test]
async fn missing_or_wrong_token_is_rejected_without_publication() {
    let (_core, addr) = start_server(Some("test-token".into())).await;
    for token in [None, Some("wrong-token")] {
        let response = post_event(&addr, &eval_event(), token).await;
        assert!(
            response.contains("401 Unauthorized"),
            "response: {response}"
        );
        assert!(
            response.contains("Content-Length"),
            "response must terminate: {response}"
        );
    }
}

#[tokio::test]
async fn invalid_envelopes_are_rejected_without_publication() {
    let (_core, addr) = start_server(Some("test-token".into())).await;
    let (_stream, text) = subscribe(&addr, "test-token").await;
    let mut cases = vec![
        json!({"event_type": "eval.verdict"}),
        event("lease.state", "attacker", json!({})),
        event("unknown.event", "fusion-eval", json!({})),
        eval_event(),
        eval_event(),
        eval_event(),
        quote_event(),
    ];
    cases[3]["schema_version"] = json!("2.0.0");
    cases[4]["ts"] = json!("not-a-timestamp");
    cases[5]["source"] = json!("");
    cases[6]["payload"]["complexity"] = json!({"low": 1.0});
    for body in cases {
        let response = post_event(&addr, &body, Some("test-token")).await;
        assert!(
            response.contains("400 Bad Request"),
            "body {body}: {response}"
        );
    }
    assert!(
        !text.contains("data: "),
        "invalid input emitted a frame: {text}"
    );
}

#[tokio::test]
async fn accepted_and_rejected_frame_sequence_is_observable() {
    let (_core, addr) = start_server(Some("test-token".into())).await;
    let (mut stream, mut text) = subscribe(&addr, "test-token").await;
    let response = post_event(&addr, &eval_event(), Some("test-token")).await;
    assert!(response.contains("200 OK"), "valid event: {response}");
    read_until(&mut stream, "adapter-v2", &mut text).await;
    let mut body = eval_event();
    body["payload"]["pass_rate"] = json!(2.0);
    let response = post_event(&addr, &body, Some("test-token")).await;
    assert!(
        response.contains("400 Bad Request"),
        "invalid event: {response}"
    );
    let mut chunk = [0u8; 4096];
    let consumed = text.find("event: eval.verdict").expect("valid frame event");
    text = text[consumed + "event: eval.verdict".len()..].to_string();
    let result = tokio::time::timeout(Duration::from_millis(200), async {
        while !text.contains("event: ") {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            text.push_str(&String::from_utf8_lossy(&chunk[..n]));
        }
        Ok::<(), std::io::Error>(())
    })
    .await;
    assert!(
        result.is_err(),
        "rejected event emitted a second SSE frame: {text}"
    );
}

#[tokio::test]
async fn malformed_and_untrusted_metrics_are_rejected() {
    let (_core, addr) = start_server(Some("test-token".into())).await;
    for (field, value) in [
        ("adapter_id", json!("")),
        ("pass_rate", json!(1.01)),
        ("pass_rate", json!(0.0)),
        ("waste", json!(-1)),
        ("p95_ms", json!("640")),
        ("pass_rate", json!(null)),
    ] {
        let mut body = eval_event();
        body["payload"][field] = value.clone();
        let response = post_event(&addr, &body, Some("test-token")).await;
        assert!(
            response.contains("400 Bad Request"),
            "{field}={value}: {response}"
        );
    }
    for (field, value) in [
        ("p80_anchor", json!(-0.1)),
        ("kv_discount", json!(1.01)),
        ("kv_discount", json!("0.15")),
    ] {
        let mut body = quote_event();
        body["payload"][field] = value.clone();
        let response = post_event(&addr, &body, Some("test-token")).await;
        assert!(
            response.contains("400 Bad Request"),
            "{field}={value}: {response}"
        );
    }
}
