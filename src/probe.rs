use std::time::Duration;

// Four probe kinds: HTTP GET / UDS ping / TCP port reachable / PidFile process alive. 2s timeout (aligned with fusion-cli).
// Anti-storm: BadPath/BadStatus = probe or application errors, no restart; transport death signals enter the restart flow.
#[derive(Debug, Clone, Copy)]
pub enum ProbeKind {
    Http,
    Uds,
    Tcp,
    PidFile,
}

#[derive(Debug, Clone)]
pub struct ProbeSpec {
    // issue #232: identifies consumer-facing readiness contracts. The service name
    // selects strict agent-studio validation without changing generic UDS services.
    pub service: Option<String>,
    pub kind: ProbeKind,
    pub port: u16,
    pub path: Option<String>,
    pub socket: Option<String>,
    // issue #120: PidFile probe — GUI desktop apps have no HTTP/TCP face, alive = process exists.
    // Relative paths resolve against FUSION_ROOT (start.sh owns the pidfile, not the supervisor).
    pub pidfile: Option<String>,
    // issue #79: per-service probe timeout override. None = global default 2s.
    // GIL-bound inference services (fusion-mlx) under load may answer /healthz in >2s;
    // a 2s timeout misjudges a healthy-but-busy service as down and triggers a restart
    // (killing in-flight traffic).
    pub timeout: Option<Duration>,
    // issue #230: UDS JSON-RPC method override. None = legacy "ping" envelope;
    // fusion-harness's health contract is `hello` (capabilities + protocol version).
    pub method: Option<String>,
}

impl ProbeSpec {
    pub fn http(port: u16, path: &str) -> Self {
        Self {
            service: None,
            kind: ProbeKind::Http,
            port,
            path: Some(path.to_string()),
            socket: None,
            pidfile: None,
            timeout: None,
            method: None,
        }
    }
    // issue #79: HTTP probe spec with a timeout override
    pub fn http_with_timeout(port: u16, path: &str, secs: u64) -> Self {
        Self {
            timeout: Some(Duration::from_secs(secs)),
            ..Self::http(port, path)
        }
    }
    pub fn uds(socket: &str) -> Self {
        Self {
            service: None,
            kind: ProbeKind::Uds,
            port: 0,
            path: None,
            socket: Some(socket.to_string()),
            pidfile: None,
            timeout: None,
            method: None,
        }
    }
    // issue #230: UDS probe with a custom JSON-RPC method (e.g. harness `hello`).
    pub fn uds_method(socket: &str, method: &str) -> Self {
        Self {
            method: Some(method.to_string()),
            ..Self::uds(socket)
        }
    }
    // issue #232: agent-studio readiness is a successful JSON-RPC ping on its
    // resolved UDS. HTTP health or a live process alone is not consumer readiness.
    pub fn agent_studio_uds(socket: &str) -> Self {
        Self {
            service: Some("fusion-agent-studio".to_string()),
            ..Self::uds(socket)
        }
    }
    pub fn tcp(port: u16) -> Self {
        Self {
            service: None,
            kind: ProbeKind::Tcp,
            port,
            path: None,
            socket: None,
            pidfile: None,
            timeout: None,
            method: None,
        }
    }

    // issue #120: GUI desktop app (fusion-desigma) — no HTTP/TCP face,
    // alive = the process in the start.sh-owned pidfile still exists.
    pub fn pidfile(path: &str) -> Self {
        Self {
            service: None,
            kind: ProbeKind::PidFile,
            port: 0,
            path: None,
            socket: None,
            pidfile: Some(path.to_string()),
            timeout: None,
            method: None,
        }
    }

    // Effective timeout: spec override > global default
    fn effective_timeout(&self) -> Duration {
        self.timeout.unwrap_or(PROBE_TIMEOUT)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnhealthyReason {
    ConnectionRefused,
    Timeout,
    BadPath(u16),
    BadStatus(u16),
    UdsConnectFailed,
    UdsBadReply,
    // issue #111: the pidfile process is dead but the probe still passes — the port is held by a
    // stale listener (orphaned parent / another process colliding), probe-pass ≠ process-alive.
    // Treated as a real crash, entering auto-restart (#96 port fallback + #110 ownership check clear the stale listener).
    ProcessExit,
}

impl UnhealthyReason {
    // Only these = real crash signals, trigger restart. The rest never restart (anti-storm).
    pub fn restart_eligible(&self) -> bool {
        matches!(
            self,
            UnhealthyReason::ConnectionRefused
                | UnhealthyReason::Timeout
                | UnhealthyReason::UdsConnectFailed
                | UnhealthyReason::UdsBadReply
                | UnhealthyReason::ProcessExit
        )
    }
}

#[derive(Debug, Clone)]
pub enum ProbeResult {
    Healthy { latency_ms: u64 },
    Unhealthy { reason: UnhealthyReason },
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

// Pure function: classify an HTTP status. 2xx=Healthy, 404/405=BadPath, else=BadStatus.
pub fn classify_status(status: u16) -> ProbeResult {
    if (200..300).contains(&status) {
        ProbeResult::Healthy { latency_ms: 0 }
    } else if status == 404 || status == 405 {
        ProbeResult::Unhealthy {
            reason: UnhealthyReason::BadPath(status),
        }
    } else {
        ProbeResult::Unhealthy {
            reason: UnhealthyReason::BadStatus(status),
        }
    }
}

// issue #120: PidFile probe — read the pidfile, kill -0 for process liveness. Relative paths
// resolve against FUSION_ROOT (fallback CWD); `~/` prefixes expand against HOME (issue #160: the
// fusion-link pidfile lives under $HOME/.fusion-link/). Missing/unreadable pidfile/dead process →
// ProcessExit (restart-eligible: GUI crashes get auto-restarted, the circuit-breaker window caps storms).
async fn probe_pidfile(spec: &ProbeSpec) -> ProbeResult {
    let raw = spec.pidfile.as_deref().unwrap_or_default();
    let path = if let Some(rest) = raw.strip_prefix("~/") {
        match std::env::var("HOME") {
            Ok(home) if !home.is_empty() => std::path::PathBuf::from(home).join(rest),
            _ => std::path::PathBuf::from(raw),
        }
    } else if raw.starts_with('/') {
        std::path::PathBuf::from(raw)
    } else {
        match std::env::var("FUSION_ROOT") {
            Ok(root) if !root.is_empty() => std::path::PathBuf::from(root).join(raw),
            _ => std::path::PathBuf::from(raw),
        }
    };
    let pid = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok());
    let pid = match pid {
        Some(p) => p,
        None => {
            tracing::debug!(pidfile = %path.display(), "pidfile probe: missing or unparseable");
            return ProbeResult::Unhealthy {
                reason: UnhealthyReason::ProcessExit,
            };
        }
    };
    let start = std::time::Instant::now();
    let alive = tokio::process::Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await
        .map(|st| st.success())
        .unwrap_or(false);
    if alive {
        ProbeResult::Healthy {
            latency_ms: start.elapsed().as_millis() as u64,
        }
    } else {
        ProbeResult::Unhealthy {
            reason: UnhealthyReason::ProcessExit,
        }
    }
}

pub async fn probe(spec: &ProbeSpec) -> ProbeResult {
    match spec.kind {
        ProbeKind::Http => probe_http(spec).await,
        ProbeKind::Uds => probe_uds(spec).await,
        ProbeKind::Tcp => probe_tcp(spec).await,
        ProbeKind::PidFile => probe_pidfile(spec).await,
    }
}

async fn probe_http(spec: &ProbeSpec) -> ProbeResult {
    let path = spec.path.as_deref().unwrap_or("/health");
    let url = format!("http://127.0.0.1:{}{}", spec.port, path);
    // issue #150: loopback probes must never use the system proxy — when macOS has a system proxy
    // enabled (clash :7897), reqwest reads SystemConfiguration by default and 127.0.0.1 /healthz
    // gets intercepted by clash returning 502, misjudging healthy services as down and triggering
    // restart storms. Force no_proxy, aligning with curl's direct-connect behavior.
    let client = reqwest::Client::builder()
        .timeout(spec.effective_timeout())
        .no_proxy()
        .build()
        .unwrap_or_default();
    let start = std::time::Instant::now();
    match client.get(&url).send().await {
        Ok(resp) => {
            let latency = start.elapsed().as_millis() as u64;
            let status = resp.status().as_u16();
            match classify_status(status) {
                ProbeResult::Healthy { .. } => ProbeResult::Healthy {
                    latency_ms: latency,
                },
                other => other,
            }
        }
        Err(e) => {
            // issue #104: routine probe failures must not WARN per poll cycle —
            // an absent/never-started service fails here every tick and a
            // minimal machine (~90 absent services) flooded the boot log.
            // Failure signal is carried by the runner state machine
            // (transition-gated alerts, #49); keep this at debug.
            tracing::debug!(url = %url, err = %e, "http probe fail");
            if e.is_connect() {
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                }
            } else if e.is_timeout() {
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::Timeout,
                }
            } else {
                ProbeResult::Unhealthy {
                    reason: UnhealthyReason::ConnectionRefused,
                }
            }
        }
    }
}

async fn probe_uds(spec: &ProbeSpec) -> ProbeResult {
    #[cfg(unix)]
    {
        probe_uds_unix(spec).await
    }
    // windows has no UnixStream — UDS probe permanently unreachable (non-restart kind)
    #[cfg(not(unix))]
    {
        let _ = spec;
        ProbeResult::Unhealthy {
            reason: UnhealthyReason::UdsConnectFailed,
        }
    }
}

// issue #230: expand a leading `~/` against HOME so a UDS socket path can be declared
// with the same convention as the #160 pidfile probe. Absolute paths pass through.
// issue #232: resolve agent-studio's socket with the same precedence as upstream
// start.sh. Injected lookup keeps precedence testable and probing side-effect free:
// never create directories, chmod, unlink, or recreate a live daemon's socket.
pub fn resolve_agent_studio_socket<F>(get: F) -> std::path::PathBuf
where
    F: Fn(&str) -> Option<String>,
{
    let trimmed = |key: &str| {
        get(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let expand = |raw: &str| {
        if let Some(rest) = raw.strip_prefix("~/")
            && let Some(home) = trimmed("HOME")
        {
            return format!("{home}/{rest}");
        }
        raw.to_string()
    };
    if let Some(raw) = trimmed("FUSION_STUDIO_SOCKET") {
        return std::path::PathBuf::from(expand(&raw));
    }
    if let Some(dir) = trimmed("FUSION_SOCKET_DIR") {
        return std::path::PathBuf::from(expand(&dir)).join("fusion-studio.sock");
    }
    std::path::PathBuf::from("/tmp/fusion-studio.sock")
}

fn expand_uds_socket(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return format!("{home}/{rest}");
    }
    raw.to_string()
}

#[cfg(unix)]
async fn probe_uds_unix(spec: &ProbeSpec) -> ProbeResult {
    let raw = spec.socket.as_deref().unwrap_or("/tmp/fusion-sv.sock");
    // issue #230: harness socket is declared with a `~` prefix — expand against HOME
    // (same convention as the #160 pidfile probe) so the path resolves at probe time.
    let sock = if spec.service.as_deref() == Some("fusion-agent-studio") {
        let raw = spec.socket.as_deref().unwrap_or("/tmp/fusion-studio.sock");
        // issue #232: an explicit non-default socket (isolated tests, operator override)
        // wins. The table's default sentinel means "resolve the upstream environment
        // precedence now" so daemon-side overrides are honored without mutating files.
        if raw == "/tmp/fusion-studio.sock" {
            resolve_agent_studio_socket(|key| std::env::var(key).ok())
                .to_string_lossy()
                .into_owned()
        } else {
            expand_uds_socket(raw)
        }
    } else {
        expand_uds_socket(raw)
    };
    let conn = tokio::time::timeout(
        spec.effective_timeout(),
        tokio::net::UnixStream::connect(&sock),
    )
    .await;
    let mut stream = match conn {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            // issue #104: same per-poll spam concern as the http arm — debug.
            tracing::debug!(sock = %sock, err = %e, "uds connect fail");
            return ProbeResult::Unhealthy {
                reason: UnhealthyReason::UdsConnectFailed,
            };
        }
        Err(_) => {
            return ProbeResult::Unhealthy {
                reason: UnhealthyReason::Timeout,
            };
        }
    };
    // Send the JSON-RPC envelope. The protocol is newline-delimited (the server reads
    // via lines()/readline()); without \n the peer cannot parse. And a reply must be read
    // to count as alive — write-only would let a dispatch-stuck daemon pass (fake Healthy).
    // Method defaults to the legacy `ping`; issue #230 lets services declare a real health
    // method (harness `hello` returns capabilities + protocol version).
    let method = spec.method.as_deref().unwrap_or("ping");
    let req = format!("{{\"jsonrpc\":\"2.0\",\"method\":\"{method}\",\"id\":1}}\n");
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let strict_agent_studio = spec.service.as_deref() == Some("fusion-agent-studio");
    if !matches!(
        tokio::time::timeout(spec.effective_timeout(), stream.write_all(req.as_bytes())).await,
        Ok(Ok(()))
    ) {
        return ProbeResult::Unhealthy {
            reason: if strict_agent_studio {
                UnhealthyReason::Timeout
            } else {
                UnhealthyReason::UdsBadReply
            },
        };
    }
    let mut buf = [0u8; 512];
    match tokio::time::timeout(spec.effective_timeout(), stream.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            if strict_agent_studio {
                let mut response = Vec::with_capacity(n);
                response.extend_from_slice(&buf[..n]);
                while !response.contains(&b'\n') && response.len() <= 4096 {
                    match tokio::time::timeout(spec.effective_timeout(), stream.read(&mut buf))
                        .await
                    {
                        Ok(Ok(n)) if n > 0 => {
                            response.extend_from_slice(&buf[..n]);
                        }
                        Ok(Ok(_)) | Ok(Err(_)) | Err(_) => break,
                    }
                }
                let Some(newline) = response.iter().position(|byte| *byte == b'\n') else {
                    tracing::debug!(sock = %sock, "agent-studio UDS reply incomplete or oversized");
                    return ProbeResult::Unhealthy {
                        reason: UnhealthyReason::UdsBadReply,
                    };
                };
                let ready = serde_json::from_slice::<serde_json::Value>(&response[..newline])
                    .ok()
                    .is_some_and(|reply| {
                        reply.get("jsonrpc").and_then(|v| v.as_str()) == Some("2.0")
                            && reply.get("id").and_then(|v| v.as_i64()) == Some(1)
                            && reply
                                .get("result")
                                .and_then(|v| v.get("pong"))
                                .and_then(|v| v.as_bool())
                                == Some(true)
                    });
                if ready {
                    ProbeResult::Healthy { latency_ms: 0 }
                } else {
                    tracing::debug!(sock = %sock, "agent-studio UDS ping unsuccessful");
                    ProbeResult::Unhealthy {
                        reason: UnhealthyReason::UdsBadReply,
                    }
                }
            } else {
                ProbeResult::Healthy { latency_ms: 0 }
            }
        }
        Ok(Ok(_)) | Ok(Err(_)) => ProbeResult::Unhealthy {
            reason: UnhealthyReason::UdsBadReply,
        },
        Err(_) => ProbeResult::Unhealthy {
            // issue #232: only agent-studio distinguishes a silent peer as Timeout;
            // generic UDS services retain the established UdsBadReply classification.
            reason: if strict_agent_studio {
                UnhealthyReason::Timeout
            } else {
                UnhealthyReason::UdsBadReply
            },
        },
    }
}

async fn probe_tcp(spec: &ProbeSpec) -> ProbeResult {
    let addr = format!("127.0.0.1:{}", spec.port);
    match tokio::time::timeout(
        spec.effective_timeout(),
        tokio::net::TcpStream::connect(&addr),
    )
    .await
    {
        Ok(Ok(_)) => ProbeResult::Healthy { latency_ms: 0 },
        Ok(Err(_)) => ProbeResult::Unhealthy {
            reason: UnhealthyReason::ConnectionRefused,
        },
        Err(_) => ProbeResult::Unhealthy {
            reason: UnhealthyReason::Timeout,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_probe_spec_http() {
        let s = ProbeSpec::http(11434, "/healthz");
        assert!(matches!(s.kind, ProbeKind::Http));
        assert_eq!(s.port, 11434);
        assert_eq!(s.path.as_deref(), Some("/healthz"));
    }

    #[test]
    fn test_probe_spec_uds() {
        let s = ProbeSpec::uds("/tmp/fusion-sv.sock");
        assert!(matches!(s.kind, ProbeKind::Uds));
        assert_eq!(s.socket.as_deref(), Some("/tmp/fusion-sv.sock"));
    }

    // issue #230: UDS probe with a non-default JSON-RPC method — harness's health
    // contract is `hello` (capabilities + protocol version), not the legacy `ping`.
    #[test]
    fn test_probe_spec_uds_method_override() {
        let s = ProbeSpec::uds_method("/tmp/fusion-harness.sock", "hello");
        assert!(matches!(s.kind, ProbeKind::Uds));
        assert_eq!(s.socket.as_deref(), Some("/tmp/fusion-harness.sock"));
        assert_eq!(s.method.as_deref(), Some("hello"));
        // default ctor keeps the legacy ping fallback (method None → probe sends "ping")
        assert_eq!(ProbeSpec::uds("/tmp/fusion-event.sock").method, None);
    }

    #[tokio::test]
    async fn test_probe_uds_sends_configured_method() {
        use std::os::unix::net::UnixListener as StdUnixListener;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("hello.sock");
        let listener = StdUnixListener::bind(&sock).unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            use std::io::{BufRead, BufReader, Write};
            let (stream, _) = listener.accept().unwrap();
            let mut rdr = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            rdr.read_line(&mut line).unwrap();
            tx.send(line.clone()).unwrap();
            let mut w = stream;
            let reply = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ok\":true,\"protocol\":\"fusion-harness\"}}\n";
            let _ = w.write_all(reply.as_bytes());
        });
        let spec = ProbeSpec::uds_method(sock.to_str().unwrap(), "hello");
        let r = probe_uds_unix(&spec).await;
        assert!(matches!(r, ProbeResult::Healthy { .. }));
        let sent = rx.recv().unwrap();
        assert!(
            sent.contains("\"method\":\"hello\""),
            "probe must send the configured method, got: {sent}"
        );
    }

    // issue #230: harness socket is declared with a `~` prefix ($HOME/.fusion/run/...) —
    // the UDS probe must expand it the same way the #160 pidfile probe does, otherwise
    // the socket never resolves and the service pins permanently Unhealthy.
    #[test]
    fn test_uds_socket_tilde_expansion() {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
        let expanded = expand_uds_socket("~/.fusion/run/harness.sock");
        assert_eq!(
            expanded,
            format!("{home}/.fusion/run/harness.sock"),
            "~ prefix must expand against HOME"
        );
        // absolute paths pass through untouched
        assert_eq!(expand_uds_socket("/tmp/x.sock"), "/tmp/x.sock");
    }

    // issue #79: timeout override constructor + default None (global 2s)
    #[test]
    fn test_probe_spec_timeout_override() {
        let s = ProbeSpec::http(11434, "/healthz");
        assert_eq!(s.timeout, None);
        assert_eq!(s.effective_timeout(), PROBE_TIMEOUT);
        let s = ProbeSpec::http_with_timeout(11434, "/healthz", 10);
        assert_eq!(s.timeout, Some(Duration::from_secs(10)));
        assert_eq!(s.effective_timeout(), Duration::from_secs(10));
        // non-overriding constructors unaffected
        assert_eq!(ProbeSpec::tcp(1).timeout, None);
        assert_eq!(ProbeSpec::uds("/tmp/x.sock").timeout, None);
    }

    #[test]
    fn test_issue232_uds_socket_precedence_and_no_filesystem_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let get = |key: &str| match key {
            "FUSION_STUDIO_SOCKET" => Some("  ~/studio/custom.sock  ".to_string()),
            "FUSION_SOCKET_DIR" => Some("  /tmp/ignored  ".to_string()),
            "HOME" => Some(dir.path().to_string_lossy().into_owned()),
            _ => None,
        };
        let path = resolve_agent_studio_socket(get);
        assert_eq!(path, dir.path().join("studio/custom.sock"));
        assert!(!dir.path().join("studio").exists());
        assert!(!path.exists());

        let get = |key: &str| match key {
            "FUSION_STUDIO_SOCKET" => Some("   ".to_string()),
            "FUSION_SOCKET_DIR" => Some("  /tmp/fusion-studio-test  ".to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_agent_studio_socket(get),
            std::path::PathBuf::from("/tmp/fusion-studio-test/fusion-studio.sock")
        );
        assert!(!std::path::Path::new("/tmp/fusion-studio-test").exists());
        assert_eq!(
            resolve_agent_studio_socket(|_| None),
            std::path::PathBuf::from("/tmp/fusion-studio.sock")
        );
    }

    #[tokio::test]
    async fn test_issue232_uds_strict_ping_response_matrix() {
        use std::io::{BufRead, BufReader, Write};
        use std::os::unix::net::UnixListener;
        let cases = [
            (
                "success",
                Some("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"pong\":true}}\n"),
                true,
            ),
            (
                "json_rpc_error",
                Some("{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32601}}\n"),
                false,
            ),
            (
                "wrong_id",
                Some("{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"pong\":true}}\n"),
                false,
            ),
            (
                "missing_pong",
                Some("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ready\":true}}\n"),
                false,
            ),
            (
                "false_pong",
                Some("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"pong\":false}}\n"),
                false,
            ),
            ("malformed_bytes", Some("not-json\n"), false),
        ];
        for (name, reply, healthy) in cases {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("studio.sock");
            let listener = UnixListener::bind(&sock).unwrap();
            let reply = reply.map(str::to_string);
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = String::new();
                BufReader::new(stream.try_clone().unwrap())
                    .read_line(&mut request)
                    .unwrap();
                if let Some(reply) = reply {
                    stream.write_all(reply.as_bytes()).unwrap();
                }
            });
            let result = probe_uds_unix(&ProbeSpec::agent_studio_uds(sock.to_str().unwrap())).await;
            assert_eq!(
                matches!(result, ProbeResult::Healthy { .. }),
                healthy,
                "{name}"
            );
            if !healthy {
                let ProbeResult::Unhealthy { reason } = result else {
                    unreachable!()
                };
                assert!(reason.restart_eligible(), "{name}");
            }
            server.join().unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.sock");
        let result = probe_uds_unix(&ProbeSpec::agent_studio_uds(missing.to_str().unwrap())).await;
        let ProbeResult::Unhealthy { reason } = result else {
            panic!("missing UDS must be unhealthy")
        };
        assert_eq!(reason, UnhealthyReason::UdsConnectFailed);
        assert!(reason.restart_eligible());
    }

    #[tokio::test]
    async fn test_issue232_uds_fragmented_valid_pong_is_healthy() {
        use std::io::{BufRead, BufReader, Write};
        use std::os::unix::net::UnixListener;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("fragmented.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = String::new();
            BufReader::new(stream.try_clone().unwrap())
                .read_line(&mut request)
                .unwrap();
            stream.write_all(b"{\"jsonrpc\":\"2.0\",").unwrap();
            std::thread::sleep(Duration::from_millis(25));
            stream.write_all(b"\"id\":1,").unwrap();
            std::thread::sleep(Duration::from_millis(25));
            stream.write_all(b"\"result\":{\"pong\":true}}\n").unwrap();
        });
        let result = probe_uds_unix(&ProbeSpec::agent_studio_uds(sock.to_str().unwrap())).await;
        server.join().unwrap();
        assert!(
            matches!(result, ProbeResult::Healthy { .. }),
            "fragmented valid pong must be healthy, got {result:?}"
        );
    }

    #[tokio::test]
    async fn test_issue232_uds_oversized_unterminated_reply_is_rejected() {
        use std::io::{BufRead, BufReader, Write};
        use std::os::unix::net::UnixListener;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("oversized.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = String::new();
            BufReader::new(stream.try_clone().unwrap())
                .read_line(&mut request)
                .unwrap();
            let chunk = vec![b' '; 4096];
            for _ in 0..16 {
                if stream.write_all(&chunk).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let result = probe_uds_unix(&ProbeSpec::agent_studio_uds(sock.to_str().unwrap())).await;
        server.join().unwrap();
        let ProbeResult::Unhealthy { reason } = result else {
            panic!("oversized reply must be unhealthy")
        };
        assert_eq!(reason, UnhealthyReason::UdsBadReply);
    }

    #[tokio::test]
    async fn test_issue232_uds_timeout_and_healthy_http_are_not_ready() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("silent.sock");
        let listener = tokio::net::UnixListener::bind(&sock).unwrap();
        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
        });
        let mut spec = ProbeSpec::agent_studio_uds(sock.to_str().unwrap());
        spec.timeout = Some(Duration::from_millis(50));
        let result = probe_uds_unix(&spec).await;
        let ProbeResult::Unhealthy { reason } = result else {
            panic!("silent UDS must be unhealthy")
        };
        assert!(reason.restart_eligible());
        server.await.unwrap();

        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = http.local_addr().unwrap().port();
        let http_server = tokio::spawn(async move {
            let (mut stream, _) = http.accept().await.unwrap();
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = [0_u8; 512];
            let _ = stream.read(&mut buf).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });
        assert!(matches!(
            probe(&ProbeSpec::http(port, "/health")).await,
            ProbeResult::Healthy { .. }
        ));
        http_server.await.unwrap();
        let result = probe_uds_unix(&ProbeSpec::agent_studio_uds(sock.to_str().unwrap())).await;
        assert!(matches!(result, ProbeResult::Unhealthy { .. }));
    }

    #[test]
    fn test_unhealthy_reason_restart_eligible() {
        // only these enter the restart flow
        assert!(UnhealthyReason::ConnectionRefused.restart_eligible());
        assert!(UnhealthyReason::Timeout.restart_eligible());
        assert!(UnhealthyReason::UdsConnectFailed.restart_eligible());
        assert!(UnhealthyReason::UdsBadReply.restart_eligible());
        assert!(UnhealthyReason::ProcessExit.restart_eligible());
        // BadPath and BadStatus never restart (anti-storm)
        assert!(!UnhealthyReason::BadPath(404).restart_eligible());
        assert!(!UnhealthyReason::BadStatus(500).restart_eligible());
    }

    #[tokio::test]
    async fn test_probe_http_healthy() {
        // connect reqwest to a nonexistent port → ConnectionRefused (no external server needed)
        // here we verify the classify_status pure function
        assert!(matches!(classify_status(200), ProbeResult::Healthy { .. }));
        assert!(matches!(classify_status(204), ProbeResult::Healthy { .. }));
        assert!(matches!(
            classify_status(500),
            ProbeResult::Unhealthy {
                reason: UnhealthyReason::BadStatus(500)
            }
        ));
        assert!(matches!(
            classify_status(404),
            ProbeResult::Unhealthy {
                reason: UnhealthyReason::BadPath(404)
            }
        ));
        assert!(matches!(
            classify_status(405),
            ProbeResult::Unhealthy {
                reason: UnhealthyReason::BadPath(405)
            }
        ));
    }

    // issue #120: PidFile probe three states — live process Healthy / dead pid ProcessExit / missing file ProcessExit
    #[tokio::test]
    async fn test_pidfile_probe_alive_process() {
        let tmp = tempfile::TempDir::new().unwrap();
        let pf = tmp.path().join("x.pid");
        std::fs::write(&pf, format!("{}", std::process::id())).unwrap();
        let spec = ProbeSpec::pidfile(pf.to_str().unwrap());
        assert!(matches!(probe(&spec).await, ProbeResult::Healthy { .. }));
    }

    #[tokio::test]
    async fn test_pidfile_probe_dead_process() {
        let tmp = tempfile::TempDir::new().unwrap();
        let pf = tmp.path().join("x.pid");
        // spawn a child that exits immediately to get a definitely-dead pid
        let mut child = std::process::Command::new("true")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let _ = child.wait();
        std::fs::write(&pf, format!("{pid}")).unwrap();
        let spec = ProbeSpec::pidfile(pf.to_str().unwrap());
        match probe(&spec).await {
            ProbeResult::Unhealthy {
                reason: UnhealthyReason::ProcessExit,
            } => {}
            other => panic!("expect ProcessExit, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_pidfile_probe_missing_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let spec = ProbeSpec::pidfile(tmp.path().join("absent.pid").to_str().unwrap());
        match probe(&spec).await {
            ProbeResult::Unhealthy {
                reason: UnhealthyReason::ProcessExit,
            } => {}
            other => panic!("expect ProcessExit, got {other:?}"),
        }
    }

    // issue #160: `~/`-prefixed pidfile expands against HOME (the fusion-link pidfile lives
    // under $HOME/.fusion-link/; a literal ~ left unexpanded makes the probe always ProcessExit)
    #[tokio::test]
    async fn test_issue160_pidfile_tilde_expansion() {
        let tmp = tempfile::TempDir::new().unwrap();
        let pf = tmp.path().join("fusion-link.pid");
        std::fs::write(&pf, format!("{}", std::process::id())).unwrap();
        let _guard = crate::env_map::tests::EnvGuard::set("HOME", tmp.path().to_str().unwrap());
        let spec = ProbeSpec::pidfile("~/fusion-link.pid");
        assert!(matches!(probe(&spec).await, ProbeResult::Healthy { .. }));
    }
}
