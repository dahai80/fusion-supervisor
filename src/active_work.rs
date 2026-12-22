use std::io::{BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::time::Duration;

pub type ActiveWorkChecker = Arc<dyn Fn(&str) -> Result<u64, String> + Send + Sync>;

pub fn production_checker() -> ActiveWorkChecker {
    Arc::new(|_service| {
        let socket = crate::probe::resolve_agent_studio_socket(|key| std::env::var(key).ok());
        inspect_socket(&socket)
    })
}

pub fn socket_checker(socket: std::path::PathBuf) -> ActiveWorkChecker {
    Arc::new(move |service| {
        if service != "fusion-agent-studio" {
            return Err("active-work inspection only supports fusion-agent-studio".into());
        }
        inspect_socket(&socket)
    })
}

pub fn refusal_message(
    operation: &str,
    service: &str,
    result: Result<u64, String>,
) -> Option<String> {
    match result {
        Ok(0) => None,
        Ok(count) => Some(format!(
            "{operation} refused: {service} has {count} active sessions; wait for work to finish, see docs/agent-studio-recovery.md"
        )),
        Err(reason) => Some(format!(
            "{operation} refused: active-work inspection unavailable ({reason}); fail-closed to protect sessions, see docs/agent-studio-recovery.md"
        )),
    }
}

pub fn parse_active_sessions(bytes: &[u8]) -> Result<u64, String> {
    let reply: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| "malformed JSON-RPC reply".to_string())?;
    if reply.get("jsonrpc").and_then(|v| v.as_str()) != Some("2.0")
        || reply.get("id").and_then(|v| v.as_i64()) != Some(1)
    {
        return Err("unexpected JSON-RPC envelope".to_string());
    }
    if reply.get("error").is_some() {
        return Err("active-session method unsupported or returned an error".to_string());
    }
    let result = reply
        .get("result")
        .and_then(|v| v.as_object())
        .ok_or_else(|| "missing active-session result".to_string())?;
    if result.len() != 1 {
        return Err("active-session reply has unexpected fields".to_string());
    }
    result
        .get("active_sessions")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| "active_sessions count missing or invalid".to_string())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn validate_peer_uid(result: std::io::Result<libc::ucred>) -> Result<(), String> {
    let credentials = result.map_err(|_| "agent-studio peer uid unavailable".to_string())?;
    if credentials.uid == unsafe { libc::geteuid() } {
        Ok(())
    } else {
        Err("agent-studio peer uid does not match supervisor".to_string())
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn peer_uid_matches(stream: &std::os::unix::net::UnixStream, expected: libc::uid_t) -> bool {
    use std::os::fd::AsRawFd;

    let mut credentials = std::mem::MaybeUninit::<libc::ucred>::uninit();
    let mut length = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            credentials.as_mut_ptr().cast(),
            &mut length,
        )
    };
    result == 0
        && length as usize == std::mem::size_of::<libc::ucred>()
        && unsafe { credentials.assume_init().uid } == expected
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
pub fn validate_peer_uid(result: std::io::Result<libc::xucred>) -> Result<(), String> {
    let credentials = result.map_err(|_| "agent-studio peer uid unavailable".to_string())?;
    if credentials.cr_uid == unsafe { libc::geteuid() } {
        Ok(())
    } else {
        Err("agent-studio peer uid does not match supervisor".to_string())
    }
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
pub fn peer_uid_matches(stream: &std::os::unix::net::UnixStream, expected: libc::uid_t) -> bool {
    use std::os::fd::AsRawFd;

    const LOCAL_PEERCRED: libc::c_int = 1;
    let mut credentials = std::mem::MaybeUninit::<libc::xucred>::uninit();
    let mut length = std::mem::size_of::<libc::xucred>() as libc::socklen_t;
    let result = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            0,
            LOCAL_PEERCRED,
            credentials.as_mut_ptr().cast(),
            &mut length,
        )
    };
    result == 0
        && length as usize >= std::mem::size_of::<libc::xucred>()
        && unsafe { credentials.assume_init().cr_uid } == expected
}

#[cfg(unix)]
fn verify_peer_uid(stream: &std::os::unix::net::UnixStream) -> Result<(), String> {
    if peer_uid_matches(stream, unsafe { libc::geteuid() }) {
        Ok(())
    } else {
        Err("agent-studio peer uid unavailable or mismatched".to_string())
    }
}

#[cfg(unix)]
fn inspect_socket(socket: &std::path::Path) -> Result<u64, String> {
    use std::os::unix::net::UnixStream;

    let mut stream =
        UnixStream::connect(socket).map_err(|_| "agent-studio UDS unavailable".to_string())?;
    verify_peer_uid(&stream)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|_| "cannot set inspection read timeout".to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(|_| "cannot set inspection write timeout".to_string())?;
    stream
        .write_all(br#"{"jsonrpc":"2.0","method":"daemon.active_sessions","params":{},"id":1}"#)
        .and_then(|()| stream.write_all(b"\n"))
        .map_err(|_| "active-session request write failed".to_string())?;
    let mut reader = BufReader::new(stream);
    let mut reply = Vec::new();
    reader
        .by_ref()
        .take(4096)
        .read_until(b'\n', &mut reply)
        .map_err(|_| "active-session reply timed out or failed".to_string())?;
    if reply.len() >= 4096 {
        return Err("active-session reply exceeds size limit".to_string());
    }
    parse_active_sessions(&reply)
}

#[cfg(not(unix))]
fn inspect_socket(_socket: &std::path::Path) -> Result<u64, String> {
    Err("UDS active-session inspection unsupported on this platform".to_string())
}

#[cfg(test)]
mod tests {
    use super::{parse_active_sessions, refusal_message};

    #[test]
    fn test_issue232_active_work_zero_permits_and_positive_refuses() {
        assert!(refusal_message("restart", "fusion-agent-studio", Ok(0)).is_none());
        let refusal = refusal_message("restart", "fusion-agent-studio", Ok(2)).unwrap();
        assert!(refusal.contains("2 active sessions"));
        assert!(refusal.contains("docs/agent-studio-recovery.md"));
    }

    #[test]
    fn test_issue232_active_work_unavailable_refuses() {
        let refusal = refusal_message(
            "drain",
            "fusion-agent-studio",
            Err("method unsupported".to_string()),
        )
        .unwrap();
        assert!(refusal.contains("fail-closed"));
        assert!(refusal.contains("method unsupported"));
    }

    #[test]
    fn test_issue232_active_work_strict_count_only_reply() {
        let good = br#"{"jsonrpc":"2.0","id":1,"result":{"active_sessions":3}}"#;
        assert_eq!(parse_active_sessions(good), Ok(3));
        for bad in [
            br#"{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"missing"}}"#.as_slice(),
            br#"not json"#.as_slice(),
            br#"{"jsonrpc":"2.0","id":1,"result":{"active_sessions":"3"}}"#.as_slice(),
            br#"{"jsonrpc":"2.0","id":1,"result":{"active_sessions":0,"ws_token":"secret"}}"#
                .as_slice(),
            br#"{"jsonrpc":"2.0","id":2,"result":{"active_sessions":0}}"#.as_slice(),
        ] {
            assert!(parse_active_sessions(bad).is_err());
        }
    }
}
