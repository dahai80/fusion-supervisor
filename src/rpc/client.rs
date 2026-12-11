use crate::rpc::schema::{RpcRequest, RpcResponse};
use anyhow::{Result, anyhow};
use serde_json::Value;

// UDS JSON-RPC client (same-host CLI face of the daemon). windows has no UnixStream —
// connecting errors immediately, directing users to the HTTP API face (the daemon HTTP port is cross-platform).
pub struct RpcClient {
    #[cfg(unix)]
    stream: tokio::net::UnixStream,
    #[cfg(not(unix))]
    _priv: (),
}

impl RpcClient {
    pub async fn connect(socket_path: &str) -> Result<Self> {
        #[cfg(unix)]
        {
            let stream = tokio::net::UnixStream::connect(socket_path)
                .await
                .map_err(|e| {
                    anyhow!("daemon not running; start it with `fusion-sv daemon`: {e}")
                })?;
            Ok(Self { stream })
        }
        #[cfg(not(unix))]
        {
            let _ = socket_path;
            Err(anyhow!(
                "uds RPC not supported on this platform; use the daemon HTTP API instead"
            ))
        }
    }

    pub async fn call(&mut self, mut req: RpcRequest) -> Result<RpcResponse> {
        #[cfg(unix)]
        {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
            inject_env_token(&mut req.params);
            let mut s = serde_json::to_string(&req)?;
            s.push('\n');
            self.stream.write_all(s.as_bytes()).await?;
            let mut reader = BufReader::new(&mut self.stream);
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            let resp: RpcResponse = serde_json::from_str(line.trim())?;
            Ok(resp)
        }
        #[cfg(not(unix))]
        {
            let _ = &mut req;
            Err(anyhow!(
                "uds RPC not supported on this platform; use the daemon HTTP API instead"
            ))
        }
    }

    pub async fn ping(&mut self) -> Result<bool> {
        let req = RpcRequest {
            jsonrpc: "2.0".into(),
            method: "ping".into(),
            params: Value::Null,
            id: 1,
        };
        let resp = self.call(req).await?;
        Ok(resp.result.map(|v| v == "pong").unwrap_or(false))
    }
}

// Client-side auth: when the daemon runs with FUSION_SV_TOKEN, every RPC request must carry
// params.token (server.rs rejects all requests without it — ping/status included). Injecting
// here, in the single transport chokepoint, means no call site can forget; an explicit
// params.token set by the caller always wins over the env (explicit beats implicit). Unset or
// empty env keeps the tokenless dev default.
fn inject_env_token(params: &mut Value) {
    let Ok(tok) = std::env::var("FUSION_SV_TOKEN") else {
        return;
    };
    let tok = tok.trim();
    if tok.is_empty() {
        return;
    }
    if params.is_null() {
        *params = serde_json::json!({ "token": tok });
    } else if let Some(obj) = params.as_object_mut() {
        obj.entry("token")
            .or_insert_with(|| Value::String(tok.to_string()));
    }
}

#[cfg(test)]
mod token_tests {
    use super::*;

    // Sequential cases in one #[test]: they share the FUSION_SV_TOKEN env slot, and rust test
    // threads run in parallel by default (same pattern as daemon_lock_tests in main.rs).
    #[test]
    fn test_inject_env_token() {
        // env unset: params untouched (Null stays Null, objects stay tokenless)
        unsafe { std::env::remove_var("FUSION_SV_TOKEN") };
        let mut p = Value::Null;
        inject_env_token(&mut p);
        assert!(p.is_null(), "unset env must leave Null params alone");
        let mut p = serde_json::json!({"service": "x"});
        inject_env_token(&mut p);
        assert_eq!(p, serde_json::json!({"service": "x"}));

        // env set: Null becomes an object carrying the token
        unsafe { std::env::set_var("FUSION_SV_TOKEN", "sekrit") };
        let mut p = Value::Null;
        inject_env_token(&mut p);
        assert_eq!(p, serde_json::json!({"token": "sekrit"}));

        // env set: existing object gains the token alongside other fields
        let mut p = serde_json::json!({"service": "x", "origin": "cli pid=1"});
        inject_env_token(&mut p);
        assert_eq!(p["token"], "sekrit");
        assert_eq!(p["service"], "x");

        // explicit caller token wins over env (or_insert semantics)
        let mut p = serde_json::json!({"token": "explicit"});
        inject_env_token(&mut p);
        assert_eq!(p["token"], "explicit");

        // empty/whitespace env is treated as unset
        unsafe { std::env::set_var("FUSION_SV_TOKEN", "   ") };
        let mut p = Value::Null;
        inject_env_token(&mut p);
        assert!(p.is_null(), "empty env must not mint a token object");

        unsafe { std::env::remove_var("FUSION_SV_TOKEN") };
    }
}
