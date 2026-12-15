// issue #204/#206: DashboardEventV1 SSE push. DashHub is a broadcast bus of pre-encoded
// DashboardEventV1 envelopes; the HTTP face turns it into an SSE stream at
// GET /admin/api/stream/dashboard. Lease lifecycle transitions (grant/renew/revoke/
// expiry/watermark tier) publish lease.state frames so subscribed holders (fusion-web-shell
// MemoryLeaseMonitor, trainer nightly flywheel) learn of a revoke within one tick
// instead of polling lease.state.
// Wire contract: fusion-core contracts/v1/dashboard_event.schema.json —
// { schema_version: "1.0.0", event_type, ts (RFC3339), source, payload }.

use serde_json::{Value, json};
use tokio::sync::broadcast;

pub const DASH_SCHEMA_VERSION: &str = "1.0.0";
pub const DASH_SOURCE: &str = "supervisor";
// heartbeat comment cadence for idle keep-alive (issue #204 requirement)
pub const SSE_HEARTBEAT_SECS: u64 = 15;

// One SSE frame: the `event:` line value + the serialized DashboardEventV1 envelope.
#[derive(Debug, Clone)]
pub struct DashFrame {
    pub event: String,
    pub data: String,
}

#[derive(Clone)]
pub struct DashHub {
    tx: broadcast::Sender<DashFrame>,
}

impl Default for DashHub {
    fn default() -> Self {
        Self::new()
    }
}

impl DashHub {
    // cap 256: lease frames are low-volume; a slow consumer gets RecvError::Lagged
    // (bus drops old frames, consumer writes a lag comment and continues — bounded
    // memory, honest degradation).
    pub fn new() -> Self {
        Self {
            tx: broadcast::channel(256).0,
        }
    }

    // build the v1 envelope and send. No subscribers = send Err → ignore (publish is fire-and-forget).
    pub fn publish(&self, event_type: &str, payload: Value) {
        let ts = rfc3339_now_ms();
        let envelope = json!({
            "schema_version": DASH_SCHEMA_VERSION,
            "event_type": event_type,
            "ts": ts,
            "source": DASH_SOURCE,
            "payload": payload,
        });
        let frame = DashFrame {
            event: event_type.to_string(),
            data: envelope.to_string(),
        };
        if let Err(e) = self.tx.send(frame) {
            tracing::debug!(err = %e, "dash publish had no subscribers");
        }
    }

    pub fn publish_envelope(&self, envelope: Value) {
        let event = envelope
            .get("event_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let source = envelope.get("source").and_then(Value::as_str).unwrap_or("");
        let frame = DashFrame {
            event,
            data: envelope.to_string(),
        };
        if let Err(e) = self.tx.send(frame) {
            tracing::debug!(err = %e, source, "external dash publish had no subscribers");
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<DashFrame> {
        self.tx.subscribe()
    }

    // lease.state payload for a lease record snapshot (contract payload shape, issue #204)
    pub fn lease_state_payload(
        lease_id: &str,
        holder_id: &str,
        role: &str,
        state: &str,
        budget_mb: u64,
        tier: &str,
        expires_at_ms: u64,
    ) -> Value {
        json!({
            "lease_id": lease_id,
            "holder_id": holder_id,
            "role": role,
            "state": state,
            "budget_mb": budget_mb,
            "watermark_tier": tier,
            "expires_at_ms": expires_at_ms,
        })
    }
}

// unix ms → RFC3339 UTC ("YYYY-MM-DDTHH:MM:SS.mmmZ"), no chrono dep (Hinnant civil_from_days).
pub fn rfc3339_from_ms(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let millis = ms % 1000;
    let days = secs.div_euclid(86400);
    let sod = secs.rem_euclid(86400);
    let (y, m, d) = civil_from_days(days);
    let h = sod / 3600;
    let mi = (sod % 3600) / 60;
    let s = sod % 60;
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{millis:03}Z")
}

pub fn rfc3339_now_ms() -> String {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    rfc3339_from_ms(ms)
}

// Howard Hinnant's civil_from_days: days since 1970-01-01 → (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (y + i64::from(m <= 2), m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rfc3339_known_timestamps() {
        assert_eq!(rfc3339_from_ms(0), "1970-01-01T00:00:00.000Z");
        // 2026-12-15T00:00:00Z = 1797292800s
        assert_eq!(
            rfc3339_from_ms(1_797_292_800_000),
            "2026-12-15T00:00:00.000Z"
        );
        // leap-year day: 2024-02-29T12:34:56.789Z = 1709210096.789s
        assert_eq!(
            rfc3339_from_ms(1_709_210_096_789),
            "2024-02-29T12:34:56.789Z"
        );
    }

    #[test]
    fn test_lease_state_payload_shape() {
        let v = DashHub::lease_state_payload(
            "ls_abc",
            "trainer-1",
            "trainer",
            "GRANTED",
            24576,
            "RED",
            123456,
        );
        assert_eq!(v["lease_id"], "ls_abc");
        assert_eq!(v["holder_id"], "trainer-1");
        assert_eq!(v["state"], "GRANTED");
        assert_eq!(v["budget_mb"], 24576);
        assert_eq!(v["watermark_tier"], "RED");
        assert_eq!(v["expires_at_ms"], 123456);
    }

    #[test]
    fn test_publish_envelope_shape() {
        let hub = DashHub::new();
        let mut rx = hub.subscribe();
        hub.publish(
            "lease.state",
            DashHub::lease_state_payload("ls_x", "h", "sandbox", "EXPIRED", 1, "YELLOW", 9),
        );
        let f = rx.try_recv().expect("frame buffered");
        assert_eq!(f.event, "lease.state");
        let env: serde_json::Value = serde_json::from_str(&f.data).unwrap();
        assert_eq!(env["schema_version"], "1.0.0");
        assert_eq!(env["event_type"], "lease.state");
        assert_eq!(env["source"], "supervisor");
        assert_eq!(env["payload"]["state"], "EXPIRED");
        // ts must parse as RFC3339 (contract: format date-time)
        assert!(env["ts"].as_str().unwrap().ends_with('Z'));
    }
}
