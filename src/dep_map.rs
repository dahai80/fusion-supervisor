// Dependency gate: native service → compose sidecar container service names it depends on.
// up_native explicitly validates each dependency container supervisor_state == Healthy
// before starting; does not rely on implicit layer ordering.
// When compose.enabled=false the caller skips the gate (no compose backend, nothing to wait on).
use std::collections::HashMap;
use std::sync::OnceLock;

// Native service name → dependent compose container service names.
// Only lists services that depend on sidecars; native services not in this
// table have no gate (existing behavior preserved).
fn build_table() -> HashMap<&'static str, Vec<&'static str>> {
    let mut m = HashMap::new();
    // app layer: identity depends on postgres
    m.insert("fusion-identity", vec!["postgres"]);
    // platform layer: rag depends on qdrant
    m.insert("fusion-rag", vec!["qdrant"]);
    // app layer: cowork depends on postgres + redis
    m.insert("fusion-cowork", vec!["postgres", "redis"]);
    // platform layer: model-hub depends on postgres + redis
    m.insert("fusion-model-hub", vec!["postgres", "redis"]);
    m
}

static TABLE: OnceLock<HashMap<&'static str, Vec<&'static str>>> = OnceLock::new();

// Returns the compose container service names this native service depends on.
// Returns an empty slice when there are no dependencies.
pub fn deps_for(name: &str) -> &'static [&'static str] {
    let table = TABLE.get_or_init(build_table);
    table.get(name).map(|v| v.as_slice()).unwrap_or(&[])
}

// issue #183: native-plane services that hard-depend on local postgres (127.0.0.1:5432).
// The compose dep-gate (deps_for) covers the container plane only; native-only deploys
// (the default) had no dependency awareness — a boot with postgres down burned the full
// crash/start-fail retry budget of every PG-backed service (gateway/identity production
// episode 2026-12-03: 41min PG gap, identity terminal Failed, gateway down until 13:41).
pub fn native_pg_dep(name: &str) -> bool {
    matches!(
        name,
        "fusion-gateway" | "fusion-identity" | "fusion-cowork" | "fusion-model-hub"
    )
}

// issue #183: flat retry cadence while a PG dependency is down — dependency-outage relief
// (no crash/start-fail cap accounting). Not the service's fault; re-probe every 300s until
// postgres returns, then normal crash recovery resumes.
pub const PG_DEP_RETRY_SEC: u64 = 300;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_issue183_native_pg_dep() {
        for name in [
            "fusion-gateway",
            "fusion-identity",
            "fusion-cowork",
            "fusion-model-hub",
        ] {
            assert!(native_pg_dep(name), "{name} depends on local postgres");
        }
        for name in ["fusion-mlx", "fusion-rag", "fusion-fake", ""] {
            assert!(!native_pg_dep(name), "{name} must not be a PG dep");
        }
    }

    #[test]
    fn test_identity_deps_postgres() {
        assert_eq!(deps_for("fusion-identity"), &["postgres"]);
    }

    #[test]
    fn test_rag_deps_qdrant() {
        assert_eq!(deps_for("fusion-rag"), &["qdrant"]);
    }

    #[test]
    fn test_cowork_deps_postgres_redis() {
        assert_eq!(deps_for("fusion-cowork"), &["postgres", "redis"]);
    }

    #[test]
    fn test_unknown_service_no_deps() {
        assert!(deps_for("fusion-mlx").is_empty());
        assert!(deps_for("fusion-fake").is_empty());
    }
}
