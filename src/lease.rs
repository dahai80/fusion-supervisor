// issue #199: memory-lease runtime. LeaseManager state machine + protocol v1.0.0 types
// (source: factory-research/docs/factory-archi.md §Memory Lease). Pure logic with an
// injected `now_ms` clock for deterministic tests. The RPC face (lease.acquire/renew/
// release/state) lives in rpc/schema.rs + rpc/server.rs; the tick integration
// (TTL reaper + watermark tiers + breaker) is SupervisorCore::check_leases.

use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

pub type MemorySampleFn = Arc<dyn Fn() -> Option<(u64, u64)> + Send + Sync>;

// ---- protocol v1.0.0 wire types (field names mirror contracts/v1/memory_lease.schema.json) ----

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LeaseMode {
    FactoryMode,
    TrainingMode,
    BenchExclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LeaseRole {
    Trainer,
    Inference,
    Sandbox,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RevokeReason {
    ModeSwitch,
    MemoryPressureCritical,
    BudgetExceeded,
    TtlExpired,
}

impl RevokeReason {
    pub fn label(&self) -> &'static str {
        match self {
            RevokeReason::ModeSwitch => "MODE_SWITCH",
            RevokeReason::MemoryPressureCritical => "MEMORY_PRESSURE_CRITICAL",
            RevokeReason::BudgetExceeded => "BUDGET_EXCEEDED",
            RevokeReason::TtlExpired => "TTL_EXPIRED",
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseAcquireParams {
    pub holder_id: String,
    pub role: LeaseRole,
    pub requested_mode: LeaseMode,
    pub memory_budget_mb: u64,
    pub ttl_ms: u64,
    pub priority: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseRenewParams {
    pub lease_id: String,
    pub fencing_token: u64,
    pub actual_rss_mb: u64,
    pub actual_metal_mb: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseReleaseParams {
    pub lease_id: String,
    pub fencing_token: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseRevokeParams {
    pub lease_id: String,
    pub reason: RevokeReason,
    pub drain_timeout_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GrantStatus {
    Granted,
    QueuedDraining,
    Denied,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseGrant {
    pub status: GrantStatus,
    pub lease_id: Option<String>,
    pub fencing_token: Option<u64>,
    pub granted_budget_mb: Option<u64>,
    pub expires_at_ms: Option<u64>,
    pub heartbeat_interval_ms: Option<u64>,
}

fn denied_grant() -> LeaseGrant {
    LeaseGrant {
        status: GrantStatus::Denied,
        lease_id: None,
        fencing_token: None,
        granted_budget_mb: None,
        expires_at_ms: None,
        heartbeat_interval_ms: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RenewStatus {
    Renewed,
    Rejected,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseRenewResult {
    pub status: RenewStatus,
    pub expires_at_ms: Option<u64>,
    // REJECTED reason: UNKNOWN_LEASE | STALE_TOKEN | NOT_GRANTED | LEASE_EXPIRED | BUDGET_EXCEEDED
    pub reason: Option<String>,
}

fn rejected(reason: &str) -> LeaseRenewResult {
    LeaseRenewResult {
        status: RenewStatus::Rejected,
        expires_at_ms: None,
        reason: Some(reason.to_string()),
    }
}

// ---- runtime state ----

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LeaseState {
    Granted,
    Expired,
    Revoked,
}

#[derive(Debug, Clone)]
pub struct LeaseRecord {
    pub lease_id: String,
    pub holder_id: String,
    pub role: LeaseRole,
    pub fencing_token: u64,
    pub granted_budget_mb: u64,
    pub ttl_ms: u64,
    pub expires_at_ms: u64,
    pub priority: u32,
    pub state: LeaseState,
    pub last_rss_mb: u64,
    pub last_metal_mb: u64,
    pub over_budget_streak: u32,
    // REVOKED records purge after the drain window elapses (reap); GRANTED/EXPIRED stay for audit
    pub revoke_deadline_ms: u64,
}

impl LeaseRecord {
    fn holds_memory(&self) -> bool {
        self.state == LeaseState::Granted
    }
}

// issue #204: wire-label helpers for DashboardEventV1 lease.state frames
impl LeaseRole {
    pub fn label(&self) -> &'static str {
        match self {
            LeaseRole::Trainer => "trainer",
            LeaseRole::Inference => "inference",
            LeaseRole::Sandbox => "sandbox",
        }
    }
}

impl LeaseState {
    pub fn label(&self) -> &'static str {
        match self {
            LeaseState::Granted => "GRANTED",
            LeaseState::Expired => "EXPIRED",
            LeaseState::Revoked => "REVOKED",
        }
    }
}

// ---- watermark tiers + breaker ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryTier {
    Normal,
    Yellow,
    Red,
}

impl MemoryTier {
    pub fn label(&self) -> &'static str {
        match self {
            MemoryTier::Normal => "NORMAL",
            MemoryTier::Yellow => "YELLOW",
            MemoryTier::Red => "RED",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open,
}

// issue #199 deliverable 5: breaker keyed on memory tier. Open on Red (deny ALL new lease
// grants), Closed restored when the tier recovers to Normal. Yellow degrades sandbox
// admission only (the tier gate in acquire) without opening the breaker.
#[derive(Debug)]
pub struct WatermarkBreaker {
    pub state: BreakerState,
    pub open_count: u64,
}

// one tick_watermark outcome, for the caller to alert/log
#[derive(Debug, Default)]
pub struct WatermarkTick {
    pub sampled: bool,
    pub tier: Option<MemoryTier>,
    pub tier_changed: bool,
    pub breaker_state: Option<BreakerState>,
    pub breaker_changed: bool,
    pub revokes: Vec<LeaseRevokeParams>,
}

pub struct LeaseManager {
    pub cfg: crate::config::LeaseConfig,
    mode: LeaseMode,
    leases: HashMap<String, LeaseRecord>,
    next_token: u64,
    seq: u64,
    tier: MemoryTier,
    breaker: WatermarkBreaker,
    sampler: Option<MemorySampleFn>,
}

impl LeaseManager {
    pub fn new(cfg: crate::config::LeaseConfig) -> Self {
        Self {
            cfg,
            mode: LeaseMode::FactoryMode,
            leases: HashMap::new(),
            next_token: 0,
            seq: 0,
            tier: MemoryTier::Normal,
            breaker: WatermarkBreaker {
                state: BreakerState::Closed,
                open_count: 0,
            },
            sampler: None,
        }
    }

    pub fn with_sampler(mut self, f: MemorySampleFn) -> Self {
        self.sampler = Some(f);
        self
    }

    pub fn mode(&self) -> LeaseMode {
        self.mode
    }

    pub fn tier(&self) -> MemoryTier {
        self.tier
    }

    pub fn breaker_state(&self) -> BreakerState {
        self.breaker.state
    }

    pub fn lease_count(&self) -> usize {
        self.leases.len()
    }

    // issue #202: holder lookup for event attribution before a release removes the record
    pub fn holder_of(&self, lease_id: &str) -> Option<String> {
        self.leases.get(lease_id).map(|l| l.holder_id.clone())
    }

    // issue #204: record snapshot for dashboard frame emission (renew arm)
    pub fn record_of(&self, lease_id: &str) -> Option<LeaseRecord> {
        self.leases.get(lease_id).cloned()
    }

    // issue #204: snapshots of all GRANTED leases (watermark tier-change frames)
    pub fn granted_leases(&self) -> Vec<LeaseRecord> {
        self.leases
            .values()
            .filter(|l| l.state == LeaseState::Granted)
            .cloned()
            .collect()
    }

    fn next_lease_id(&mut self, now_ms: u64) -> String {
        self.seq += 1;
        format!("ls_{:06x}{:012x}", self.seq, now_ms % 0xffff_ffff_ffff)
    }

    fn drain_ms(&self) -> u64 {
        self.cfg.drain_timeout_ms
    }

    // active (state=Granted) budget held by one role
    fn role_budget_held(&self, role: LeaseRole) -> u64 {
        self.leases
            .values()
            .filter(|l| l.role == role && l.holds_memory())
            .map(|l| l.granted_budget_mb)
            .sum()
    }

    fn has_pending_drain(&self) -> bool {
        self.leases
            .values()
            .any(|l| l.state == LeaseState::Revoked && l.revoke_deadline_ms > 0)
    }

    fn maybe_restore_factory(&mut self) {
        if self.mode == LeaseMode::TrainingMode
            && !self
                .leases
                .values()
                .any(|l| l.role == LeaseRole::Trainer && l.holds_memory())
        {
            self.mode = LeaseMode::FactoryMode;
            tracing::info!("lease mode restored to FACTORY_MODE (no active trainer leases)");
        }
        if self.mode == LeaseMode::BenchExclusive && !self.leases.values().any(|l| l.holds_memory())
        {
            self.mode = LeaseMode::FactoryMode;
            tracing::info!(
                "lease mode restored to FACTORY_MODE (no active bench-exclusive leases)"
            );
        }
    }

    fn grant_new(
        &mut self,
        p: &LeaseAcquireParams,
        now_ms: u64,
        granted_budget_mb: u64,
    ) -> LeaseGrant {
        self.next_token += 1;
        let lease_id = self.next_lease_id(now_ms);
        let expires_at_ms = now_ms + p.ttl_ms;
        self.leases.insert(
            lease_id.clone(),
            LeaseRecord {
                lease_id: lease_id.clone(),
                holder_id: p.holder_id.clone(),
                role: p.role,
                fencing_token: self.next_token,
                granted_budget_mb,
                ttl_ms: p.ttl_ms,
                expires_at_ms,
                priority: p.priority,
                state: LeaseState::Granted,
                last_rss_mb: 0,
                last_metal_mb: 0,
                over_budget_streak: 0,
                revoke_deadline_ms: 0,
            },
        );
        tracing::info!(
            lease_id = %lease_id,
            holder = %p.holder_id,
            role = ?p.role,
            budget_mb = granted_budget_mb,
            fencing_token = self.next_token,
            "lease granted"
        );
        LeaseGrant {
            status: GrantStatus::Granted,
            lease_id: Some(lease_id),
            fencing_token: Some(self.next_token),
            granted_budget_mb: Some(granted_budget_mb),
            expires_at_ms: Some(expires_at_ms),
            heartbeat_interval_ms: Some(self.cfg.heartbeat_interval_ms),
        }
    }

    // lease.acquire admission. Rules (archi doc §Memory Lease):
    // - TRAINING_MODE requested while FACTORY_MODE: trainer only; active inference/sandbox
    //   leases (or a drain still in flight) → QUEUED_DRAINING + revoke them (MODE_SWITCH).
    // - FACTORY_MODE: trainer denied (would fight inference for unified memory).
    // - Yellow watermark: new sandbox leases denied. Breaker open: everything denied.
    // - Per-role quota caps from config; exceeding → DENIED.
    pub fn acquire(&mut self, p: LeaseAcquireParams, now_ms: u64) -> LeaseGrant {
        if self.breaker.state == BreakerState::Open {
            tracing::warn!(holder = %p.holder_id, "lease acquire denied: memory breaker open");
            return denied_grant();
        }
        // clamp degenerate TTL (schema floor is 5000; code floor 1000 keeps tests light)
        let p = LeaseAcquireParams {
            ttl_ms: p.ttl_ms.max(1000),
            ..p
        };
        match (p.requested_mode, p.role) {
            (LeaseMode::FactoryMode, LeaseRole::Trainer) => {
                tracing::warn!(
                    holder = %p.holder_id,
                    "lease acquire denied: trainer lease requires TRAINING_MODE"
                );
                denied_grant()
            }
            (LeaseMode::TrainingMode, LeaseRole::Trainer) => {
                if self.mode == LeaseMode::BenchExclusive {
                    let active: Vec<String> = self
                        .leases
                        .values()
                        .filter(|l| l.role != LeaseRole::Trainer && l.holds_memory())
                        .map(|l| l.lease_id.clone())
                        .collect();
                    let draining = self.has_pending_drain();
                    if !active.is_empty() || draining {
                        for lease_id in &active {
                            self.revoke_record(lease_id, RevokeReason::ModeSwitch, now_ms);
                        }
                        tracing::info!(
                            revoked = active.len(),
                            "TRAINING_MODE acquire: revoked bench-exclusive leases, caller must retry (QUEUED_DRAINING)"
                        );
                        self.mode = LeaseMode::TrainingMode;
                        return LeaseGrant {
                            status: GrantStatus::QueuedDraining,
                            ..denied_grant()
                        };
                    }
                    self.mode = LeaseMode::TrainingMode;
                    tracing::info!("lease mode switched to TRAINING_MODE");
                }
                if self.mode == LeaseMode::FactoryMode {
                    let active: Vec<String> = self
                        .leases
                        .values()
                        .filter(|l| l.role != LeaseRole::Trainer && l.holds_memory())
                        .map(|l| l.lease_id.clone())
                        .collect();
                    let draining = self.has_pending_drain();
                    if !active.is_empty() || draining {
                        for lease_id in &active {
                            self.revoke_record(lease_id, RevokeReason::ModeSwitch, now_ms);
                        }
                        tracing::info!(
                            revoked = active.len(),
                            "TRAINING_MODE acquire: revoked factory/bench leases, caller must retry (QUEUED_DRAINING)"
                        );
                        self.mode = LeaseMode::TrainingMode;
                        return LeaseGrant {
                            status: GrantStatus::QueuedDraining,
                            ..denied_grant()
                        };
                    }
                    self.mode = LeaseMode::TrainingMode;
                    tracing::info!("lease mode switched to TRAINING_MODE");
                }
                if self.mode == LeaseMode::TrainingMode && self.has_pending_drain() {
                    tracing::info!(
                        "TRAINING_MODE acquire: drain still pending, caller must retry (QUEUED_DRAINING)"
                    );
                    return LeaseGrant {
                        status: GrantStatus::QueuedDraining,
                        ..denied_grant()
                    };
                }
                let held = self.role_budget_held(LeaseRole::Trainer);
                if held + p.memory_budget_mb > self.cfg.training_mb {
                    tracing::warn!(
                        holder = %p.holder_id,
                        held_mb = held,
                        want_mb = p.memory_budget_mb,
                        cap_mb = self.cfg.training_mb,
                        "lease acquire denied: trainer quota exceeded"
                    );
                    return denied_grant();
                }
                self.grant_new(&p, now_ms, p.memory_budget_mb)
            }
            (LeaseMode::TrainingMode, _) => {
                tracing::warn!(
                    holder = %p.holder_id,
                    "lease acquire denied: non-trainer leases require FACTORY_MODE"
                );
                denied_grant()
            }
            (LeaseMode::FactoryMode, role @ (LeaseRole::Inference | LeaseRole::Sandbox)) => {
                if self.mode == LeaseMode::BenchExclusive {
                    tracing::warn!(holder = %p.holder_id, "lease acquire denied: FACTORY_MODE blocked during BENCH_EXCLUSIVE");
                    return denied_grant();
                }
                if self.tier == MemoryTier::Yellow && role == LeaseRole::Sandbox {
                    tracing::warn!(
                        holder = %p.holder_id,
                        "lease acquire denied: memory watermark YELLOW blocks new sandbox leases"
                    );
                    return denied_grant();
                }
                let cap = if role == LeaseRole::Inference {
                    self.cfg.factory_inference_mb
                } else {
                    self.cfg.factory_sandbox_mb
                };
                let held = self.role_budget_held(role);
                if held + p.memory_budget_mb > cap {
                    tracing::warn!(
                        holder = %p.holder_id,
                        held_mb = held,
                        want_mb = p.memory_budget_mb,
                        cap_mb = cap,
                        "lease acquire denied: role quota exceeded"
                    );
                    return denied_grant();
                }
                self.grant_new(&p, now_ms, p.memory_budget_mb)
            }
            (LeaseMode::BenchExclusive, role @ (LeaseRole::Inference | LeaseRole::Sandbox)) => {
                if self.mode == LeaseMode::TrainingMode {
                    tracing::warn!(holder = %p.holder_id, "lease acquire denied: BENCH_EXCLUSIVE blocked during TRAINING_MODE");
                    return denied_grant();
                }
                if self.mode == LeaseMode::FactoryMode {
                    let active: Vec<String> = self
                        .leases
                        .values()
                        .filter(|l| l.holds_memory())
                        .map(|l| l.lease_id.clone())
                        .collect();
                    let draining = self.has_pending_drain();
                    if !active.is_empty() || draining {
                        for lease_id in &active {
                            self.revoke_record(lease_id, RevokeReason::ModeSwitch, now_ms);
                        }
                        tracing::info!(
                            revoked = active.len(),
                            "BENCH_EXCLUSIVE acquire: revoked factory leases, caller must retry (QUEUED_DRAINING)"
                        );
                        self.mode = LeaseMode::BenchExclusive;
                        return LeaseGrant {
                            status: GrantStatus::QueuedDraining,
                            ..denied_grant()
                        };
                    }
                    self.mode = LeaseMode::BenchExclusive;
                    tracing::info!("lease mode switched to BENCH_EXCLUSIVE");
                }
                let cap = if role == LeaseRole::Inference {
                    self.cfg.factory_inference_mb
                } else {
                    self.cfg.factory_sandbox_mb
                };
                let held = self.role_budget_held(role);
                if held + p.memory_budget_mb > cap {
                    tracing::warn!(holder = %p.holder_id, held_mb = held, want_mb = p.memory_budget_mb, cap_mb = cap, "lease acquire denied: role quota exceeded");
                    return denied_grant();
                }
                self.grant_new(&p, now_ms, p.memory_budget_mb)
            }
            (LeaseMode::BenchExclusive, LeaseRole::Trainer) => {
                tracing::warn!(holder = %p.holder_id, "lease acquire denied: trainer lease requires TRAINING_MODE");
                denied_grant()
            }
        }
    }

    // lease.renew. Fail-closed: stale fencing token or unknown/expired lease is rejected.
    // Sustained over-budget (actual_metal_mb > 105% of granted for `budget_over_streak`
    // consecutive renews) revokes the lease (BUDGET_EXCEEDED, P0 leak signal).
    pub fn renew(&mut self, p: LeaseRenewParams, now_ms: u64) -> LeaseRenewResult {
        let Some(rec) = self.leases.get_mut(&p.lease_id) else {
            tracing::warn!(lease_id = %p.lease_id, "lease renew rejected: unknown lease");
            return rejected("UNKNOWN_LEASE");
        };
        if rec.fencing_token != p.fencing_token {
            tracing::warn!(
                lease_id = %p.lease_id,
                got = p.fencing_token,
                want = rec.fencing_token,
                "lease renew rejected: stale fencing token (fail-closed)"
            );
            return rejected("STALE_TOKEN");
        }
        match rec.state {
            LeaseState::Revoked => return rejected("NOT_GRANTED"),
            LeaseState::Expired => return rejected("LEASE_EXPIRED"),
            LeaseState::Granted => {}
        }
        if now_ms > rec.expires_at_ms {
            rec.state = LeaseState::Expired;
            tracing::warn!(lease_id = %p.lease_id, "lease renew rejected: TTL expired");
            return rejected("LEASE_EXPIRED");
        }
        let limit = rec
            .granted_budget_mb
            .saturating_mul(105)
            .saturating_div(100);
        if limit > 0 && p.actual_metal_mb > limit {
            rec.over_budget_streak += 1;
            if rec.over_budget_streak >= self.cfg.budget_over_streak.max(1) {
                let lease_id = rec.lease_id.clone();
                tracing::error!(
                    lease_id = %lease_id,
                    metal_mb = p.actual_metal_mb,
                    granted_mb = rec.granted_budget_mb,
                    "lease revoked: metal budget exceeded 105% for {} consecutive renews (P0 leak signal)",
                    rec.over_budget_streak
                );
                self.revoke_record(&lease_id, RevokeReason::BudgetExceeded, now_ms);
                return rejected("BUDGET_EXCEEDED");
            }
        } else {
            rec.over_budget_streak = 0;
        }
        let rec = self.leases.get_mut(&p.lease_id).unwrap();
        rec.last_rss_mb = p.actual_rss_mb;
        rec.last_metal_mb = p.actual_metal_mb;
        rec.expires_at_ms = now_ms + rec.ttl_ms;
        LeaseRenewResult {
            status: RenewStatus::Renewed,
            expires_at_ms: Some(rec.expires_at_ms),
            reason: None,
        }
    }

    // lease.release. Caller must present the current fencing token.
    pub fn release(&mut self, p: LeaseReleaseParams, now_ms: u64) -> anyhow::Result<()> {
        let Some(rec) = self.leases.get(&p.lease_id) else {
            anyhow::bail!("unknown lease {}", p.lease_id);
        };
        if rec.fencing_token != p.fencing_token {
            anyhow::bail!("stale fencing token for lease {}", p.lease_id);
        }
        let was_granted = rec.state == LeaseState::Granted;
        let role = rec.role;
        self.leases.remove(&p.lease_id);
        if was_granted {
            tracing::info!(lease_id = %p.lease_id, role = ?role, "lease released");
        }
        self.maybe_restore_factory();
        let _ = now_ms;
        Ok(())
    }

    // issue #202: operator force-revoke. Marks the lease REVOKED with the configured drain
    // window (same semantics as mode-switch revokes) — budget is released immediately, the
    // holder observes REVOKED via lease.state, and the record is purged by reap() once the
    // window passes. No new wire reason value: the v1 RevokeReason enum stays untouched.
    pub fn operator_revoke(&mut self, lease_id: &str, now_ms: u64) -> anyhow::Result<LeaseRecord> {
        let deadline = now_ms + self.drain_ms();
        let rec = self
            .leases
            .get_mut(lease_id)
            .ok_or_else(|| anyhow::anyhow!("unknown lease {lease_id}"))?;
        if rec.state == LeaseState::Revoked {
            anyhow::bail!("lease {lease_id} already revoked");
        }
        tracing::warn!(
            lease_id = %rec.lease_id,
            holder = %rec.holder_id,
            "lease revoked by operator"
        );
        rec.state = LeaseState::Revoked;
        rec.revoke_deadline_ms = deadline;
        let snapshot = rec.clone();
        self.maybe_restore_factory();
        Ok(snapshot)
    }

    fn revoke_record(&mut self, lease_id: &str, reason: RevokeReason, now_ms: u64) {
        let deadline = now_ms + self.drain_ms();
        if let Some(rec) = self.leases.get_mut(lease_id) {
            rec.state = LeaseState::Revoked;
            rec.revoke_deadline_ms = deadline;
        }
        let _ = reason;
    }

    // TTL reaper + revoked-record purge. Returns revokes the caller must push/alert:
    // GRANTED leases past expiry → EXPIRED (revoke TTL_EXPIRED, drain 0); REVOKED records
    // past their drain window are dropped from the map.
    pub fn reap(&mut self, now_ms: u64) -> Vec<LeaseRevokeParams> {
        let mut revokes = Vec::new();
        for rec in self.leases.values_mut() {
            if rec.state == LeaseState::Granted && now_ms > rec.expires_at_ms {
                rec.state = LeaseState::Expired;
                tracing::warn!(lease_id = %rec.lease_id, holder = %rec.holder_id, "lease TTL expired");
                revokes.push(LeaseRevokeParams {
                    lease_id: rec.lease_id.clone(),
                    reason: RevokeReason::TtlExpired,
                    drain_timeout_ms: 0,
                });
            }
        }
        let drained: Vec<String> = self
            .leases
            .iter()
            .filter(|(_, l)| {
                l.state == LeaseState::Revoked
                    && l.revoke_deadline_ms > 0
                    && now_ms > l.revoke_deadline_ms
            })
            .map(|(k, _)| k.clone())
            .collect();
        for k in drained {
            if let Some(rec) = self.leases.remove(&k) {
                tracing::info!(lease_id = %k, holder = %rec.holder_id, "revoked lease purged after drain window");
            }
        }
        self.maybe_restore_factory();
        revokes
    }

    // watermark tick: sample unified memory, advance tier + breaker, on RED revoke all
    // sandbox leases (MEMORY_PRESSURE_CRITICAL, lowest priority first).
    pub fn tick_watermark(&mut self, now_ms: u64) -> WatermarkTick {
        let mut out = WatermarkTick::default();
        let Some(sampler) = &self.sampler else {
            return out;
        };
        let Some((available_mb, total_mb)) = sampler() else {
            return out;
        };
        out.sampled = true;
        if total_mb == 0 {
            return out;
        }
        let free_pct = available_mb.saturating_mul(100) / total_mb;
        let new_tier = if free_pct < self.cfg.hard_pct {
            MemoryTier::Red
        } else if free_pct < self.cfg.soft_pct {
            MemoryTier::Yellow
        } else {
            MemoryTier::Normal
        };
        if new_tier != self.tier {
            tracing::warn!(
                free_pct,
                available_mb,
                total_mb,
                tier = new_tier.label(),
                prev = self.tier.label(),
                "memory watermark tier changed"
            );
            self.tier = new_tier;
            out.tier = Some(new_tier);
            out.tier_changed = true;
        } else {
            out.tier = Some(new_tier);
        }
        // breaker keyed on tier
        let new_breaker = if new_tier == MemoryTier::Red {
            BreakerState::Open
        } else if new_tier == MemoryTier::Normal {
            BreakerState::Closed
        } else {
            self.breaker.state
        };
        if new_breaker != self.breaker.state {
            if new_breaker == BreakerState::Open {
                self.breaker.open_count += 1;
            }
            tracing::warn!(state = ?new_breaker, tier = new_tier.label(), "memory watermark breaker transition");
            self.breaker.state = new_breaker;
            out.breaker_state = Some(new_breaker);
            out.breaker_changed = true;
        } else {
            out.breaker_state = Some(new_breaker);
        }
        if new_tier == MemoryTier::Red {
            let mut sandboxes: Vec<(u32, String)> = self
                .leases
                .values()
                .filter(|l| l.role == LeaseRole::Sandbox && l.holds_memory())
                .map(|l| (l.priority, l.lease_id.clone()))
                .collect();
            sandboxes.sort();
            for (_, lease_id) in sandboxes {
                tracing::warn!(lease_id = %lease_id, "RED watermark: revoking sandbox lease");
                self.revoke_record(&lease_id, RevokeReason::MemoryPressureCritical, now_ms);
                out.revokes.push(LeaseRevokeParams {
                    lease_id,
                    reason: RevokeReason::MemoryPressureCritical,
                    drain_timeout_ms: self.drain_ms(),
                });
            }
        }
        out
    }

    // lease.state snapshot (RPC face + operators)
    pub fn state_json(&self, now_ms: u64) -> serde_json::Value {
        let mut leases: Vec<&LeaseRecord> = self.leases.values().collect();
        leases.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        json!({
            "enabled": true,
            "mode": self.mode,
            "tier": self.tier.label(),
            "breaker": if self.breaker.state == BreakerState::Open { "OPEN" } else { "CLOSED" },
            "next_fencing_token": self.next_token + 1,
            "now_ms": now_ms,
            "leases": leases.iter().map(|l| json!({
                "lease_id": l.lease_id,
                "holder_id": l.holder_id,
                "role": l.role,
                "state": l.state,
                "fencing_token": l.fencing_token,
                "granted_budget_mb": l.granted_budget_mb,
                "expires_at_ms": l.expires_at_ms,
                "priority": l.priority,
                "actual_rss_mb": l.last_rss_mb,
                "actual_metal_mb": l.last_metal_mb,
            })).collect::<Vec<_>>(),
        })
    }
}

// issue #199 deliverable 4: unified-memory sampler (macOS). free+inactive+purgeable pages
// via host_statistics64, total via sysctl hw.memsize. Non-macOS builds have no sampler
// (windows-check stays green); the caller treats None as "skip watermark tick".
#[cfg(target_os = "macos")]
#[allow(deprecated)] // libc::mach_host_self is deprecated in favor of the mach2 crate; not worth a new dep
pub fn macos_memory_sample() -> Option<(u64, u64)> {
    unsafe {
        let host = libc::mach_host_self();
        let mut stat: libc::vm_statistics64 = std::mem::zeroed();
        let mut count = (std::mem::size_of::<libc::vm_statistics64>()
            / std::mem::size_of::<libc::integer_t>())
            as libc::mach_msg_type_number_t;
        let ret = libc::host_statistics64(
            host,
            libc::HOST_VM_INFO64,
            &mut stat as *mut _ as libc::host_info64_t,
            &mut count,
        );
        if ret != libc::KERN_SUCCESS {
            return None;
        }
        let page_size = libc::sysconf(libc::_SC_PAGESIZE);
        if page_size <= 0 {
            return None;
        }
        let page_size = page_size as u64;
        let mut memsize: u64 = 0;
        let mut len: libc::size_t = std::mem::size_of::<u64>();
        let mib = [libc::CTL_HW, libc::HW_MEMSIZE];
        if libc::sysctl(
            mib.as_ptr() as *mut libc::c_int,
            2,
            &mut memsize as *mut u64 as *mut libc::c_void,
            &mut len,
            std::ptr::null_mut(),
            0,
        ) != 0
            || memsize == 0
        {
            return None;
        }
        let avail = (stat.free_count + stat.inactive_count + stat.purgeable_count) as u64
            * page_size as u64;
        Some((avail, memsize))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn mgr() -> LeaseManager {
        LeaseManager::new(crate::config::LeaseConfig::default())
    }

    fn acquire_params(
        holder: &str,
        role: LeaseRole,
        mode: LeaseMode,
        budget: u64,
    ) -> LeaseAcquireParams {
        LeaseAcquireParams {
            holder_id: holder.into(),
            role,
            requested_mode: mode,
            memory_budget_mb: budget,
            ttl_ms: 30000,
            priority: 10,
        }
    }

    fn renew_params(lease_id: &str, token: u64, metal: u64) -> LeaseRenewParams {
        LeaseRenewParams {
            lease_id: lease_id.into(),
            fencing_token: token,
            actual_rss_mb: metal,
            actual_metal_mb: metal,
        }
    }

    #[test]
    fn test_issue202_operator_revoke() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params("nightly", LeaseRole::Trainer, LeaseMode::TrainingMode, 8192),
            1000,
        );
        assert_eq!(g.status, GrantStatus::Granted);
        let lease_id = g.lease_id.clone().unwrap();
        // unknown lease errors
        assert!(m.operator_revoke("ls_nope", 2000).is_err());
        // revoke marks REVOKED with drain window, budget freed, FACTORY restored
        let snap = m.operator_revoke(&lease_id, 2000).unwrap();
        assert_eq!(snap.state, LeaseState::Revoked);
        assert_eq!(m.mode(), LeaseMode::FactoryMode);
        assert_eq!(m.role_budget_held(LeaseRole::Trainer), 0);
        assert!(m.has_pending_drain(), "drain window pending");
        // double revoke errors
        assert!(m.operator_revoke(&lease_id, 3000).is_err());
        // record purged by reap after the drain window
        let drained = m.reap(2000 + m.cfg.drain_timeout_ms + 1);
        assert!(drained.is_empty());
        assert!(m.holder_of(&lease_id).is_none());
        // drain window gone: factory acquire grants again
        let g2 = m.acquire(
            acquire_params("infer", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            3000,
        );
        assert_eq!(g2.status, GrantStatus::Granted);
    }

    #[test]
    fn test_issue201_lease_id_matches_v1_schema_pattern() {
        let mut m = mgr();
        let now = 1_765_713_600_000;
        for seq in 1..4 {
            let id = m.next_lease_id(now + seq);
            let body = id.strip_prefix("ls_").expect("ls_ prefix");
            assert!(
                !body.is_empty() && body.chars().all(|c| c.is_ascii_alphanumeric()),
                "lease_id {id} violates ^ls_[A-Za-z0-9]+$"
            );
        }
    }

    #[test]
    fn test_issue199_acquire_grant_and_monotonic_tokens() {
        let mut m = mgr();
        let g1 = m.acquire(
            acquire_params("mlx-1", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            1000,
        );
        assert_eq!(g1.status, GrantStatus::Granted);
        assert_eq!(g1.fencing_token, Some(1));
        let g2 = m.acquire(
            acquire_params("sbx-1", LeaseRole::Sandbox, LeaseMode::FactoryMode, 1024),
            1000,
        );
        assert_eq!(g2.status, GrantStatus::Granted);
        assert_eq!(g2.fencing_token, Some(2));
        // fencing tokens are strictly monotonically increasing (fail-closed invariant)
        assert!(g2.fencing_token.unwrap() > g1.fencing_token.unwrap());
        assert!(g1.lease_id.as_deref().unwrap().starts_with("ls_"));
        let snap = m.state_json(1000);
        assert_eq!(snap["leases"].as_array().unwrap().len(), 2);
        assert_eq!(snap["mode"], "FACTORY_MODE");
    }

    #[test]
    fn test_issue199_trainer_denied_in_factory_mode() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params(
                "trainer-1",
                LeaseRole::Trainer,
                LeaseMode::FactoryMode,
                4096,
            ),
            1000,
        );
        assert_eq!(g.status, GrantStatus::Denied);
        assert_eq!(m.lease_count(), 0);
    }

    #[test]
    fn test_issue199_training_mode_requires_drain_then_grants() {
        let mut m = mgr();
        let inf = m.acquire(
            acquire_params("mlx-1", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            1000,
        );
        // concurrent TRAINING_MODE acquire → QUEUED_DRAINING + factory leases revoked
        let g = m.acquire(
            acquire_params(
                "trainer-1",
                LeaseRole::Trainer,
                LeaseMode::TrainingMode,
                4096,
            ),
            2000,
        );
        assert_eq!(g.status, GrantStatus::QueuedDraining);
        assert_eq!(m.lease_count(), 1); // revoked record held through the drain window
        assert_eq!(m.mode(), LeaseMode::TrainingMode); // mode switches immediately on request
        // retry while the drain window is still open → still QUEUED_DRAINING
        let g2 = m.acquire(
            acquire_params(
                "trainer-1",
                LeaseRole::Trainer,
                LeaseMode::TrainingMode,
                4096,
            ),
            3000,
        );
        assert_eq!(g2.status, GrantStatus::QueuedDraining);
        // holder releases (drain done, graceful) → the revoked record leaves the map with
        // it, so the retry grants immediately + mode switches
        m.release(
            LeaseReleaseParams {
                lease_id: inf.lease_id.clone().unwrap(),
                fencing_token: inf.fencing_token.unwrap(),
            },
            4000,
        )
        .unwrap();
        let g3 = m.acquire(
            acquire_params(
                "trainer-1",
                LeaseRole::Trainer,
                LeaseMode::TrainingMode,
                4096,
            ),
            5000,
        );
        assert_eq!(g3.status, GrantStatus::Granted);
        assert_eq!(m.mode(), LeaseMode::TrainingMode);
        // releasing the trainer lease restores FACTORY_MODE
        m.release(
            LeaseReleaseParams {
                lease_id: g3.lease_id.clone().unwrap(),
                fencing_token: g3.fencing_token.unwrap(),
            },
            19000,
        )
        .unwrap();
        assert_eq!(m.mode(), LeaseMode::FactoryMode);

        // drain-window purge path: revoke without release → the record is purged by reap
        // after the drain window (15s), then a fresh TRAINING_MODE grant succeeds
        let inf2 = m.acquire(
            acquire_params("mlx-2", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            20000,
        );
        assert_eq!(inf2.status, GrantStatus::Granted);
        let g4 = m.acquire(
            acquire_params(
                "trainer-2",
                LeaseRole::Trainer,
                LeaseMode::TrainingMode,
                4096,
            ),
            21000,
        );
        assert_eq!(g4.status, GrantStatus::QueuedDraining);
        m.reap(40000); // 21000 + 15000 drain window elapsed
        assert!(m.lease_count() <= 1);
        let g5 = m.acquire(
            acquire_params(
                "trainer-2",
                LeaseRole::Trainer,
                LeaseMode::TrainingMode,
                4096,
            ),
            41000,
        );
        assert_eq!(g5.status, GrantStatus::Granted);
        assert_eq!(m.mode(), LeaseMode::TrainingMode);
    }

    #[test]
    fn test_issue199_renew_stale_token_rejected() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params("mlx-1", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            1000,
        );
        let lease_id = g.lease_id.clone().unwrap();
        let token = g.fencing_token.unwrap();
        // stale token → fail-closed rejection, lease untouched
        let r = m.renew(renew_params(&lease_id, token + 1, 100), 2000);
        assert_eq!(r.status, RenewStatus::Rejected);
        assert_eq!(r.reason.as_deref(), Some("STALE_TOKEN"));
        // unknown lease → rejected
        let r = m.renew(renew_params("ls_nope", 1, 100), 2000);
        assert_eq!(r.reason.as_deref(), Some("UNKNOWN_LEASE"));
        // correct token → renewed + expiry extended
        let r = m.renew(renew_params(&lease_id, token, 100), 2000);
        assert_eq!(r.status, RenewStatus::Renewed);
        assert_eq!(r.expires_at_ms, Some(32000));
        // release with a stale token is refused too
        assert!(
            m.release(
                LeaseReleaseParams {
                    lease_id,
                    fencing_token: token + 5
                },
                3000
            )
            .is_err()
        );
    }

    #[test]
    fn test_issue199_ttl_expiry_reaps() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params("sbx-1", LeaseRole::Sandbox, LeaseMode::FactoryMode, 1024),
            1000,
        );
        let lease_id = g.lease_id.clone().unwrap();
        // past TTL: reap marks EXPIRED and returns the TTL_EXPIRED revoke to push
        let revokes = m.reap(40000);
        assert_eq!(revokes.len(), 1);
        assert_eq!(revokes[0].lease_id, lease_id);
        assert_eq!(revokes[0].reason, RevokeReason::TtlExpired);
        // expired lease refuses renew
        let r = m.renew(
            renew_params(&lease_id, g.fencing_token.unwrap(), 100),
            41000,
        );
        assert_eq!(r.reason.as_deref(), Some("LEASE_EXPIRED"));
    }

    #[test]
    fn test_issue199_budget_exceeded_revokes() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params("sbx-1", LeaseRole::Sandbox, LeaseMode::FactoryMode, 1000),
            1000,
        );
        let lease_id = g.lease_id.clone().unwrap();
        let token = g.fencing_token.unwrap();
        // 105% of 1000 = 1050; one over-budget renew is tolerated (streak 1/2)
        let r = m.renew(renew_params(&lease_id, token, 1100), 2000);
        assert_eq!(r.status, RenewStatus::Renewed);
        // second consecutive → revoke BUDGET_EXCEEDED
        let r = m.renew(renew_params(&lease_id, token, 1100), 3000);
        assert_eq!(r.status, RenewStatus::Rejected);
        assert_eq!(r.reason.as_deref(), Some("BUDGET_EXCEEDED"));
        // lease marked revoked
        let snap = m.state_json(3000);
        let arr = snap["leases"].as_array().unwrap();
        assert_eq!(arr[0]["state"], "REVOKED");
    }

    #[test]
    fn test_issue199_watermark_tiers_and_breaker() {
        let mut m = mgr();
        let total = 100_000u64;
        let s = Arc::new(std::sync::Mutex::new(90_000u64));
        let s2 = s.clone();
        m = m.with_sampler(Arc::new(move || Some((*s2.lock().unwrap(), total))));
        let _ = m
            .acquire(
                acquire_params("sbx-1", LeaseRole::Sandbox, LeaseMode::FactoryMode, 1024),
                1000,
            )
            .lease_id;
        let _ = m
            .acquire(
                acquire_params("sbx-2", LeaseRole::Sandbox, LeaseMode::FactoryMode, 1024),
                1000,
            )
            .lease_id;
        // yellow: 15% free → tier YELLOW, sandbox acquire denied, breaker stays closed
        *s.lock().unwrap() = 15_000;
        let t = m.tick_watermark(2000);
        assert_eq!(t.tier, Some(MemoryTier::Yellow));
        assert!(t.revokes.is_empty());
        assert_eq!(m.breaker_state(), BreakerState::Closed);
        let g = m.acquire(
            acquire_params("sbx-3", LeaseRole::Sandbox, LeaseMode::FactoryMode, 1024),
            2000,
        );
        assert_eq!(g.status, GrantStatus::Denied);
        // red: 5% free → breaker OPEN + all sandbox leases revoked (priority order)
        *s.lock().unwrap() = 5_000;
        let t = m.tick_watermark(3000);
        assert_eq!(t.tier, Some(MemoryTier::Red));
        assert_eq!(t.revokes.len(), 2);
        assert_eq!(t.revokes[0].reason, RevokeReason::MemoryPressureCritical);
        assert_eq!(m.breaker_state(), BreakerState::Open);
        // breaker open denies everything (even inference)
        let g = m.acquire(
            acquire_params("mlx-1", LeaseRole::Inference, LeaseMode::FactoryMode, 1024),
            3000,
        );
        assert_eq!(g.status, GrantStatus::Denied);
        // recovery to normal closes the breaker
        *s.lock().unwrap() = 50_000;
        let t = m.tick_watermark(4000);
        assert_eq!(t.tier, Some(MemoryTier::Normal));
        assert_eq!(t.breaker_state, Some(BreakerState::Closed));
    }

    #[test]
    fn test_issue199_quota_denied_and_release_frees() {
        let mut m = mgr();
        // sandbox cap 32768: two 20GB requests → second denied
        let g1 = m.acquire(
            acquire_params("sbx-1", LeaseRole::Sandbox, LeaseMode::FactoryMode, 20480),
            1000,
        );
        assert_eq!(g1.status, GrantStatus::Granted);
        let g2 = m.acquire(
            acquire_params("sbx-2", LeaseRole::Sandbox, LeaseMode::FactoryMode, 20480),
            1000,
        );
        assert_eq!(g2.status, GrantStatus::Denied);
        // release frees the quota
        m.release(
            LeaseReleaseParams {
                lease_id: g1.lease_id.unwrap(),
                fencing_token: g1.fencing_token.unwrap(),
            },
            1000,
        )
        .unwrap();
        let g3 = m.acquire(
            acquire_params("sbx-2", LeaseRole::Sandbox, LeaseMode::FactoryMode, 20480),
            2000,
        );
        assert_eq!(g3.status, GrantStatus::Granted);
    }

    #[test]
    fn test_issue199_wire_types_serde_strict() {
        // deny_unknown_fields: an extra field must fail parsing (cross-repo drift guard)
        let bad = json!({
            "holder_id": "h", "role": "sandbox", "requested_mode": "FACTORY_MODE",
            "memory_budget_mb": 1024, "ttl_ms": 30000, "priority": 1, "extra": 1
        });
        assert!(serde_json::from_value::<LeaseAcquireParams>(bad).is_err());
        let ok = json!({
            "holder_id": "h", "role": "trainer", "requested_mode": "TRAINING_MODE",
            "memory_budget_mb": 98304, "ttl_ms": 30000, "priority": 10
        });
        let p: LeaseAcquireParams = serde_json::from_value(ok).unwrap();
        assert_eq!(p.role, LeaseRole::Trainer);
        // grant serializes to the schema shape (status uppercase enum)
        let grant = LeaseGrant {
            status: GrantStatus::Granted,
            lease_id: Some("ls_abc".into()),
            fencing_token: Some(7),
            granted_budget_mb: Some(1024),
            expires_at_ms: Some(999),
            heartbeat_interval_ms: Some(10000),
        };
        let v = serde_json::to_value(&grant).unwrap();
        assert_eq!(v["status"], "GRANTED");
        assert_eq!(v["fencing_token"], 7);
    }

    // ---- three-mode UMA lease FSM (digest res_2026-12-14 item 6) ----

    #[test]
    fn test_three_mode_inference_default() {
        let m = mgr();
        assert_eq!(m.mode(), LeaseMode::FactoryMode);
    }

    #[test]
    fn test_bench_exclusive_revokes_inference() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params("inf-1", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            1000,
        );
        assert!(matches!(g.status, GrantStatus::Granted));
        let g2 = m.acquire(
            acquire_params(
                "bench-1",
                LeaseRole::Sandbox,
                LeaseMode::BenchExclusive,
                4096,
            ),
            2000,
        );
        assert!(matches!(g2.status, GrantStatus::QueuedDraining));
        let s = m.state_json(2000);
        assert_eq!(s["mode"], "BENCH_EXCLUSIVE");
    }

    #[test]
    fn test_bench_exclusive_then_training() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params(
                "bench-1",
                LeaseRole::Sandbox,
                LeaseMode::BenchExclusive,
                4096,
            ),
            1000,
        );
        assert!(matches!(g.status, GrantStatus::Granted));
        let g2 = m.acquire(
            acquire_params("train-1", LeaseRole::Trainer, LeaseMode::TrainingMode, 4096),
            2000,
        );
        assert!(matches!(g2.status, GrantStatus::QueuedDraining));
        let s = m.state_json(2000);
        assert_eq!(s["mode"], "TRAINING_MODE");
    }

    #[test]
    fn test_bench_exclusive_restores_inference() {
        let mut m = mgr();
        let g = m.acquire(
            acquire_params(
                "bench-1",
                LeaseRole::Sandbox,
                LeaseMode::BenchExclusive,
                4096,
            ),
            1000,
        );
        assert!(matches!(g.status, GrantStatus::Granted));
        m.release(
            LeaseReleaseParams {
                lease_id: g.lease_id.clone().unwrap(),
                fencing_token: g.fencing_token.unwrap(),
            },
            2000,
        )
        .unwrap();
        let s = m.state_json(2000);
        assert_eq!(s["mode"], "FACTORY_MODE");
    }

    #[test]
    fn test_inference_denied_during_bench_exclusive() {
        let mut m = mgr();
        let _ = m.acquire(
            acquire_params(
                "bench-1",
                LeaseRole::Sandbox,
                LeaseMode::BenchExclusive,
                4096,
            ),
            1000,
        );
        let g = m.acquire(
            acquire_params("inf-1", LeaseRole::Inference, LeaseMode::FactoryMode, 4096),
            2000,
        );
        assert!(matches!(g.status, GrantStatus::Denied));
    }

    #[test]
    fn test_training_preempts_bench_exclusive() {
        let mut m = mgr();
        let _ = m.acquire(
            acquire_params(
                "bench-1",
                LeaseRole::Sandbox,
                LeaseMode::BenchExclusive,
                4096,
            ),
            1000,
        );
        let g = m.acquire(
            acquire_params("train-1", LeaseRole::Trainer, LeaseMode::TrainingMode, 4096),
            2000,
        );
        assert!(matches!(g.status, GrantStatus::QueuedDraining));
        let s = m.state_json(2000);
        assert_eq!(s["mode"], "TRAINING_MODE");
    }
}
