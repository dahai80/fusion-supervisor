# Agent Studio Core Readiness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Promote agent-studio, cowork, and cowork-web to Core/T0, make agent-studio readiness and recovery consumer-facing, protect active work during manual disruptive operations, then ship and verify a patch release.

**Architecture:** The registry remains the boot-tier source of truth; supervisor layer ordering puts gateway before the three Core consumers. Agent-studio uses a strict UDS JSON-RPC `ping` probe and bounded stop/start replacement instead of process-only start success. Operator-requested restart/drain/rollout performs a bounded, non-secret active-session check before lifecycle mutation; automatic tick recovery never acquires a session gate.

**Tech Stack:** Rust 2024, Tokio, serde_json, JSON-RPC 2.0 over Unix Domain Sockets, YAML registry, Cargo tests, GitHub Actions.

**Spec:** https://github.com/dahai80/fusion-supervisor/issues/232 and https://github.com/dahai80/fusion-agent-studio/issues/957.

## Global Constraints

- Supervisor changes stay in `fusion-supervisor`; registry changes stay in the separate `architecture` repository; agent-studio changes require its owning repository's coordination. Do not edit unauthorized upstream code.
- Core lifecycle management covers daemon lifecycle/readiness only. No session dispatch, team-lead startup, member invocation, or workflow execution.
- Keep startup grace, retry scheduling, backoff, crash windows, circuit breakers, dependency gates, and manual-stop semantics intact.
- Active-work checks apply only to operator-requested restart/drain/rollout, never per health tick.
- Do not query or log full `daemon.status` responses, credentials, or `ws_token`. Use a count-only active-session contract when upstream provides it.
- All comments, logs, errors, GitHub artifacts, and `README.md` are English; update `README_CN.md` in Chinese and `CHANGELOG.md`.
- Four-space indentation, no docstrings, and tracing logs for diagnosability.
- No production destructive testing. Verification uses isolated temporary sockets/ports; production checks are read-only except the explicitly requested deployment and already-active work-safe operations.
- Test artifacts are removed after verification, retaining final release artifacts and logs only.

## Review Focus

- Valid HTTP health plus missing UDS must remain unhealthy and restart-eligible.
- A no-op `start.sh start` reporting "already running" must not become successful recovery.
- JSON-RPC errors, wrong response ids, and `result.pong != true` must not count as readiness.
- Socket environment precedence must match agent-studio without creating directories during probes.
- A concurrent same-layer start test must not require completion order; gateway-before-consumer ordering remains enforced separately.

---

### Task 1: Correct the concurrent boot-set CI test

**Files:**
- Modify: `src/supervisor/mod.rs:5850-5878`

**Interfaces:**
- Consumes: existing `up_boot_set`, `def_tier`, `new_with_fns`.
- Produces: deterministic assertion of layer boundaries and boot-set membership.

- [ ] **Step 1: Replace the exact whole-vector assertion with assertions that both Core starts precede the Platform start and both Core services start.** Assert `fusion-health` remains excluded and `fusion-rag` starts exactly once. Do not impose mlx/gateway completion order inside the concurrent Core layer.
- [ ] **Step 2: Run the focused test repeatedly.** Run `cargo test test_up_boot_set_only_t0_and_pin_auto -- --nocapture`; expect PASS. This is the existing red CI case, reproduced by run 50939938218 as gateway before mlx.
- [ ] **Step 3: Run the surrounding boot tests.** Run `cargo test boot_ -- --nocapture`; expect zero failures.

### Task 2: Core classification and startup ordering

**Files:**
- Modify: `src/manifest.rs`
- Modify: `src/probe_map.rs`
- Modify: `src/supervisor/mod.rs` tests
- Modify: `../architecture/port-registry.yaml:217-237,560-564` in its own repository

**Interfaces:**
- Consumes: `layer_of(name) -> Layer`, `ServiceManifest::sort_by_layer`, `restart_cmd_for`, existing `ProbeSpec::http`.
- Produces: Core classification for `fusion-agent-studio`, `fusion-cowork`, `fusion-cowork-web`; agent-studio stop+start recovery; unchanged HTTP `/health` contracts for cowork on 11438 and cowork-web on 11461.

- [ ] **Step 1: Add failing manifest and startup tests.** Assert the three names classify as `Layer::Core`; the sorted order is gateway before agent-studio, cowork, cowork-web, and those before Platform/App consumers; both cowork HTTP probe specs retain their exact ports and `/health` paths. Assert `restart_cmd_for("fusion-agent-studio") == "stop+start"` so automatic recovery replaces a live-but-unready process.
- [ ] **Step 2: Run the new tests and verify RED.** Run `cargo test issue232 -- --nocapture`; expected failures are App classification and script-owned agent-studio restart.
- [ ] **Step 3: Implement the minimal manifest and restart selection changes.** Add the three services to the Core classification, preserve fixed-first and registry-source ordering rules, and route agent-studio through the existing bounded stop+start route.
- [ ] **Step 4: Run the tests and verify GREEN.** Run `cargo test issue232 -- --nocapture` and `cargo test manifest:: -- --nocapture`; expect zero failures.
- [ ] **Step 5: Change only the three registry entries to `boot: T0`.** Leave cowork-ws and agent-studio-ws tiers and all unrelated architecture files untouched. Run the registry port checker if available and commit only `port-registry.yaml` in the architecture repository with its own English commit.

### Task 3: Strict agent-studio UDS readiness

**Files:**
- Modify: `src/probe.rs`
- Modify: `src/probe_map.rs`
- Modify: `tests/test_probe_uds.rs` or the existing UDS integration-test file

**Interfaces:**
- Consumes: existing `ProbeSpec`, `probe`, newline-delimited UDS transport, `UnhealthyReason::{UdsConnectFailed,UdsBadReply}`.
- Produces: `resolve_agent_studio_socket` using `FUSION_STUDIO_SOCKET`, then `FUSION_SOCKET_DIR` plus `/fusion-studio.sock`, then `/tmp/fusion-studio.sock`; strict validation for a JSON-RPC response with matching id and `result.pong == true` only for agent-studio.

- [ ] **Step 1: Add failing pure socket-resolution tests.** Cover trimmed explicit path, `~/` expansion, trimmed socket directory, empty values, and default fallback. Assert the resolver performs no filesystem mutation.
- [ ] **Step 2: Add failing strict-response tests with isolated temporary UDS servers.** Cover success, missing socket, timeout, malformed bytes, JSON-RPC error, wrong id, missing/false pong, and healthy-HTTP-only double. Assert missing/unresponsive UDS is restart-eligible. Retain existing generic UDS behavior for harness and other UDS services.
- [ ] **Step 3: Run the new tests and verify RED.** Run `cargo test issue232_uds -- --nocapture`; expected failure is the current nonempty-reply acceptance and static HTTP agent-studio probe.
- [ ] **Step 4: Implement strict validation and socket resolution.** Keep UDS reads bounded by the existing probe timeout and response-size cap; log only failure category and resolved socket path, never responses containing credentials. Register agent-studio as UDS `ping` instead of HTTP-only.
- [ ] **Step 5: Run the new tests and verify GREEN.** Run `cargo test issue232_uds -- --nocapture` and `cargo test --test test_probe_uds -- --nocapture`; expect zero failures.

### Task 4: Bounded replacement and false-recovery prevention

**Files:**
- Modify: `src/supervisor/mod.rs`
- Modify: `src/supervisor/runner.rs` only if existing finish semantics require it

**Interfaces:**
- Consumes: existing pending-exec state machine, stop+start route, `stop_and_verify`, startup grace, `start_retry_delay`, crash policy and circuit breakers.
- Produces: recovery remains Unhealthy/Starting until the strict UDS probe actually succeeds; process-only start exit 0 is not itself Healthy.

- [ ] **Step 1: Add a failing recovery test with healthy HTTP, missing UDS, and a no-op start closure.** Assert no Healthy transition or successful AutoRestart occurs, and bounded retry remains scheduled. Also assert `StartJob::run()` cannot adopt agent-studio from a TCP-only timeout probe.
- [ ] **Step 2: Add recovery-success and bounds tests.** A real strict `ping` success after process replacement becomes Healthy; repeated no-op starts consume only the existing start-retry schedule and eventually honor the existing cap. Assert manual Stopped services remain Stopped and startup grace still defers restart.
- [ ] **Step 3: Run these tests and verify RED where behavior is absent.** Run `cargo test issue232_recovery -- --nocapture`; capture the exact failing assertion before production changes.
- [ ] **Step 4: Implement the smallest state-machine fix needed.** Do not add a parallel recovery mechanism, unbounded sleep, process-pattern kill, or a per-tick active-session query. Keep all exec work outside the core lock.
- [ ] **Step 5: Run recovery and full supervisor tests.** Run `cargo test issue232_recovery -- --nocapture` and `cargo test supervisor:: -- --nocapture`; expect zero failures.

### Task 5: Active-work safety for manual disruptive operations

**Files:**
- Create: `src/active_work.rs`
- Modify: `src/lib.rs`
- Modify: `src/rpc/server.rs:286-354,412-456`
- Modify: `src/supervisor/mod.rs` if prepare-phase wiring is needed
- Create: `docs/agent-studio-recovery.md`

**Interfaces:**
- Consumes: upstream `daemon.active_sessions` on peer-uid-verified UDS returning only `{"active_sessions": <count>}`; no `daemon.status` response and no credential issuance.
- Produces: a bounded off-lock checker used before manual restart/drain/rollout; positive active count refuses the operation; unavailable/unsupported check returns an explicit refusal with runbook guidance rather than silently disrupting work.

- [ ] **Step 1: Confirm the upstream count-only method exists in the deployed source/version before wiring.** If it is absent, return `Unsupported` and refuse every manual disruptive operation with the runbook guidance; never block the rest of this fix. Do not substitute `daemon.status` or loopback credential creation.
- [ ] **Step 2: Add failing checker and RPC tests.** Cover zero sessions proceeds, positive sessions refuses before stop/drain mutation, malformed/error/timeout responses refuse, and automatic recovery performs no active-session call. Use injected fake checkers and assert no UDS I/O while holding the core lock.
- [ ] **Step 3: Run the tests and verify RED.** Run `cargo test issue232_active_work -- --nocapture`; expected failure is missing pre-operation inspection.
- [ ] **Step 4: Implement the off-lock guard for manual restart, single-service drain, drain-all, and rollout.** Preserve explicit whole-fleet semantics for unaffected services and existing lock discipline. Error messages state active count or unavailable status without sensitive data.
- [ ] **Step 5: Run active-work and RPC tests.** Run `cargo test issue232_active_work -- --nocapture`, `cargo test --test test_rpc_restart`, `cargo test --test test_rpc_roundtrip`, and the other actual RPC integration targets reported by Cargo.
- [ ] **Step 6: Write the manual recovery runbook.** Document inspection, refusal behavior, upstream coordination, and the rule that unlinking a live socket pathname is not recovery.

### Task 6: Documentation and full verification

**Files:**
- Modify: `README.md`
- Modify: `README_CN.md`
- Modify: `CHANGELOG.md`
- Modify: `CLAUDE.md` architecture notes for the new Core/readiness contract

- [ ] **Step 1: Document Core/T0 membership, gateway-first ordering, strict UDS readiness, bounded replacement, and active-work safeguards.** Include the exact socket precedence and note that registry tier changes require daemon restart.
- [ ] **Step 2: Run full quality gates with complete output redirected to logs.** Run `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, and `cargo build --release`. Parse full summaries; expect zero failures and no warnings.
- [ ] **Step 3: Run the web checks if web files changed.** Otherwise record not applicable. Run architecture `python scripts/check-ports.py` from its own repository environment if available.
- [ ] **Step 4: Review diffs and test for forbidden content.** No CJK source logs/comments, secrets, unrelated architecture files, or upstream edits. Remove isolated test sockets, databases, and temporary artifacts.

### Task 7: PR, patch release, deployment, and production evidence

**Files:**
- Modify: `Cargo.toml` and `Cargo.lock` for the next patch version only after checking existing tags.

- [ ] **Step 1: Commit the reviewed supervisor changes.** Use an English commit ending with the required attribution. Push a feature branch, open PR #232 with the required footer, and wait for all seven required checks.
- [ ] **Step 2: Squash-merge after green checks and delete the merged branch.** Verify master contains the changes and the previous CI ordering case is green.
- [ ] **Step 3: Publish the next patch release.** Verify existing tags first; build official Linux/macOS/Windows assets and validate SHA256 digests.
- [ ] **Step 4: Deploy to Mac and VPS.** Use the existing launchd/systemd paths, atomic binary replacement, release SHA256 verification, and service restart. Do not test by killing production services.
- [ ] **Step 5: Verify production non-destructively.** Confirm `fusion-sv` version, daemon health, T0 boot classification, gateway-before-consumer order from startup evidence, agent-studio strict UDS `ping`, cowork `/health` on 11438, cowork-web `/health` on 11461, and no unintended service restart or ManualStop regression.
- [ ] **Step 6: Close #232 with production evidence and update memory.** State any upstream #957 limitation explicitly; no completion claim if active-work protection or any production check remains unavailable.
