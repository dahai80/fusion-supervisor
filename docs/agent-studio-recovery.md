---
doc_id: fusion-supervisor/agent-studio-recovery
product: fusion-supervisor
class: core
entry: service
doc_type: guide
title: { zh: "Agent Studio 就绪与恢复", en: "Agent Studio Readiness and Recovery" }
audience: engineer
status: draft
version: 0.1.107
updated: 2026-12-22
owner: "@dahai"
source_of_truth:
  - src/probe.rs
  - src/active_work.rs
  - src/supervisor/mod.rs
  - src/rpc/server.rs
---

# Agent Studio Readiness and Recovery

## Consumer-facing readiness

`fusion-agent-studio` is a managed Core service with registry boot tier T0. The supervisor starts Core services before Platform and App consumers. Within the fixed Core group, gateway ordering is preserved so shell registration still has its gateway available.

A listening HTTP `/health` endpoint is not sufficient readiness evidence. The agent-studio probe resolves its Unix socket in this order:

1. Non-empty `FUSION_STUDIO_SOCKET`
2. Non-empty `FUSION_SOCKET_DIR`, with `fusion-studio.sock` appended
3. `/tmp/fusion-studio.sock`

The probe sends a JSON-RPC 2.0 `ping` and accepts readiness only when the reply has matching `id: 1` and `result.pong: true`. Missing sockets, refused or timed-out connections, silence, malformed replies, JSON-RPC errors, and wrong replies are unhealthy. Restart-eligible failures follow the existing startup grace, bounded retry, backoff, crash-window, and circuit-breaker policies.

`fusion-cowork` and `fusion-cowork-web` are also Core/T0. Their readiness probes remain HTTP `/health` on ports 11438 and 11461 respectively.

## Process-only start is not recovery

Upstream `start.sh start` may report that a process is already running without proving that its Unix control socket works. Automatic agent-studio recovery therefore performs a strict UDS readiness check after a successful start command. A process-only success, including `already running`, does not finish recovery when the ping still fails.

The supervisor does not treat unlinking or recreating a socket pathname as repair. A live process retains its original socket descriptor; changing the pathname alone neither gives consumers a working endpoint nor restarts the listener. Recovery requires a successful consumer-facing ping, and replacement follows the existing bounded stop/start path.

After changing boot tiers in `architecture/port-registry.yaml`, restart the supervisor daemon so it reloads the registry.

## Manual disruptive operations

Before `fusion-sv restart fusion-agent-studio`, single-service drain, fleet-wide drain, or rollout mutates state, the supervisor inspects active work through the same resolved UDS. This inspection happens outside the supervisor core lock and uses bounded reads and writes. The connected peer must belong to the supervisor's effective UID.

The inspection sends only `daemon.active_sessions`. It accepts a result containing exactly one field, `active_sessions`, with a nonnegative integer count. It does not call `daemon.status`, because that response can contain `ws_token`. Replies containing unexpected fields, malformed JSON, JSON-RPC errors, wrong IDs, missing counts, timeouts, or unavailable sockets are rejected. No credentials or session content are requested or logged.

- `active_sessions: 0` permits the operation to continue.
- A positive count refuses the operation before mutation and asks the operator to wait for work to finish.
- Unsupported or unavailable inspection fails closed and refuses the operation.

Other services keep their existing manual lifecycle behavior. Automatic tick recovery never queries active sessions; it follows readiness and bounded recovery only. Operator Stopped/drain intent remains sticky during in-flight recovery.

## Upstream contract and deployment requirement

Agent-studio v0.19.27 (PR #958, issue #957) implements UDS-aware `start.sh start` and the non-secret `daemon.active_sessions` method. The count-only method is pre-auth allowlisted alongside `ping` on the peer-UID-verified UDS control plane. The deployed agent-studio version must support this method before zero-session manual operations can proceed; older versions and any unsupported or unavailable inspection still refuse fail-closed. Do not bypass the safety check with `daemon.status`, fabricated credentials, socket unlinking, or an unverified process restart.

Supervisor Core remains limited to daemon lifecycle and readiness; it does not dispatch agent sessions, start team leads, invoke members, or execute workflows. Upstream coordination: https://github.com/dahai80/fusion-agent-studio/issues/957.

## Verification

Use isolated temporary sockets and ports for failure testing. Do not kill production services or point malformed/silent test fixtures at production sockets. Non-destructive production verification consists of daemon status, strict UDS `ping`, and the cowork/cowork-web health endpoints.
