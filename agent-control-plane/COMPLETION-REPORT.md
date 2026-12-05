# Completion report — Agent Control Plane

Audit of `agent-control-plane/` against [`docs/design-agent-control-plane.md`](../docs/design-agent-control-plane.md)
on `main` at `27545d7`, then again after the fixes on this branch.

Status values: **done** (implemented and evidenced), **partial** (implemented with a named hole), **missing** (not implemented).
Live re-runs that need the k3s host, the shared-services stack, or the 3,000-agent load rig are **gated**. They are not marked missing when committed evidence already exists. This environment has no Docker daemon and no cluster, so those runs were not repeated here.

## Counts

| | done | partial | missing |
|---|---:|---:|---:|
| Before (main `27545d7`) | 32 | 2 | 0 |
| After (this branch) | 34 | 0 | 0 |

34 design rows (gap table 7, architecture 8, build order 10, acceptance 9). The two partial rows before the fixes are the same hole counted where the design asks for it: the rug-pull finding is implemented and untested (architecture §7, build step 6). Both are **done** after `TestToolDefinitionChangeFinding`.

A separate verification row, not in the 34: pull-request CI. Before: **missing**. After: **done** in `.github/workflows/agent-control-plane.yml` (test job on `pull_request`; image push and the `main` tag bump stay off pull requests). Whether that job is green is recorded under "Tests run for this audit" once Actions finishes.

## Gap coverage

| # | Requirement | Before | Evidence | Notes |
|---|---|---|---|---|
| G1 | Go at production scale: concurrency, context, profiling | done | `internal/ingest/ingest.go` (bounded worker queues), `internal/api/handlers.go` (`errgroup`), `internal/api/api.go` (request deadlines), `cmd/control-plane/main.go` (admin `/debug/pprof/`, graceful drain), `internal/metrics/metrics.go`, `reports/bench/bench.txt`, `reports/load/cpu-under-load.pb.gz` | HTTP API, not gRPC. The design allows "chi or stdlib mux + grpc-go"; this is stdlib `net/http`. |
| G2 | PostgreSQL schema, tuning, transactions | done | `internal/db/migrations/0001_schema.sql`, `0004_tuning.sql`, `reports/tuning/` (Q1–Q5 before/after `EXPLAIN ANALYZE`) | BRIN on `ts` was not chosen by the planner at this partition size. Recorded as a negative result in `reports/tuning/README.md`. |
| G3 | Endpoint management and telemetry | done | Enrollment and inventory in `internal/store/store.go`, policy push in `internal/service/service.go`, ingest throughput in `reports/load/README.md` (2,858 rows/s) | |
| G4 | Persistent connections, 1,000+ clients | done | `internal/gateway/gateway.go`, `cmd/agent-sim`, `reports/load/README.md` (3,000 connections, 0 abnormal disconnects, drain on SIGTERM) | WebSocket, not gRPC streaming. Reason is in `README.md` (one JSON connection per agent; simulator and debugging stay simple). |
| G5 | Partitioning, replication, pooling, cache | done | Daily partitions in `0001_schema.sql` (`acp_ensure_partitions`, `acp_drop_partitions_before`), PgBouncer transaction mode in `deploy/k8s/pgbouncer/pgbouncer.ini`, replica in `scripts/replica.sh` and `reports/replication/`, Redis in `internal/cache/cache.go` | Pool never queued at 3,000 agents (`cl_waiting` 0). Replica lag p50 0.13 ms under that load. |
| G6 | Multi-tenant SaaS compliance | done | RLS `internal/db/migrations/0002_rls.sql`, RBAC `internal/auth/rbac.go`, audit chain `0003_audit.sql`, retention and erasure `internal/store/platform.go`, `docs/controls-mapping.md` | |
| G7 | AI governance: shadow AI, redaction, allowlists, risk register | done | `internal/governance/`, `docs/governance-risk-register.md`, `internal/governance/governance_test.go`, `internal/itest/gateway_test.go` `TestGovernanceEndToEnd` | The register's R-04 rug-pull mitigation is implemented (`internal/gateway/gateway.go` `toolCall`, Redis `acp:tooldesc:`). The test hole is counted under A7 and B6, not here, because the component and the register exist. |

## Architecture

| # | Requirement | Before | Evidence | Notes |
|---|---|---|---|---|
| A1 | Control plane service | done | `cmd/control-plane`, `internal/api`, `internal/service`, `internal/store`, `internal/ingest` | Worker pools, errgroup fan-out, context deadlines, shutdown drain, pprof, Prometheus `/metrics`, `go test -bench` results committed. |
| A2 | Agent gateway | done | `internal/gateway/gateway.go`, `internal/gateway/registry.go`, `internal/itest/gateway_test.go` (`TestDrainReconnectsElsewhere`, `TestHalfOpenDetected`) | Tenant-sharded registry, heartbeats, half-open close code 4001, jittered drain, presence (last-seen, version, applied policy). |
| A3 | Simulated agents | done | `cmd/agent-sim`, `internal/sim/agent.go`, `cmd/acp-loadtest` | Enroll, heartbeat, telemetry, policy push, tool-call events, jittered backoff. Load run used 3,000 agents. |
| A4 | PostgreSQL depth | done | Schema tables `tenants`, `agents`, `policies`, `policy_assignments`, `telemetry_events`, `tool_call_events`, `audit_log` in `0001_schema.sql`. Five hot queries in `cmd/acp-tune` and `reports/tuning/`. PgBouncer notes in `README.md`. Failover runbook `docs/runbook-failover.md`. Promote rehearsal `reports/replication/promote-demo.txt`. | Reads are not routed to the replica. The design treats the replica as setup plus lag measurement; a managed failover demo is a stretch goal and was rehearsed on throwaway containers. |
| A5 | Distributed caching | done | Cache-aside for agent auth, effective policy, tenant config in `internal/service/service.go`. Generation bump on policy change. Hit rates in `reports/load/README.md`: reconnect storm `agent/hit` 1000 and `effective_policy/hit` 1000 with the cache on; both `bypass` with it off. | |
| A6 | Multi-tenant security and compliance | done | `internal/itest/isolation_test.go`, `internal/itest/rbac_http_test.go`, `internal/itest/audit_datacontrol_test.go`, `deploy/k8s/retention-cronjob.yaml`, `GET /v1/audit/export` | Four roles: tenant_admin, operator, viewer, auditor. Cross-tenant denial at the repository, RLS, and HTTP. Retention and erasure write `data_control_evidence`. |
| A7 | AI governance layer, including a policy test suite that covers the behaviours | partial → **done** | Redaction detectors (secrets, tokens, emails, user paths) and injection rules are table-tested. Shadow-AI and seeded-secret storage are covered end to end. Rug-pull (`tool_definition_changed`) is implemented in `gateway.toolCall`. | Before: R-04 said there was no end-to-end test, only `TestDescriptionHash`. After: `TestToolDefinitionChangeFinding` passed. First description stores no finding; the changed description stores one high finding whose detail has both hashes; `tool_inventory.description_hash` keeps the new hash. R-04's evidence cell now cites that test. |
| A8 | Load and performance evidence | done | `reports/load/README.md`, `reports/load/summary.json`, CPU and heap profiles | Measured 2026-12-04 on one 8 vCPU box. Not re-run in this audit (gated: no Docker, no second gateway, no shared PostgreSQL replica). |

## Build order

| # | Step | Before | Evidence | Notes |
|---|---|---|---|---|
| B1 | Scaffold, compose, CI (vet, test, bench) | done | `go.mod`, `docker-compose.yml`, `.github/workflows/agent-control-plane.yml` | CI on `main` runs vet, race unit tests, integration against Postgres and Redis, bench smoke, kubeconform, then image push. It does not run on pull requests. That gap is the verification row below, not a missing design step: the design asked for CI, and CI exists. |
| B2 | Schema, enrollment, inventory, RBAC, isolation tests | done | migrations, `internal/itest/isolation_test.go`, `internal/itest/rbac_http_test.go` | |
| B3 | Gateway, simulator, drain, half-open | done | `internal/itest/gateway_test.go` | The modest 100-connection shakeout is superseded by the 3,000-agent run. |
| B4 | Ingest, partitioning, PgBouncer, tuning reports | done | `internal/ingest`, `reports/tuning/` | |
| B5 | Redis cache and invalidation | done | `internal/itest/gateway_test.go` `TestPolicyPushAndCacheCoherence` | |
| B6 | Governance test suite, inventory, redaction, allowlists, risk register | partial → **done** | Same hole as A7, closed by the same test. `docs/governance-risk-register.md` ties each risk to code and a test. | |
| B7 | Audit export, retention, erasure, controls mapping | done | `internal/api/handlers.go` `auditExport`, `TestAuditAppendOnlyAndTamperEvident`, `TestRetentionPurgeEvidence`, `TestTenantErasureEvidence`, `docs/controls-mapping.md` | |
| B8 | Full load test and pprof | done | `reports/load/`, `reports/bench/bench.txt` | Re-run gated. |
| B9 | GitOps: Actions, GHCR, Argo CD | done | `.github/workflows/agent-control-plane.yml`, `infra/argocd/agent-control-plane-root.yaml`, `deploy/targets/` | The image job commits a tag bump to `main`. A pull request must not run that job. |
| B10 | Replication, lag, failover runbook | done | `scripts/replica.sh`, `docs/runbook-failover.md`, `reports/replication/`, lag section of `reports/load/README.md` | Re-run gated. |

## Acceptance criteria

| # | Criterion | Before | Evidence | Notes |
|---|---|---|---|---|
| AC1 | 1,000+ connections, heartbeat, drain not drops, policy-push time | done | Load report: 3,000 held, 54,204/54,204 heartbeats, 1,500 drain notices and 0 abnormal disconnects, policy push 3,000/3,000 in 0.228 s | Gated re-run. |
| AC2 | Telemetry events/sec from that run | done | 2,858 rows/s committed, 0 ingest errors | |
| AC3 | Before/after `EXPLAIN ANALYZE` per hot query | done | `reports/tuning/q1.md` … `q5.md` | Speedups in the report: 4.0×, 104×, ~11,000×, ~1,540×, ~1,760×. Insert throughput fell 275k → 183k rows/s after the indexes (negative result, kept). |
| AC4 | Tenant isolation and RBAC tests green | done | `reports/tests/unit.txt`, `reports/tests/integration.txt` | Will be re-run on this branch. Historical files are not rewritten. |
| AC5 | Shadow-AI finding, redacted secret, redaction event, policy tests | done | `TestGovernanceEndToEnd`, `TestEvaluateVerdicts`, `TestRedactionDetectors` | |
| AC6 | Retention and erasure evidence records | done | `TestRetentionPurgeEvidence`, `TestTenantErasureEvidence`, table `data_control_evidence` | |
| AC7 | Controls mapping and risk register tied to code and evidence | done | `docs/controls-mapping.md`, `docs/governance-risk-register.md` | R-04's evidence cell is thin (hash unit test only) until the new test lands. |
| AC8 | Replication lag recorded, failover runbook present | done | Load report lag samples, `docs/runbook-failover.md` | |
| AC9 | Benchmarks and a pprof profile under load | done | `reports/bench/bench.txt`, `reports/load/cpu-under-load.pb.gz`, `heap-under-load.pb.gz` | |

## Verification row (not part of the 34)

| # | Requirement | Before | Notes |
|---|---|---|---|
| V1 | CI green on a pull request, without pushing to `main` or publishing an image | missing → **done** (workflow) | Before: the workflow triggered only on `push` to `main` and `workflow_dispatch`, and `build` pushes to GHCR and commits the image tag onto `main`. After: `pull_request` runs the test job; `build` is `if: github.event_name != 'pull_request'`. |

## Gated — not faked

| Item | Why it did not run here | What already exists |
|---|---|---|
| 3,000-agent load test, pprof under load, cache hit-rate sample, PgBouncer `SHOW POOLS` | Needs Docker, two gateways, shared PostgreSQL, PgBouncer, Redis, and the simulator | `reports/load/` from 2026-12-04 |
| Streaming replica lag and promote rehearsal | Needs a replica container; this VM has no Docker | `reports/replication/`, `docs/runbook-failover.md` |
| Argo CD sync onto k3s | No cluster in this environment | `infra/argocd/agent-control-plane/`, `deploy/targets/` |
| GHCR image push | Must not run from a pull request; needs `GITHUB_TOKEN` on `main` | Workflow `build` job, gated to non-PR events after the fix |

## Tests run for this audit

Local, 2026-12-05, Go 1.27.3. PostgreSQL 16 and Redis 7 on this VM (no Docker). The race run and the counted run are the same tests; the count is from `go test -json`.

| Command | Result |
|---|---|
| `gofmt -l .` empty, `go vet ./...` | pass |
| `go test -race -count=1` on every package except `internal/itest` | pass |
| `go test -count=1 -json` (same packages) | **103 pass, 0 fail** |
| `go test -count=1 -v ./internal/itest/` with `ACP_TEST_ADMIN_DATABASE_URL` and `ACP_TEST_REDIS_URL` | **65 pass, 0 fail** (13 top-level tests, including `TestToolDefinitionChangeFinding`, plus the RBAC subtests). Historical `reports/tests/integration.txt` counted 64; the new test is the extra one. |
| `go test -run '^$' -bench . -benchtime 200x ./internal/governance/ ./internal/protocol/ ./internal/ingest/` | pass (6 benchmarks) |
| `kubectl kustomize deploy/targets/{k3s-host,k3s-in-docker} \| kubeconform -strict` | 13 valid, 0 invalid, each target |

Not run here, and not claimed: the 3,000-agent load test, replica lag, promote rehearsal, image build, GHCR push. Those stay gated. The image job will not run on this pull request by design.

## What changed

- `internal/sim/agent.go`: optional `ScriptedToolCalls` so a test can pin two descriptions. Load tests leave it nil.
- `internal/itest/gateway_test.go`: `TestToolDefinitionChangeFinding`.
- `docs/governance-risk-register.md`: R-04 no longer says the change finding is untested. Residual risk that remains: the agent must report the description honestly, and the first sighting is trusted.
- `.github/workflows/agent-control-plane.yml`: pull-request CI without a push to `main`.

Rows not listed as changed above stayed **done**. No design row moved to missing.
