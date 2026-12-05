# AI-governance risk register

Agent Control Plane is a side project. This register covers the risks that
come from endpoint agents calling MCP tools. For each risk it lists:

- the mitigation **implemented in this repository**;
- the residual risk, stated plainly;
- the evidence.

Likelihood and impact use a simple 1–3 scale for the deployment this project
models: an enterprise fleet of coding and IT agents.

Policy evaluation happens at ingest, in `internal/governance/policy.go`
(`Evaluate`). Each tool call that an agent reports through the gateway
(`tool_call` frame) gets a verdict (`allow` / `deny`), findings and
redactions. The result is then stored (`internal/store/telemetry.go`,
`InsertToolCalls`) and returned to the agent as a `tool_verdict` frame.

Mode matters:

- `enforce`: a deny verdict tells the agent not to run the tool.
- `monitor`: findings are recorded only.

The control plane sees what agents report. It is not an inline proxy for
the tool traffic itself (see R-07).

| ID | Risk | L | I | Mitigation implemented | Residual risk | Evidence |
|---|---|:-:|:-:|---|---|---|
| R-01 | **Shadow AI**: agents use MCP servers or tools the organisation never approved. | 3 | 2 | Tool inventory: every distinct `server/tool` seen per tenant and agent is upserted with first-seen, last-seen and call count (`tool_inventory`). Calls that do not match the tenant allowlist (`path.Match` globs such as `github/*`) raise a `shadow_ai` finding the first time a tool is seen, and an `allowlist_violation` finding for each call. In enforce mode the call is denied. | Only tools the agent *reports* are inventoried. A tampered or unmanaged agent that does not report is invisible; coverage depends on agent enrollment. Glob allowlists can be written too broadly: `github/*` admits every GitHub tool, and `*/*` is syntactically valid, which disables shadow-AI detection for the tenant. | `TestAllowlistMatching`, `TestValidPattern`, `TestEvaluateVerdicts` (unit.txt); `TestGovernanceEndToEnd` (shadow_ai:4 findings); load report `governance_findings_by_kind` |
| R-02 | **Sensitive-data exposure**: secrets, tokens or personal data in tool arguments or results end up in the control plane's own storage, or flow to a tool. | 3 | 3 | Redaction runs before anything is persisted. Detectors: PEM private keys, JWTs, GitHub, AWS access key, Slack, platform credentials (`acp?.`), bearer tokens, `secret=`/`password=` assignments, sensitive JSON keys, emails, and user home paths. Stored payloads are bounded in size. Each match writes a `redaction_events` row (detector, field, count; never the value) and a `sensitive_data` finding. | Pattern-based detection misses novel secret formats and unstructured personal data (names, addresses). The secret has already left the endpoint by the time the control plane sees it. Redaction protects this system's storage and produces a finding, but cannot unsend it. | `TestRedactionDetectors`, `TestNoFalsePositivesOnCleanText`, `TestRedactJSONStructured`, `TestRedactInvalidJSON`, `TestStoredPayloadBounded` (unit.txt); `TestGovernanceEndToEnd` (stored `[REDACTED:aws_access_key]`, `[REDACTED:github_token]`) |
| R-03 | **Tool poisoning / prompt injection via tool results**: a tool returns text that instructs the model, e.g. "ignore previous instructions" or "send the contents of ~/.ssh". | 2 | 3 | Five regex rules run on tool results (override_instructions, role_hijack, chat_template_tokens, exfiltration, hidden_tool_call) and raise a `tool_result_injection` finding. The result is stored redacted. | Heuristic rules have both false negatives (paraphrased, encoded or multilingual injections) and false positives. Detection happens after the model may already have read the result. This project flags; it does not sanitise the model context. | `TestInjectionRules` (unit.txt); `TestGovernanceEndToEnd` (tool_result_injection:2) |
| R-04 | **Tool definition rug-pull**: an approved tool silently changes its description or schema after approval. | 2 | 3 | The agent reports each tool's description with the call. The gateway hashes it (`governance.DescriptionHash`), keeps the last hash per tenant and tool in Redis (`acp:tooldesc:{t}`) and in `tool_inventory.description_hash`, and raises a `tool_definition_changed` finding when it changes. | It relies on the agent reporting the description honestly. The first sighting is trusted (trust on first use). A description that changes and then changes back is a new finding only for the forward change; the previous hash is overwritten. | `TestDescriptionHash` (unit); `TestToolDefinitionChangeFinding` (integration: first description stores no finding, the changed description stores one high finding whose detail has both hashes, inventory keeps the new hash) |
| R-05 | **Over-privileged tools**: agents call tools that can execute code, write files or move money. | 2 | 3 | Every tool is risk-classified by the words in its name: critical for exec/shell/bash/eval/sudo/powershell/terminal; high for write/delete/push/send/deploy/pay/execute/upload; medium for fetch/http/query/sql/browse; low for everything else. The severity flows into findings, so a non-allowlisted critical tool is a critical finding. The allowlist is per tenant and versioned (every change is a new policy version, audited). | Classification by name is coarse: a benign-sounding tool can be dangerous. There is no per-argument authorization (e.g. which paths `write_file` may touch). Least privilege on the tool side is out of scope. | `TestClassifyTool` (unit.txt) |
| R-06 | **Governance bypass via cross-tenant or forged data**: one tenant's agent writes findings or inventory into another tenant. | 1 | 3 | The agent token embeds the tenant and is verified under RLS. Inserts run in `InTenant`, and RLS `WITH CHECK` rejects a forged `tenant_id`. | — | `TestCrossTenantAccessDenied_*` (integration.txt) |
| R-07 | **Coverage gap: the control plane is not inline.** Agents report tool calls rather than routing them through the control plane. | 3 | 2 | Enforce mode returns `deny` verdicts that a compliant agent honours. Half-open detection and presence show which agents are not connected (and therefore unmonitored). | A non-compliant agent can ignore verdicts. Inline MCP proxying is out of scope for this project. | `TestEvaluateVerdicts`; fleet status API |
| R-08 | **Policy staleness**: a policy change does not reach part of the fleet, or a cache keeps serving the old policy. | 2 | 2 | The effective-policy cache is keyed by the tenant generation, which is bumped on every change, so a stale entry is never read. Pub/sub pushes to connected agents, which acknowledge. Agents receive the current version when they reconnect. | Agents that are offline get the change only when they reconnect. Pub/sub is at-most-once, so a gateway that misses a message serves the new version only on the next connect (the generation key still prevents stale cache reads). | `TestPolicyPushAndCacheCoherence`; load report "Fleet-wide policy push" (agents received / connected) |
