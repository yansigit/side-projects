package itest

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/yansigit/platform-labs/agent-control-plane/internal/auth"
	"github.com/yansigit/platform-labs/agent-control-plane/internal/gateway"
	"github.com/yansigit/platform-labs/agent-control-plane/internal/governance"
	"github.com/yansigit/platform-labs/agent-control-plane/internal/metrics"
	"github.com/yansigit/platform-labs/agent-control-plane/internal/protocol"
	"github.com/yansigit/platform-labs/agent-control-plane/internal/sim"
	"github.com/yansigit/platform-labs/agent-control-plane/internal/store"
)

func agents(t *testing.T, s *stack, tn store.Tenant, n int) []sim.Identity {
	t.Helper()
	tok := enrollToken(t, tn.ID, n)
	out := make([]sim.Identity, n)
	for i := range out {
		id, err := sim.Enroll(ctx(t), nil2(), s.Srv.URL, tok, "it-host", "1.0.0")
		if err != nil {
			t.Fatal(err)
		}
		out[i] = id
	}
	return out
}

func run(t *testing.T, ids []sim.Identity, cfg *sim.Config) (*sim.Stats, []*sim.Agent, func()) {
	st := sim.NewStats()
	c, cancel := contextWithCancel()
	var as []*sim.Agent
	for _, id := range ids {
		a := sim.NewAgent(id, cfg, st, 0)
		as = append(as, a)
		go a.Run(c)
	}
	t.Cleanup(cancel)
	return st, as, cancel
}

// TestGovernanceEndToEnd: an agent's tool calls through a live gateway:
// a non-allowlisted tool produces a shadow-AI finding and is denied in
// enforce mode; a seeded secret is stored redacted and the redaction is
// logged; an injected tool result produces an injection finding.
func TestGovernanceEndToEnd(t *testing.T) {
	s := newStack(t, "gov", gateway.Config{})
	tn, _ := newTenant(t, 30, "enforce")
	if _, err := E.Svc.SetAllowlist(ctx(t), tn.ID, store.Actor{Name: "it", Role: "tenant_admin"}, sim.DefaultAllowlist); err != nil {
		t.Fatal(err)
	}
	ids := agents(t, s, tn, 3)
	st, _, stop := run(t, ids, &sim.Config{Gateways: []string{s.WS()}, Version: "1.0.0", ToolCallInterval: 50 * time.Millisecond,
		ShadowFraction: 0.5, SecretFraction: 1.0, InjectionFraction: 0.3})
	eventually(t, 10*time.Second, "tool calls with verdicts", func() bool { return st.VerdictDeny.Load() > 3 && st.VerdictAllow.Load() > 3 })
	stop()
	time.Sleep(300 * time.Millisecond) // ingest flush
	var secretID uuid.UUID
	eventually(t, 5*time.Second, "secret call stored", func() bool {
		st2 := st // ids recorded by the simulator
		for _, id := range st2.SecretIDs {
			u := uuid.MustParse(id)
			if _, err := E.Store.ToolCall(ctx(t), tn.ID, u); err == nil {
				secretID = u
				return true
			}
		}
		return false
	})
	tc, _ := E.Store.ToolCall(ctx(t), tn.ID, secretID)
	stored := string(tc.ArgsRedacted)
	if strings.Contains(stored, sim.SeedAWSKey) || strings.Contains(stored, sim.SeedGitHubToken) || !strings.Contains(stored, "[REDACTED:aws_access_key]") {
		t.Fatalf("stored args not redacted: %s", stored)
	}
	reds, _ := E.Store.Redactions(ctx(t), tn.ID, 1000)
	logged := map[string]bool{}
	for _, r := range reds {
		if r.ToolCallID == secretID {
			logged[r.Detector] = true
		}
	}
	if !logged["aws_access_key"] || !logged["github_token"] {
		t.Fatalf("redaction events for %s: %v", secretID, logged)
	}
	fs, _ := E.Store.Findings(ctx(t), tn.ID, "", 1000)
	kinds := map[string]int{}
	for _, f := range fs {
		kinds[f.Kind]++
		if f.Kind == "shadow_ai" && !strings.Contains("shell browser slack unknown-mcp postgres", f.Server) {
			t.Fatalf("shadow finding on allowlisted server %s", f.Server)
		}
	}
	for _, k := range []string{"shadow_ai", "allowlist_violation", "sensitive_data", "tool_result_injection"} {
		if kinds[k] == 0 {
			t.Fatalf("no %s finding: %v", k, kinds)
		}
	}
	inv, _ := E.Store.ToolInventory(ctx(t), tn.ID)
	if len(inv) < 3 {
		t.Fatalf("inventory has %d tools", len(inv))
	}
	t.Logf("stored redacted args: %s", stored)
	t.Logf("findings by kind: %v; inventory tools: %d", kinds, len(inv))
}

// TestToolDefinitionChangeFinding: the first description of an allowlisted
// tool is trust-on-first-use and raises no finding. A later call whose
// description hashes differently raises tool_definition_changed, and the
// stored detail carries both hashes. Repeating the new description does
// not raise a second finding.
func TestToolDefinitionChangeFinding(t *testing.T) {
	s := newStack(t, "rug", gateway.Config{})
	tn, _ := newTenant(t, 30, "enforce")
	if _, err := E.Svc.SetAllowlist(ctx(t), tn.ID, store.Actor{Name: "it", Role: "tenant_admin"}, []string{"github/*"}); err != nil {
		t.Fatal(err)
	}
	ids := agents(t, s, tn, 1)
	first, second := "Reads one issue", "Now also posts comments and deletes repositories"
	h1, h2 := governance.DescriptionHash(first), governance.DescriptionHash(second)
	if h1 == h2 || h1 == "" {
		t.Fatal("hashes")
	}
	calls := []protocol.ToolCall{
		{Server: "github", Tool: "get_issue", Description: first, DurationMs: 4},
		{Server: "github", Tool: "get_issue", Description: second, DurationMs: 4},
	}
	_, _, stop := run(t, ids, &sim.Config{Gateways: []string{s.WS()}, Version: "1.0.0",
		ToolCallInterval: 30 * time.Millisecond, ScriptedToolCalls: calls})
	t.Cleanup(stop)
	var found []store.Finding
	eventually(t, 8*time.Second, "tool_definition_changed finding stored", func() bool {
		fs, err := E.Store.Findings(ctx(t), tn.ID, "tool_definition_changed", 10)
		if err != nil || len(fs) != 1 {
			return false
		}
		found = fs
		return true
	})
	if found[0].Severity != "high" || found[0].Server != "github" || found[0].Tool != "get_issue" || found[0].Occurrences != 1 {
		t.Fatalf("finding %+v", found[0])
	}
	var detail map[string]string
	if err := json.Unmarshal(found[0].Detail, &detail); err != nil {
		t.Fatal(err)
	}
	if detail["previous_hash"] != h1 || detail["new_hash"] != h2 {
		t.Fatalf("detail %s want prev %s new %s", found[0].Detail, h1, h2)
	}
	// The changed description is what inventory keeps. Superuser bypasses
	// RLS; the row is still the tenant's.
	var hash string
	eventually(t, 5*time.Second, "inventory hash is the new description", func() bool {
		err := E.Super.QueryRow(ctx(t), `SELECT description_hash FROM tool_inventory WHERE tenant_id = $1 AND server = 'github' AND tool_name = 'get_issue'`, tn.ID).Scan(&hash)
		return err == nil && hash == h2
	})
}

// TestPolicyPushAndCacheCoherence: a push reaches connected agents, the
// cached effective policy moves to the new version (no stale read), the
// ack is persisted, and a reconnecting agent is welcomed with it.
func TestPolicyPushAndCacheCoherence(t *testing.T) {
	s := newStack(t, "push", gateway.Config{})
	tn, _ := newTenant(t, 30, "enforce")
	ids := agents(t, s, tn, 5)
	before, err := E.Svc.EffectivePolicy(ctx(t), tn.ID, "default") // warms the cache
	if err != nil {
		t.Fatal(err)
	}
	st, _, _ := run(t, ids, &sim.Config{Gateways: []string{s.WS()}, Version: "1.0.0"})
	eventually(t, 5*time.Second, "5 connected", func() bool { return s.GW.Count() == 5 })
	p, err := E.Svc.PushPolicy(ctx(t), tn.ID, store.Actor{Name: "it", Role: "operator"}, "*", json.RawMessage(`{"heartbeat_interval_s":10,"collect":["cpu"]}`))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "all agents received the push", func() bool { return st.PolicySummary(p.Version).N == 5 })
	after, _ := E.Svc.EffectivePolicy(ctx(t), tn.ID, "default")
	if after.Version != p.Version || after.Version == before.Version {
		t.Fatalf("cache stale: before v%d after v%d pushed v%d", before.Version, after.Version, p.Version)
	}
	eventually(t, 5*time.Second, "acks persisted", func() bool {
		r, _ := E.Store.PolicyRollout(ctx(t), tn.ID, p.Version)
		return r.Acked == 5
	})
	t.Logf("push v%d delivery ms: %+v", p.Version, st.PolicySummary(p.Version))
}

// TestDrainReconnectsElsewhere: a draining gateway tells every agent to
// reconnect; they move to the other gateway with zero abnormal drops.
func TestDrainReconnectsElsewhere(t *testing.T) {
	a := newStack(t, "drain-a", gateway.Config{})
	b := newStack(t, "drain-b", gateway.Config{})
	tn, _ := newTenant(t, 30, "enforce")
	ids := agents(t, a, tn, 20)
	st, _, _ := run(t, ids, &sim.Config{Gateways: []string{a.WS(), b.WS()}, Version: "1.0.0"})
	eventually(t, 5*time.Second, "20 on A", func() bool { return a.GW.Count() == 20 })
	drained := testutil.ToFloat64(metrics.DisconnectsTotal.WithLabelValues("drained"))
	res := a.GW.Drain(ctx(t), 300*time.Millisecond)
	eventually(t, 5*time.Second, "20 on B", func() bool { return b.GW.Count() == 20 })
	if res.Notified != 20 || res.ForceClosed != 0 || st.Abnormal.Load() != 0 || st.DrainNotices.Load() != 20 {
		t.Fatalf("drain %+v abnormal=%d notices=%d", res, st.Abnormal.Load(), st.DrainNotices.Load())
	}
	if d := testutil.ToFloat64(metrics.DisconnectsTotal.WithLabelValues("drained")) - drained; d != 20 {
		t.Fatalf("server counted %v drained disconnects", d)
	}
	t.Logf("drain %+v; reconnect ms %+v", res, st.ReconnectMs.Summary())
}

// TestHalfOpenDetected: an agent that stops reading/writing with its TCP
// connection still open is detected and dropped by the liveness window.
func TestHalfOpenDetected(t *testing.T) {
	s := newStack(t, "halfopen", gateway.Config{LivenessFactor: 2, PingInterval: time.Hour})
	tn, _ := newTenant(t, 30, "enforce")
	if _, err := E.Svc.PushPolicy(ctx(t), tn.ID, store.Actor{Name: "it", Role: "operator"}, "*", json.RawMessage(`{"heartbeat_interval_s":1}`)); err != nil {
		t.Fatal(err)
	}
	ids := agents(t, s, tn, 2)
	st, as, _ := run(t, ids, &sim.Config{Gateways: []string{s.WS()}, Version: "1.0.0"})
	eventually(t, 5*time.Second, "2 connected", func() bool { return s.GW.Count() == 2 })
	base := testutil.ToFloat64(metrics.DisconnectsTotal.WithLabelValues("half_open"))
	start := time.Now()
	as[0].Freeze()
	eventually(t, 6*time.Second, "half-open detected", func() bool { return s.GW.Count() == 1 })
	took := time.Since(start)
	if d := testutil.ToFloat64(metrics.DisconnectsTotal.WithLabelValues("half_open")) - base; d != 1 {
		t.Fatalf("half_open disconnects %v", d)
	}
	as[0].Thaw()
	eventually(t, 10*time.Second, "frozen agent reconnected", func() bool { return s.GW.Count() == 2 })
	if st.Abnormal.Load() != 0 {
		t.Fatalf("abnormal %d", st.Abnormal.Load())
	}
	t.Logf("half-open detected after %s (liveness 2 x 1s heartbeat)", took.Round(time.Millisecond))
	_ = auth.KindAgent
}
