// Agentic Standard v2 (AS-1, ADR 0025): every MCP tool declares exactly one
// authority level. A tool that forgets, or that mutates state while claiming
// a read level, fails the build.
package mcp_test

import (
	"fmt"
	"net/http/httptest"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	inboundmcp "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/mcp"
)

// authorityKey is the pinned tools/list _meta key.
const authorityKey = "com.warehouse/authority"

// wantAuthority is the per-tool level table of ADR 0025: every tool is a
// plain read (simulate_transfer_options is a per-site fact projection in
// site-id order, not a ranked proposal).
var wantAuthority = map[string]string{
	"get_transfer":              "L1",
	"list_transfers":            "L1",
	"find_stuck_transfers":      "L1",
	"simulate_transfer_options": "L1",
}

// authorityOf returns the level a tool declares and whether it is a valid
// level string (L1..L4).
func authorityOf(tool *sdk.Tool) (string, bool) {
	level, ok := tool.Meta[authorityKey].(string)
	if !ok {
		return "", false
	}
	switch level {
	case "L1", "L2", "L3", "L4":
		return level, true
	}
	return level, false
}

// authorityViolation returns why tool breaks the authority rule, or "".
func authorityViolation(tool *sdk.Tool) string {
	level, ok := authorityOf(tool)
	if !ok {
		return fmt.Sprintf("must declare exactly one authority level L1..L4 in Meta[%q], got %v", authorityKey, tool.Meta[authorityKey])
	}
	readOnly := tool.Annotations != nil && tool.Annotations.ReadOnlyHint
	switch {
	case !readOnly && level != "L3":
		return fmt.Sprintf("has ReadOnlyHint=false so it must be L3 (L4 is forbidden here), got %s", level)
	case readOnly && level != "L1" && level != "L2":
		return fmt.Sprintf("is read-only so it must be L1 or L2, got %s", level)
	}
	return ""
}

// wireTools lists the advertised tools over the real Streamable HTTP handler
// (inboundmcp.Handler, as cmd/mcp serves it) with every port wired, so the
// sensors see exactly what a model host sees after a JSON round-trip.
func wireTools(t *testing.T) []*sdk.Tool {
	t.Helper()
	deps := newDeps(&fakeQuery{transfers: fixtureTransfers()}, stubSnapshot{facts: simulationFacts()})
	srv := httptest.NewServer(inboundmcp.Handler(inboundmcp.NewServer(deps)))
	t.Cleanup(srv.Close)
	client := sdk.NewClient(&sdk.Implementation{Name: "authority-sensor", Version: "0"}, nil)
	session, err := client.Connect(t.Context(), &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatalf("connect over streamable HTTP: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })
	res, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	return res.Tools
}

// TestEveryAgentToolDeclaresAuthority (MCP half; the A2A half is
// TestEveryAgentSkillDeclaresAuthority in the a2a package) lists EVERY
// registered tool over the real handler and asserts: exactly one valid level
// per tool; a tool whose ReadOnlyHint is false is L3; a read-only tool is L1
// or L2; and each tool carries the level ADR 0025 assigns it.
func TestEveryAgentToolDeclaresAuthority(t *testing.T) {
	tools := wireTools(t)
	if len(tools) == 0 {
		t.Fatal("no tools registered; the sensor is looking at nothing")
	}
	seen := map[string]bool{}
	for _, tool := range tools {
		if v := authorityViolation(tool); v != "" {
			t.Errorf("tool %q %s", tool.Name, v)
		}
		want, known := wantAuthority[tool.Name]
		if !known {
			t.Errorf("unexpected tool %q on the registry", tool.Name)
			continue
		}
		if level, _ := authorityOf(tool); level != want {
			t.Errorf("tool %q authority = %q, want %q", tool.Name, level, want)
		}
		seen[tool.Name] = true
	}
	for name := range wantAuthority {
		if !seen[name] {
			t.Errorf("tool %q missing from the registry", name)
		}
	}
}

// TestToolAuthoritySensorFailsOnBadTools proves the sensor can fail.
func TestToolAuthoritySensorFailsOnBadTools(t *testing.T) {
	readOnly := &sdk.ToolAnnotations{ReadOnlyHint: true}
	write := &sdk.ToolAnnotations{}
	cases := []struct {
		name  string
		ann   *sdk.ToolAnnotations
		meta  sdk.Meta
		wants bool
	}{
		{"read L1", readOnly, sdk.Meta{authorityKey: "L1"}, false},
		{"read L2", readOnly, sdk.Meta{authorityKey: "L2"}, false},
		{"write L3", write, sdk.Meta{authorityKey: "L3"}, false},
		{"missing", readOnly, nil, true},
		{"unknown", readOnly, sdk.Meta{authorityKey: "L5"}, true},
		{"read L3", readOnly, sdk.Meta{authorityKey: "L3"}, true},
		{"write L1", write, sdk.Meta{authorityKey: "L1"}, true},
		{"write L4", write, sdk.Meta{authorityKey: "L4"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := authorityViolation(&sdk.Tool{Name: "x", Annotations: tc.ann, Meta: tc.meta}) != ""
			if got != tc.wants {
				t.Fatalf("violation=%v, want %v", got, tc.wants)
			}
		})
	}
}
