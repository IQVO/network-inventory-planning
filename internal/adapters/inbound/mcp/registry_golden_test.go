package mcp_test

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestEval_ToolRegistryMatchesGolden pins the exact advertised surface (names
// + write-intent annotations + AS-1 authority level, ADR 0025) to
// testdata/tool_registry.golden, a TSV with the columns name, readOnly,
// destructive, authority. It lists the tools over the real Streamable HTTP
// handler with every port wired, so the golden is the complete surface. Any
// addition, removal, annotation or level change is a reviewed golden diff:
//
//	go test ./internal/adapters/inbound/mcp -run TestEval_ToolRegistryMatchesGolden -update
func TestEval_ToolRegistryMatchesGolden(t *testing.T) {
	var rows []string
	for _, tool := range wireTools(t) {
		readOnly, destructive := false, false
		if tool.Annotations != nil {
			readOnly = tool.Annotations.ReadOnlyHint
			if tool.Annotations.DestructiveHint != nil {
				destructive = *tool.Annotations.DestructiveHint
			}
		}
		authority, _ := tool.Meta[authorityKey].(string)
		rows = append(rows, fmt.Sprintf("%s\t%t\t%t\t%s", tool.Name, readOnly, destructive, authority))
	}
	sort.Strings(rows)
	got := strings.Join(rows, "\n") + "\n"

	path := filepath.Join("testdata", "tool_registry.golden")
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (run with -update to create it): %v", err)
	}
	if got != string(want) {
		t.Fatalf("advertised tool registry drifted from %s; review and re-run with -update.\n want:\n%s\n got:\n%s", path, want, got)
	}
}
