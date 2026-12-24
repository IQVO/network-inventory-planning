//go:build integration

package mcp_test

import (
	"encoding/json"
	"testing"
)

// plainJSON re-decodes a go-sdk 1.9 structured-content map (its numbers arrive
// as json.Number) so the tests compare them as float64, like the wire format.
func plainJSON(t testing.TB, in map[string]any) map[string]any {
	t.Helper()
	out := map[string]any{}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("re-marshal structured content: %v", err)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("re-decode structured content: %v", err)
	}
	return out
}
