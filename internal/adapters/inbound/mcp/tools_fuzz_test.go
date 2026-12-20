package mcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// fzMaxStuckMinutes is the bound both the A2A find_stuck_transfers skill and this tool put on
// older_than_minutes (ten years).
const fzMaxStuckMinutes = 10 * 365 * 24 * 60

// fzTools are the registered tool names; the fuzzer picks one by index.
var fzTools = []string{"get_transfer", "list_transfers", "find_stuck_transfers", "simulate_transfer_options", "no_such_tool"}

// fzNormalState mirrors the documented "case-insensitive, blank means no filter" state argument
// and reports whether it names a lifecycle state.
func fzNormalState(raw string) (state transfer.TransferState, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", true
	}
	state = transfer.TransferState(strings.ToUpper(trimmed))
	return state, state.Valid()
}

func fzTransfers(t *testing.T, res *sdk.CallToolResult) []map[string]any {
	t.Helper()
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("marshal structured content: %v", err)
	}
	var out struct {
		Transfers []map[string]any `json:"transfers"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode structured content %s: %v", raw, err)
	}
	return out.Transfers
}

// FuzzGetTransferID: any transfer_id either finds a fixture transfer (after trimming) and returns
// exactly that transfer, or is a tool error; never a transport error and never a panic.
func FuzzGetTransferID(f *testing.F) {
	for _, s := range []string{"tr-alloc-stale", " tr-alloc-fresh\t", "", " ", "nope", "TR-ALLOC-STALE", "\x00"} {
		f.Add(s)
	}
	ids := []string{}
	for _, tr := range fixtureTransfers() {
		ids = append(ids, string(tr.ID()))
	}
	f.Fuzz(func(t *testing.T, id string) {
		h := newHarness(t)
		res := h.call(t, "get_transfer", map[string]any{"transfer_id": id})
		want := strings.TrimSpace(id)
		if known := slices.Contains(ids, want); res.IsError == known {
			t.Fatalf("get_transfer(%q): IsError = %v, but the id is known = %v", id, res.IsError, known)
		}
		if !res.IsError {
			out := h.ok(t, "get_transfer", map[string]any{"transfer_id": id})
			if out["id"] != want {
				t.Fatalf("get_transfer(%q) returned %v", id, out["id"])
			}
		}
	})
}

// FuzzListTransfersArguments: the call fails exactly when the state is unknown or the limit is
// outside 0..200; a successful page honours the state and site filters and the page size.
func FuzzListTransfersArguments(f *testing.F) {
	f.Add("allocating", "WH1", 0)
	f.Add("", "", 200)
	f.Add(" in_transit ", " WH2", 1)
	f.Add("FLYING", "", 0)
	f.Add("", "WH1", 201)
	f.Add("", "", -1)
	f.Fuzz(func(t *testing.T, state, site string, limit int) {
		h := newHarness(t)
		res := h.call(t, "list_transfers", map[string]any{"state": state, "site": site, "limit": limit})
		want, validState := fzNormalState(state)
		if wantErr := !validState || limit < 0 || limit > transfer.MaxListLimit; res.IsError != wantErr {
			t.Fatalf("list_transfers(%q,%q,%d): IsError = %v, want %v", state, site, limit, res.IsError, wantErr)
		}
		if res.IsError {
			return
		}
		pageSize := limit
		if pageSize == 0 {
			pageSize = transfer.DefaultListLimit
		}
		got := fzTransfers(t, res)
		if len(got) > pageSize {
			t.Fatalf("page of %d exceeds the limit %d", len(got), pageSize)
		}
		siteID := strings.TrimSpace(site)
		for _, tr := range got {
			if want != "" && tr["state"] != string(want) {
				t.Fatalf("state filter %q returned a %v transfer", want, tr["state"])
			}
			if siteID != "" && tr["origin_site_id"] != siteID && tr["destination_site_id"] != siteID {
				t.Fatalf("site filter %q returned %v -> %v", siteID, tr["origin_site_id"], tr["destination_site_id"])
			}
		}
	})
}

// FuzzFindStuckArguments: the call fails exactly when the threshold is not positive or above ten years, the state is
// unknown or terminal, or the limit is outside 0..200; every transfer a successful call returns is
// non-terminal, matches the state filter and has not moved for longer than the threshold.
func FuzzFindStuckArguments(f *testing.F) {
	f.Add(60, "", 0)
	f.Add(1, "in_transit", 5)
	f.Add(0, "", 0)
	f.Add(-5, "", 0)
	f.Add(10, "RECEIVED", 0)
	f.Add(10, "BOGUS", 0)
	f.Add(10, "", 201)
	f.Add(fzMaxStuckMinutes, "", 0)
	f.Add(fzMaxStuckMinutes+1, "", 0)
	f.Add(2_000_000_000_000_000, "", 0) // wrapped to a ~20 year threshold before the bound
	f.Add(9_000_000_000_000_000, "", 0) // wrapped to a negative threshold before the bound
	f.Fuzz(func(t *testing.T, minutes int, state string, limit int) {
		h := newHarness(t)
		res := h.call(t, "find_stuck_transfers", map[string]any{"older_than_minutes": minutes, "state": state, "limit": limit})
		want, validState := fzNormalState(state)
		wantErr := minutes <= 0 || minutes > fzMaxStuckMinutes || !validState || (want != "" && want.IsTerminal()) || limit < 0 || limit > transfer.MaxListLimit
		if res.IsError != wantErr {
			t.Fatalf("find_stuck_transfers(%d,%q,%d): IsError = %v, want %v (%s)", minutes, state, limit, res.IsError, wantErr, text(res))
		}
		if res.IsError {
			return
		}
		threshold := toolNow.Add(-time.Duration(minutes) * time.Minute)
		for _, tr := range fzTransfers(t, res) {
			updated, err := time.Parse(time.RFC3339, fmt.Sprint(tr["updated_at"]))
			if err != nil {
				t.Fatalf("updated_at %v: %v", tr["updated_at"], err)
			}
			st := transfer.TransferState(tr["state"].(string))
			if st.IsTerminal() || (want != "" && st != want) || !updated.Before(threshold) {
				t.Fatalf("%v (%s, updated %s) is not stuck for %d minutes (state filter %q)", tr["id"], st, updated, minutes, want)
			}
		}
	})
}

// FuzzToolCallRawArguments: any JSON arguments to any tool name never panic the server and never
// poison the session: a well-formed call afterwards still succeeds.
func FuzzToolCallRawArguments(f *testing.F) {
	for i, s := range []string{`{}`, `{"transfer_id":"tr-alloc-stale"}`, `{"state":["x"]}`, `{"limit":1e999}`, `{"older_than_minutes":"60"}`, `[]`, `null`, `"x"`, `{"limit":2.5}`} {
		f.Add(uint8(i), []byte(s))
	}
	f.Fuzz(func(t *testing.T, toolIdx uint8, args []byte) {
		if !json.Valid(args) {
			t.Skip()
		}
		h := newHarness(t)
		name := fzTools[int(toolIdx)%len(fzTools)]
		_, _ = h.session.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: json.RawMessage(args)})
		h.ok(t, "get_transfer", map[string]any{"transfer_id": "tr-alloc-stale"})
	})
}
