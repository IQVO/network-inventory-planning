package a2a

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"pgregory.net/rapid"

	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// FuzzParseSkillRequestText: a text part holding any string never panics the request parser; an
// accepted request names a skill and came from valid JSON; a rejected one is a 4xx-style
// malformed-request problem, never a half-filled request.
func FuzzParseSkillRequestText(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"transfer_status","arguments":{"transferId":"t1"}}`, `{"skill":""}`, `{"skill":"x"} {}`, `{"skill":"x","extra":1}`, `[]`, `null`, "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		ec := &a2asrv.ExecutorContext{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))}
		req, p := parseSkillRequest(ec)
		if p != nil {
			if p.Status < 400 || p.Status > 499 || req.Skill != "" || req.Arguments != nil {
				t.Fatalf("rejected %q with %+v and a non-zero request %+v", text, p, req)
			}
			return
		}
		if req.Skill == "" {
			t.Fatalf("accepted %q without a skill", text)
		}
		if !json.Valid([]byte(text)) && strings.TrimSpace(text) != "" {
			t.Fatalf("accepted invalid JSON %q", text)
		}
	})
}

// FuzzSkillArguments: arbitrary argument bytes to either skill (with no read side wired) never
// panic and always come back as a problem: 400 for unusable arguments, 503 once they are valid.
func FuzzSkillArguments(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"transferId":"t1"}`, `{"olderThanMinutes":60}`, `{"olderThanMinutes":60,"limit":0}`, `{"olderThanMinutes":1e400}`, `{"olderThanMinutes":"1"}`, `{"transferId":null}`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		for name, call := range map[string]func() *problem{
			"transfer_status": func() *problem { _, p := Deps{}.transferStatus(context.Background(), json.RawMessage(raw)); return p },
			"find_stuck_transfers": func() *problem {
				_, p := Deps{}.findStuckTransfers(context.Background(), json.RawMessage(raw))
				return p
			},
		} {
			if p := call(); p == nil || (p.Status != 400 && p.Status != 503) {
				t.Fatalf("%s(%q) = %+v, want a 400 or 503 problem", name, raw, p)
			}
		}
	})
}

// TestFindStuckArgumentsValidationProp: with no read side wired, find_stuck_transfers answers 503
// (the arguments were fine) exactly when olderThanMinutes is in 1..ten years and limit is absent
// or in 1..MaxListLimit; otherwise 400 naming the argument.
func TestFindStuckArgumentsValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		minutes := rapid.IntRange(-5, maxOlderThanMinutes+5).Draw(t, "olderThanMinutes")
		args := map[string]any{"olderThanMinutes": minutes}
		valid := minutes >= 1 && minutes <= maxOlderThanMinutes
		if rapid.Bool().Draw(t, "hasLimit") {
			limit := rapid.IntRange(-5, transfer.MaxListLimit+5).Draw(t, "limit")
			args["limit"] = limit
			valid = valid && limit >= 1 && limit <= transfer.MaxListLimit
		}
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		_, p := Deps{}.findStuckTransfers(context.Background(), raw)
		want := 400
		if valid {
			want = 503
		}
		if p == nil || p.Status != want {
			t.Fatalf("%s -> %+v, want status %d", raw, p, want)
		}
	})
}
