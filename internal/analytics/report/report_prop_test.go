package report_test

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/network-inventory-planning/internal/analytics/report"
)

// FuzzParseRange: any pair of raw query values either yields a typed parameter error or a
// half-open UTC range [From, To) that is non-empty and at most MaxWindow long; an omitted
// bound defaults so the range ends at now / spans DefaultWindow. Never panics.
func FuzzParseRange(f *testing.F) {
	for _, seed := range [][2]string{
		{"", ""}, {"2026-10-01T00:00:00Z", ""}, {"", "2026-10-07T12:00:00Z"}, {"2026-10-07T12:00:00Z", "2026-10-07T12:00:00Z"},
		{"2025-10-06T12:00:00Z", "2026-10-07T12:00:00Z"}, {"2025-10-05T12:00:00Z", "2026-10-07T12:00:00Z"}, {"2026-10-01T00:00:00+05:30", "2026-10-02T00:00:00-03:00"},
		{"yesterday", ""}, {"", "2026-13-01T00:00:00Z"}, {"2026-10-02T00:00:00Z", "2026-10-01T00:00:00Z"},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, from, to string) {
		rg, err := report.ParseRange(from, to, now)
		if err != nil {
			if !errors.Is(err, report.ErrInvalidFrom) && !errors.Is(err, report.ErrInvalidTo) &&
				!errors.Is(err, report.ErrEmptyRange) && !errors.Is(err, report.ErrRangeTooLarge) {
				t.Fatalf("ParseRange(%q, %q): untyped error %v", from, to, err)
			}
			return
		}
		if rg.From.Location() != time.UTC || rg.To.Location() != time.UTC || !rg.From.Before(rg.To) || rg.To.Sub(rg.From) > report.MaxWindow() {
			t.Fatalf("ParseRange(%q, %q) = %+v: not a non-empty UTC range within the cap", from, to, rg)
		}
		if to == "" && !rg.To.Equal(now) {
			t.Fatalf("omitted to must default to now, got %s", rg.To)
		}
		if from == "" && rg.To.Sub(rg.From) != report.DefaultWindow() {
			t.Fatalf("omitted from must default to the %s window, got %s", report.DefaultWindow(), rg.To.Sub(rg.From))
		}
	})
}

// FuzzParseLimit: any raw limit is either ErrInvalidLimit or an integer in 1..MaxLatest (the
// empty value is DefaultLatest); an accepted value prints back to a string that parses to the
// same limit. Never panics.
func FuzzParseLimit(f *testing.F) {
	for _, seed := range []string{"", "1", "100", "101", "0", "-1", "abc", "+5", "007", "99999999999999999999"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		n, err := report.ParseLimit(raw)
		if err != nil {
			if !errors.Is(err, report.ErrInvalidLimit) || n != 0 {
				t.Fatalf("ParseLimit(%q) = %d, %v: want 0 and ErrInvalidLimit", raw, n, err)
			}
			return
		}
		if n < 1 || n > report.MaxLatest() || (raw == "" && n != report.DefaultLatest()) {
			t.Fatalf("ParseLimit(%q) = %d: outside 1..%d", raw, n, report.MaxLatest())
		}
		if back, err := report.ParseLimit(strconv.Itoa(n)); err != nil || back != n {
			t.Fatalf("ParseLimit(%q) = %d does not round-trip: %d, %v", raw, n, back, err)
		}
	})
}

// TestPercentileProp: the continuous percentile lies between the smallest and the largest
// value, is the minimum at p=0 and the maximum at p=1, does not depend on the input order,
// never decreases as p grows, and leaves its input untouched.
func TestPercentileProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		values := rapid.SliceOfN(rapid.Float64Range(-1e6, 1e6), 1, 30).Draw(t, "values")
		input := slices.Clone(values)
		p := rapid.Float64Range(0, 1).Draw(t, "p")
		q := rapid.Float64Range(p, 1).Draw(t, "q")
		got := report.Percentile(values, p)
		lo, hi := slices.Min(values), slices.Max(values)
		if got < lo || got > hi || report.Percentile(values, 0) != lo || report.Percentile(values, 1) != hi {
			t.Fatalf("Percentile(%v, %v) = %v outside [%v, %v] or wrong ends", values, p, got, lo, hi)
		}
		if report.Percentile(values, q) < got-1e-9*math.Max(1, math.Abs(got)) {
			t.Fatalf("Percentile decreases from p=%v (%v) to q=%v (%v)", p, got, q, report.Percentile(values, q))
		}
		reversed := slices.Clone(values)
		slices.Reverse(reversed)
		if report.Percentile(reversed, p) != got || !slices.Equal(values, input) {
			t.Fatalf("Percentile depends on the input order or modified it")
		}
	})
}
