package packlevel

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// pbtWantNewErr is the documented validation order of New, re-stated independently.
func pbtWantNewErr(sku, level, gtin string, units, version int64) error {
	switch {
	case isBlank(sku):
		return ErrBlankSKU
	case level != "EACH" && level != "INNER" && level != "CASE" && level != "PALLET":
		return ErrInvalidLevel
	case isBlank(gtin):
		return ErrBlankGTIN
	case units < 1:
		return ErrInvalidUnits
	case version < 1:
		return ErrInvalidVersion
	}
	return nil
}

// TestNewValidatesEveryFieldProp: New succeeds exactly when the SKU and GTIN are non-blank, the
// level is one of the four, units per pack >= 1 and the version >= 1, and otherwise reports the
// first failing field in documented order; an accepted value is stored in UTC.
func TestNewValidatesEveryFieldProp(t *testing.T) {
	blank := rapid.SampledFrom([]string{"", " ", "\t\n", "  "})
	text := rapid.OneOf(blank, rapid.SampledFrom([]string{"SKU-1", " SKU-2 ", "0001"}))
	rapid.Check(t, func(t *rapid.T) {
		sku, gtin := text.Draw(t, "sku"), text.Draw(t, "gtin")
		level := rapid.SampledFrom([]string{"EACH", "INNER", "CASE", "PALLET", "case", "BOX", ""}).Draw(t, "level")
		units, version := rapid.Int64Range(-2, 50).Draw(t, "units"), rapid.Int64Range(-2, 5).Draw(t, "version")
		from := time.Date(2026, 10, 1, 0, 0, 0, 0, time.FixedZone("x", 3*3600))

		got, err := New(sku, level, gtin, units, from, version)
		if want := pbtWantNewErr(sku, level, gtin, units, version); (want == nil) != (err == nil) || !errors.Is(err, want) {
			t.Fatalf("New(%q,%q,%q,%d,%d) = %v, want %v", sku, level, gtin, units, version, err, want)
		}
		if err == nil && (got.EffectiveFrom.Location() != time.UTC || !got.EffectiveFrom.Equal(from) || got.EffectiveTo != nil || got.Level != Level(level)) {
			t.Fatalf("accepted value stored wrongly: %+v", got)
		}
	})
}

func pbtCheckRetired(t *rapid.T, p, retired PackLevel, base, end, probe time.Time) {
	if !retired.Supersedes(p) || p.Supersedes(retired) {
		t.Fatalf("retired v%d must supersede v%d and not the reverse", retired.Version, p.Version)
	}
	if want := !probe.Before(base) && probe.Before(end); retired.ActiveAt(probe) != want {
		t.Fatalf("ActiveAt(%s) = %v on [%s, %s)", probe, retired.ActiveAt(probe), base, end)
	}
	if want := !probe.Before(base); p.ActiveAt(probe) != want {
		t.Fatalf("open-ended ActiveAt(%s) = %v", probe, p.ActiveAt(probe))
	}
}

// TestPackLevelLifecycleProp: a pack level is active exactly on [effectiveFrom, effectiveTo); Retire
// is accepted only for the same GTIN and a strictly newer version, never mutates the receiver, and
// the retired copy is active strictly before the retirement instant only.
func TestPackLevelLifecycleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
		hours := func(label string) time.Time {
			return base.Add(time.Duration(rapid.IntRange(-100, 100).Draw(t, label)) * time.Hour)
		}
		version := rapid.Int64Range(1, 5).Draw(t, "version")
		p, err := New("SKU-1", "CASE", "GTIN-1", 12, base, version)
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		gtin := rapid.SampledFrom([]string{"GTIN-1", "GTIN-2"}).Draw(t, "gtin")
		newVersion := rapid.Int64Range(0, 8).Draw(t, "newVersion")
		end := hours("end")
		retired, ok := p.Retire(gtin, end, newVersion)
		if want := gtin == "GTIN-1" && newVersion > version; ok != want {
			t.Fatalf("Retire(%s, v%d over v%d) = %v, want %v", gtin, newVersion, version, ok, want)
		}
		if p.EffectiveTo != nil || p.Version != version || (!ok && (retired.EffectiveTo != nil || retired.Version != version)) {
			t.Fatalf("Retire changed more than the copy: receiver %+v, copy %+v, accepted %v", p, retired, ok)
		}
		if ok {
			pbtCheckRetired(t, p, retired, base, end, hours("probe"))
		}
	})
}
