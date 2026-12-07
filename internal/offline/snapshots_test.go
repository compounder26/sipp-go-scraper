package offline

import (
	"context"
	"strings"
	"testing"
)

func TestExtendedInstant(t *testing.T) {
	for input, want := range map[string]any{
		"\x1c2026-10-20\x1f":                 "2026-10-19T17:00:00.000000+00:00",
		"2026-W43-1":                         "2026-10-18T17:00:00.000000+00:00",
		"2026W431":                           "2026-10-18T17:00:00.000000+00:00",
		"20261020T120000":                    "2026-10-20T05:00:00.000000+00:00",
		"2026-10-20T12:00:00+07:00:30":       "2026-10-20T04:59:30.000000+00:00",
		"2026-10-20💡12:00:00":                "2026-10-20T05:00:00.000000+00:00",
		"20261020T120000.123456789+070030.5": "2026-10-20T04:59:29.623456+00:00",
		"2026-10-20T12:00:00+00:00:00.5":     "2026-10-20T12:00:00.000000+00:00",
		"0000-01-01":                         nil,
		"2026-01-01T12:00:00+24:00":          nil,
		"2026-W54-1":                         nil,
		"9999-W52-6T12:00:00+23:59":          nil,
	} {
		if got := Instant(input); got != want {
			t.Errorf("Instant(%q)=%v want %v", input, got, want)
		}
	}
}

func TestSnapshotCutoffLimitAndCancellation(t *testing.T) {
	c := snapshotCase{caseRow: Row{"registration_date": "1900-01-01"}, latest: "9999-01-01T00:00:00.000000+00:00"}
	if _, err := snapshotCutoffs(context.Background(), c, "", 1); err == nil || !strings.Contains(err.Error(), "4096") {
		t.Fatalf("unbounded landmark generation: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := snapshotCutoffs(ctx, c, "", 1); err != context.Canceled {
		t.Fatalf("canceled generator returned %v", err)
	}
}
