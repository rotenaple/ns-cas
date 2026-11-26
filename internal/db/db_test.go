package db

import (
	"path/filepath"
	"testing"
	"time"
)

func openTestDB(t *testing.T) *DB {
	t.Helper()
	d, err := Open(filepath.Join(t.TempDir(), "cas.db"))
	if err != nil {
		t.Skipf("analytics db unavailable (go-sqlite3 needs cgo): %v", err)
	}
	t.Cleanup(d.Close)
	return d
}

func writeTestLog(t *testing.T, d *DB, appliance string, at time.Time, reset, status int, latencyMs float64) {
	t.Helper()
	d.WriteLog(LogEntry{
		Token:              "tok",
		ApplianceID:        appliance,
		PriorityClass:      "P2_MEDIUM",
		QueuedAt:           at,
		AcquiredAt:         at,
		APISentAt:          at,
		APIRecvAt:          at,
		NSRemaining:        50,
		NSReset:            reset,
		StatusCode:         status,
		EstimatedLatencyMs: latencyMs,
		ExpectedRemaining:  50,
	})
}

func TestQuerySeriesAlignsToNSWindows(t *testing.T) {
	d := openTestDB(t)
	base := time.Unix(1_700_000_000, 0).UTC()
	now := base.Add(40 * time.Second)

	// Two adjacent NS windows, each using the full 50-request burst allowance.
	// The reset countdown puts the boundary at base+30 and base+60, which is
	// deliberately not aligned to a Unix minute.
	for i := 0; i < 50; i++ {
		writeTestLog(t, d, "a1", base.Add(5*time.Second), 25, 200, 100)
	}
	for i := 0; i < 50; i++ {
		writeTestLog(t, d, "a1", base.Add(35*time.Second), 25, 200, 100)
	}

	res, err := d.querySeries(2, 30, "", true, 50, now)
	if err != nil {
		t.Fatalf("querySeries: %v", err)
	}
	if !res.Aligned {
		t.Fatal("expected NS-aligned buckets")
	}
	if len(res.Points) != 2 {
		t.Fatalf("points = %d, want 2", len(res.Points))
	}
	if got := res.Points[0].T; got != base.Unix() {
		t.Errorf("first bucket = %d, want %d", got, base.Unix())
	}
	if got := res.Points[0].Requests; got != 50 {
		t.Errorf("first bucket requests = %d, want 50", got)
	}
	if got := res.Points[1].Requests; got != 50 {
		t.Errorf("second bucket requests = %d, want 50", got)
	}
}

func TestQuerySeriesExternalNeverExceedsQuotaFromJitterOrStaleLegacy(t *testing.T) {
	d := openTestDB(t)
	base := time.Unix(1_700_000_000, 0).UTC()
	now := base.Add(70 * time.Second)

	// Window 1: 50 CAS requests with +-1s ns_reset rounding jitter and bogus
	// historical implied_legacy_usage values; external must reconcile to 0.
	for i := 0; i < 50; i++ {
		rst := 25
		if i%5 == 0 {
			rst = 26
		}
		d.WriteLog(LogEntry{
			Token:              "tok",
			ApplianceID:        "a1",
			PriorityClass:      "P2_MEDIUM",
			QueuedAt:           base.Add(5 * time.Second),
			AcquiredAt:         base.Add(5 * time.Second),
			APISentAt:          base.Add(5 * time.Second),
			APIRecvAt:          base.Add(5 * time.Second),
			NSRemaining:        49 - i,
			NSReset:            rst,
			StatusCode:         200,
			EstimatedLatencyMs: 100,
			ImpliedLegacyUsage: 3, // stale bogus legacy count
		})
	}

	// Window 2: 12 CAS requests, lowest remaining = 28 -> 22 consumed total, 10 external.
	for i := 0; i < 12; i++ {
		d.WriteLog(LogEntry{
			Token:              "tok",
			ApplianceID:        "a2",
			PriorityClass:      "P2_MEDIUM",
			QueuedAt:           base.Add(35 * time.Second),
			AcquiredAt:         base.Add(35 * time.Second),
			APISentAt:          base.Add(35 * time.Second),
			APIRecvAt:          base.Add(35 * time.Second),
			NSRemaining:        39 - i,
			NSReset:            25,
			StatusCode:         200,
			EstimatedLatencyMs: 100,
		})
	}

	res, err := d.querySeries(3, 30, "", true, 50, now)
	if err != nil {
		t.Fatalf("querySeries: %v", err)
	}
	if res.Points[0].Requests != 50 || res.Points[0].External != 0 {
		t.Errorf("window 1 = req:%d ext:%d, want req:50 ext:0", res.Points[0].Requests, res.Points[0].External)
	}
	if res.Points[1].Requests != 12 || res.Points[1].External != 10 {
		t.Errorf("window 2 = req:%d ext:%d, want req:12 ext:10", res.Points[1].Requests, res.Points[1].External)
	}

	// Filtering to a1 must not misattribute a2's requests as external usage.
	filtered, err := d.querySeries(3, 30, "a1", true, 50, now)
	if err != nil {
		t.Fatalf("filtered querySeries: %v", err)
	}
	if filtered.Points[1].Requests != 0 || filtered.Points[1].External != 10 {
		t.Errorf("filtered window 2 = req:%d ext:%d, want req:0 ext:10", filtered.Points[1].Requests, filtered.Points[1].External)
	}
}

func TestQueryLatencySeriesSplitsSources(t *testing.T) {
	d := openTestDB(t)
	base := time.Unix(1_700_000_000, 0).UTC()

	writeTestLog(t, d, "a1", base.Add(5*time.Second), 25, 200, 100)
	writeTestLog(t, d, "b1", base.Add(6*time.Second), 24, 200, 300)
	writeTestLog(t, d, "a1", base.Add(35*time.Second), 25, 200, 200)
	writeTestLog(t, d, "b1", base.Add(36*time.Second), 24, 200, 400)

	res, err := d.QueryLatencySeries(base.Unix(), 2, 30, "", true)
	if err != nil {
		t.Fatalf("QueryLatencySeries: %v", err)
	}
	if len(res.Points) != 2 {
		t.Fatalf("points = %d, want 2", len(res.Points))
	}
	if got := res.Points[0].Count; got != 2 {
		t.Errorf("first bucket samples = %d, want 2", got)
	}
	if len(res.ByAppliance) != 2 {
		t.Fatalf("sources = %d, want 2", len(res.ByAppliance))
	}

	byID := make(map[string]ApplianceLatencySeries)
	for _, s := range res.ByAppliance {
		byID[s.ApplianceID] = s
	}
	a, ok := byID["a1"]
	if !ok {
		t.Fatal("missing a1 latency series")
	}
	if a.Samples[0] != 1 || a.Samples[1] != 1 {
		t.Errorf("a1 samples = %v, want [1 1]", a.Samples)
	}
	if a.P50Ms[0] != 100 || a.P50Ms[1] != 200 {
		t.Errorf("a1 p50 = %v, want [100 200]", a.P50Ms)
	}
}
