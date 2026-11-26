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

	res, err := d.querySeries(2, 30, "", true, now)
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
