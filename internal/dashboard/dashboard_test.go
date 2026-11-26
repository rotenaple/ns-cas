package dashboard

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/rotenaple/ns-cas/internal/db"
	"github.com/rotenaple/ns-cas/internal/state"
)

func TestAPIAnalyticsReturnsAlignedBucketsAndLatencySources(t *testing.T) {
	database, err := db.Open(filepath.Join(t.TempDir(), "cas.db"))
	if err != nil {
		t.Skipf("analytics db unavailable (go-sqlite3 needs cgo): %v", err)
	}
	t.Cleanup(database.Close)

	now := time.Now().UTC()
	database.WriteLog(db.LogEntry{
		Token:              "tok",
		ApplianceID:        "a1",
		PriorityClass:      "P2_MEDIUM",
		QueuedAt:           now.Add(-5 * time.Second),
		AcquiredAt:         now.Add(-5 * time.Second),
		APISentAt:          now.Add(-5 * time.Second),
		APIRecvAt:          now.Add(-4 * time.Second),
		NSRemaining:        49,
		NSReset:            4,
		StatusCode:         200,
		EstimatedLatencyMs: 100,
		ExpectedRemaining:  50,
	})

	st := state.New(state.DefaultConfig())
	h := &dashHandler{
		db:    database,
		state: st,
		cache: make(map[string]cachedAnalytics),
	}
	rec := httptest.NewRecorder()
	h.apiAnalytics(rec, httptest.NewRequest("GET", "/api/analytics?range=1h", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	var resp analyticsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.BucketSeconds != 30 {
		t.Errorf("bucketSeconds = %d, want 30", resp.BucketSeconds)
	}
	if !resp.Aligned {
		t.Error("expected NS-aligned buckets")
	}
	if resp.QuotaLimit != 50 {
		t.Errorf("quotaLimit = %d, want 50", resp.QuotaLimit)
	}
	if len(resp.Latency) != 1 || resp.Latency[0].ApplianceID != "a1" {
		t.Fatalf("latencySources = %#v, want a1", resp.Latency)
	}
}
