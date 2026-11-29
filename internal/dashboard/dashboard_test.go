package dashboard

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/rotenaple/ns-cas/internal/db"
	"github.com/rotenaple/ns-cas/internal/state"
)

func TestFaviconIsEmbeddedAndServed(t *testing.T) {
	h := &dashHandler{}
	rec := httptest.NewRecorder()
	h.serveFavicon(rec, httptest.NewRequest("GET", "/favicon.svg", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "image/svg+xml" {
		t.Errorf("Content-Type = %q, want image/svg+xml", got)
	}
	if body := rec.Body.String(); !strings.Contains(body, "<svg") || !strings.Contains(body, "viewBox") {
		t.Errorf("favicon body is not an SVG: %q", body)
	}
}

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

// TestDashboardKeepsLegacyScraperMarkup locks in the HTML contract used by
// external consumers such as the wallpaper-engine dashboard:
//
//	[data-field="available"] .v
//	[data-field="window"] .v
//	table .stat-val cells in the "Statistics" card
//
// The visual dashboard rewrite renamed these to [data-v] / .num and silently
// broke those clients. Keep the legacy aliases even if the new markup changes
// again.
func TestDashboardKeepsLegacyScraperMarkup(t *testing.T) {
	type period struct {
		Label          string
		Secs           float64
		Stats          db.PeriodStats
		ThroughputExcl float64
		ThroughputIncl float64
		ThroughputPct  float64
	}
	data := struct {
		GeneratedAt     string
		Live            liveStateJSON
		Periods         []period
		Logs            []db.RecentLog
		Windows         []db.WindowRow
		Anomalies       []db.AnomalyRow
		Appliances      []string
		ApplianceFilter string
		Leases          []leaseRow
	}{
		GeneratedAt: "test",
		Live: liveStateJSON{
			Available:     7,
			WindowDisplay: "12s",
			WindowSec:     30,
			BucketLimit:   50,
		},
		Periods: []period{
			{Label: "1m", Stats: db.PeriodStats{TotalRequests: 1}},
			{Label: "1h"},
			{Label: "1d"},
			{Label: "30d"},
		},
		Appliances:      []string{"scrapper_alpha", "other_appliance"},
		ApplianceFilter: "scrapper_alpha",
		Leases: []leaseRow{{
			Nation: "nation_x", Consumer: "scrapper_alpha", Instance: "run-1",
			Action: "cards", Acquired: "now", Expires: "later", Remaining: "1m",
		}},
	}

	var buf bytes.Buffer
	if err := dashTmpl.Execute(&buf, data); err != nil {
		t.Fatalf("render dashboard: %v", err)
	}
	body := buf.String()

	if !regexp.MustCompile(`(?s)<div class="kpi" data-field="window">.*?<span class="[^"]*\bv\b[^"]*" data-countdown>`).MatchString(body) {
		t.Error("window KPI no longer exposes [data-field=window] .v")
	}
	if !regexp.MustCompile(`(?s)<div class="kpi" data-field="available">.*?<div class="[^"]*\bv\b[^"]*" data-v>`).MatchString(body) {
		t.Error("available KPI no longer exposes [data-field=available] .v")
	}

	const statCells = 8 * 4 // 8 metric rows x 4 periods (1m, 1h, 1d, 30d)
	if got := len(regexp.MustCompile(`<td class="[^"]*\bstat-val\b[^"]*">`).FindAllString(body, -1)); got != statCells {
		t.Errorf("statistics table has %d .stat-val cells, want %d", got, statCells)
	}

	if !strings.Contains(body, `<option value="scrapper_alpha" selected>`) {
		t.Error("appliance filter did not select the requested appliance")
	}
	for _, want := range []string{"Active nation leases", "nation_x", "run-1", "cards"} {
		if !strings.Contains(body, want) {
			t.Errorf("lease table missing %q", want)
		}
	}
}
