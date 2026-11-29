// Package dashboard serves read-only analytics pages and JSON API endpoints.
package dashboard

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rotenaple/ns-cas/internal/db"
	"github.com/rotenaple/ns-cas/internal/handlers"
	"github.com/rotenaple/ns-cas/internal/nation"
	"github.com/rotenaple/ns-cas/internal/state"
)

// RegisterRoutes wires dashboard routes.
func RegisterRoutes(mux *http.ServeMux, database *db.DB, eng *handlers.Engine, st *state.State) {
	h := &dashHandler{
		db:    database,
		eng:   eng,
		state: st,
		cache: make(map[string]cachedAnalytics),
	}
	mux.HandleFunc("/dashboard", h.serveDashboard)
	mux.HandleFunc("/dashboard/", h.serveDashboard)
	mux.HandleFunc("/api/logs", h.apiLogs)
	mux.HandleFunc("/api/windows", h.apiWindows)
	mux.HandleFunc("/api/anomalies", h.apiAnomalies)
	mux.HandleFunc("/api/stats", h.apiStats)
	mux.HandleFunc("/api/analytics", h.apiAnalytics)
	mux.HandleFunc("/api/events", h.serveEvents)
}

type dashHandler struct {
	db    *db.DB
	eng   *handlers.Engine
	state *state.State

	cacheMu sync.Mutex
	cache   map[string]cachedAnalytics
}

// liveStateJSON is the live state shared by HTML template and SSE events.
type liveStateJSON struct {
	LocalRemaining     int    `json:"remaining"`
	InFlight           int    `json:"inFlight"`
	Available          int    `json:"available"`
	QueueDepth         int    `json:"queueDepth"`
	LostQuotaSlots     int    `json:"lostQuotaSlots"`
	LockdownActive     bool   `json:"lockdownActive"`
	LockdownDisplay    string `json:"lockdownDisplay"`
	WindowDisplay      string `json:"windowDisplay"`
	WindowAccuracy     string `json:"windowAccuracy"`
	WindowEndUnix      int64  `json:"windowEndUnix"`
	WindowStartUnix    int64  `json:"windowStartUnix"`
	WindowSec          int    `json:"windowSec"`
	BucketLimit        int    `json:"bucketLimit"`
	P1Remaining        int    `json:"p1Remaining"`
	P2Remaining        int    `json:"p2Remaining"`
	P3Remaining        int    `json:"p3Remaining"`
	P1Allocated        int    `json:"p1Allocated"`
	P2Allocated        int    `json:"p2Allocated"`
	P3Allocated        int    `json:"p3Allocated"`
	SharedRemaining    int    `json:"sharedRemaining"`
	SharedAllocated    int    `json:"sharedAllocated"`
	SustainedUsed      int    `json:"sustainedUsed"`
	SustainedLimit     int    `json:"sustainedLimit"`
	SustainedBaseline  int    `json:"sustainedBaseline"`
	SustainedRemaining int    `json:"sustainedRemaining"`
	SustainedWindowSec int    `json:"sustainedWindowSec"`
	Penalties          int    `json:"penalties"`
}

// leaseRow is the dashboard-friendly view of a per-nation auth lease.
type leaseRow struct {
	Nation    string
	Consumer  string
	Instance  string
	Action    string
	Acquired  string
	Expires   string
	Remaining string
}

func leaseRows(leases []nation.Lease) []leaseRow {
	out := make([]leaseRow, 0, len(leases))
	now := time.Now()
	for _, l := range leases {
		remaining := l.ExpiresAt.Sub(now)
		if remaining < 0 {
			remaining = 0
		}
		out = append(out, leaseRow{
			Nation:    l.Nation,
			Consumer:  l.ApplianceID,
			Instance:  l.InstanceID,
			Action:    l.Action,
			Acquired:  l.AcquiredAt.Local().Format("02 Jan 15:04:05"),
			Expires:   l.ExpiresAt.Local().Format("02 Jan 15:04:05"),
			Remaining: remaining.Round(time.Second).String(),
		})
	}
	return out
}

func (h *dashHandler) buildLiveState() liveStateJSON {
	h.state.Lock()
	defer h.state.Unlock()

	avail := h.state.Available()

	windowDisplay := ""
	windowAccuracy := ""
	windowEndUnix := int64(0)
	windowStartUnix := int64(0)
	if !h.state.Calibrated {
		windowDisplay = "—"
	} else if h.state.WindowActive {
		windowEndUnix = h.state.WindowEndTime.UnixMilli()
		windowStartUnix = h.state.WindowStartTime.UnixMilli()
		remaining := time.Until(h.state.WindowEndTime)
		if remaining < 0 {
			remaining = 0
		}
		windowDisplay = fmt.Sprintf("%ds", int(remaining.Seconds()))
		// The window shown here is how long the reported ratelimit-remaining stays
		// trustworthy, taken from ratelimit-policy's w=. It comes from NS, so it is
		// worth saying so — a CAS-invented window would not be.
		windowAccuracy = "ns"
	} else {
		windowDisplay = "N/A"
	}

	lockdownDisplay := "None"
	if h.state.LockdownActive {
		lockdownDisplay = "429 — until " + h.state.LockdownUntil.Local().Format("15:04:05 MST")
	}

	sustainedRemaining := h.state.SustainedLimit - h.state.SustainedUsed
	if sustainedRemaining < 0 {
		sustainedRemaining = 0
	}

	return liveStateJSON{
		LocalRemaining:     h.state.LocalRemaining,
		InFlight:           h.state.InFlight,
		Available:          avail,
		QueueDepth:         h.eng.Queue.Len(),
		LostQuotaSlots:     h.state.LostQuotaSlots,
		LockdownActive:     h.state.LockdownActive,
		LockdownDisplay:    lockdownDisplay,
		WindowDisplay:      windowDisplay,
		WindowAccuracy:     windowAccuracy,
		WindowEndUnix:      windowEndUnix,
		WindowStartUnix:    windowStartUnix,
		WindowSec:          h.state.PolicyWindow(),
		BucketLimit:        h.state.BucketLimit,
		P1Remaining:        h.state.ClassRemaining[state.PriorityHigh],
		P2Remaining:        h.state.ClassRemaining[state.PriorityMedium],
		P3Remaining:        h.state.ClassRemaining[state.PriorityLow],
		P1Allocated:        h.state.ClassAllocated[state.PriorityHigh],
		P2Allocated:        h.state.ClassAllocated[state.PriorityMedium],
		P3Allocated:        h.state.ClassAllocated[state.PriorityLow],
		SharedRemaining:    h.state.SharedRemaining,
		SharedAllocated:    h.state.SharedAllocated,
		SustainedUsed:      h.state.SustainedUsed,
		SustainedLimit:     h.state.SustainedLimit,
		SustainedBaseline:  h.state.Config().SustainedLimit,
		SustainedRemaining: sustainedRemaining,
		SustainedWindowSec: h.state.SustainedWindowSec,
		Penalties:          h.state.Penalties,
	}
}

// ---- HTML dashboard ----

//go:embed template.html
var dashboardHTML string

var dashTmpl = template.Must(template.New("dash").Funcs(template.FuncMap{
	"derefInt": func(p *int) int {
		if p == nil {
			return 0
		}
		return *p
	},
	"derefFloat": func(p *float64) float64 {
		if p == nil {
			return 0
		}
		return *p
	},
	// pct turns a remaining/allocated pair into a meter width.
	"pct": func(v, max int) float64 {
		if max <= 0 {
			return 0
		}
		p := float64(v) / float64(max) * 100
		if p < 0 {
			return 0
		}
		if p > 100 {
			return 100
		}
		return p
	},
	// latPct sizes the inline latency bar in the request table.
	"latPct": func(p *float64) float64 {
		if p == nil {
			return 0
		}
		v := *p / 1000 * 100
		if v < 0 {
			return 0
		}
		if v > 100 {
			return 100
		}
		return v
	},
	"commas": func(n int64) string {
		s := strconv.FormatInt(n, 10)
		neg := strings.HasPrefix(s, "-")
		if neg {
			s = s[1:]
		}
		for i := len(s) - 3; i > 0; i -= 3 {
			s = s[:i] + "," + s[i:]
		}
		if neg {
			return "-" + s
		}
		return s
	},
	"humanize": func(s string) string {
		return strings.ReplaceAll(s, "_", " ")
	},
	// clock renders a stored RFC3339 timestamp in the server's local zone.
	"clock": func(s string) string {
		if s == "" {
			return "—"
		}
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return s
		}
		return t.Local().Format("02 Jan 15:04:05")
	},
}).Parse(dashboardHTML))

func (h *dashHandler) serveDashboard(w http.ResponseWriter, r *http.Request) {
	applianceFilter := r.URL.Query().Get("appliance")
	now := time.Now()
	p1m, _ := h.db.QueryStatsSince(now.Add(-1*time.Minute), applianceFilter)
	p1h, _ := h.db.QueryStatsSince(now.Add(-1*time.Hour), applianceFilter)
	p1d, _ := h.db.QueryStatsSince(now.Add(-24*time.Hour), applianceFilter)
	p30d, _ := h.db.QueryStatsSince(now.Add(-720*time.Hour), applianceFilter)
	logs, _ := h.db.QueryRecentLogs(50)
	windows, _ := h.db.QueryRecentWindows(20)
	anomalies, _ := h.db.QueryRecentAnomalies(20)
	appliances, _ := h.db.QueryDistinctAppliances()

	liveState := h.buildLiveState()

	type period struct {
		Label          string
		Secs           float64
		Stats          db.PeriodStats
		ThroughputExcl float64 // requests /30s excluding external consumption
		ThroughputIncl float64 // (requests+legacy) /30s including external consumption
		ThroughputPct  float64 // bar width relative to the busiest period
	}
	periods := []period{
		{"1m", 60, p1m, 0, 0, 0},
		{"1h", 3600, p1h, 0, 0, 0},
		{"1d", 86400, p1d, 0, 0, 0},
		{"30d", 2592000, p30d, 0, 0, 0},
	}
	maxThroughput := 0.0
	for i := range periods {
		windows := periods[i].Secs / 30
		if windows > 0 {
			periods[i].ThroughputExcl = float64(periods[i].Stats.TotalRequests) / windows
			periods[i].ThroughputIncl = float64(periods[i].Stats.TotalRequests+periods[i].Stats.TotalLegacyUsage) / windows
		}
		if periods[i].ThroughputExcl > maxThroughput {
			maxThroughput = periods[i].ThroughputExcl
		}
	}
	if maxThroughput > 0 {
		for i := range periods {
			periods[i].ThroughputPct = periods[i].ThroughputExcl / maxThroughput * 100
		}
	}

	var leases []nation.Lease
	if h.eng != nil && h.eng.Nations != nil {
		leases = h.eng.Nations.Leases()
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
		GeneratedAt:     time.Now().Format("02 Jan 2006 15:04:05 MST"),
		Live:            liveState,
		Periods:         periods,
		Logs:            logs,
		Windows:         windows,
		Anomalies:       anomalies,
		Appliances:      appliances,
		ApplianceFilter: applianceFilter,
		Leases:          leaseRows(leases),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := dashTmpl.Execute(w, data); err != nil {
		log.Printf("[dashboard] template error: %v", err)
	}
}

// quotaLimit returns the burst allowance the chart should draw as its ceiling.
func (h *dashHandler) quotaLimit() int {
	h.state.Lock()
	defer h.state.Unlock()
	if h.state.BucketLimit > 0 {
		return h.state.BucketLimit
	}
	return h.state.Config().BucketLimit
}

// ---- Graphical analytics API ----

type analyticsRange struct {
	Buckets   int
	BucketSec int64
	Label     string
}

var analyticsRanges = map[string]analyticsRange{
	"1h":  {120, 30, "Last hour"},
	"6h":  {72, 300, "Last 6 hours"},
	"24h": {96, 900, "Last 24 hours"},
	"7d":  {84, 7200, "Last 7 days"},
	"30d": {120, 21600, "Last 30 days"},
}

type analyticsResponse struct {
	Range         string                      `json:"range"`
	Label         string                      `json:"label"`
	BucketSeconds int64                       `json:"bucketSeconds"`
	WindowSeconds int64                       `json:"windowSeconds"`
	Aligned       bool                        `json:"aligned"`
	QuotaLimit    int                         `json:"quotaLimit"`
	Start         int64                       `json:"start"`
	End           int64                       `json:"end"`
	Points        []db.SeriesPoint            `json:"points"`
	Consumers     []db.ConsumerSeries         `json:"consumers"`
	Latency       []db.ApplianceLatencySeries `json:"latencySources"`
	Appliances    []db.ApplianceStat          `json:"appliances"`
	Statuses      db.StatusBreakdown          `json:"statuses"`
	TotalRequests int64                       `json:"totalRequests"`
	TotalExternal int64                       `json:"totalExternal"`
	TotalErrors   int64                       `json:"totalErrors"`
	AvgLatencyMs  float64                     `json:"avgLatencyMs"`
	PeakRequests  int64                       `json:"peakRequests"`
}

type cachedAnalytics struct {
	at   time.Time
	data analyticsResponse
}

const analyticsCacheTTL = 10 * time.Second

func (h *dashHandler) apiAnalytics(w http.ResponseWriter, r *http.Request) {
	rngKey := r.URL.Query().Get("range")
	rng, ok := analyticsRanges[rngKey]
	if !ok {
		rngKey = "1h"
		rng = analyticsRanges[rngKey]
	}
	appliance := r.URL.Query().Get("appliance")
	cacheKey := rngKey + "|" + appliance

	// Long ranges are expensive to scan (the percentile pass sorts each bucket),
	// so let them age longer; a 30-day trend does not need second-level freshness.
	ttl := analyticsCacheTTL
	switch rngKey {
	case "24h":
		ttl = time.Minute
	case "7d":
		ttl = 2 * time.Minute
	case "30d":
		ttl = 5 * time.Minute
	}

	h.cacheMu.Lock()
	if c, hit := h.cache[cacheKey]; hit && time.Since(c.at) < ttl {
		h.cacheMu.Unlock()
		writeJSON(w, c.data)
		return
	}
	h.cacheMu.Unlock()

	quotaLimit := h.quotaLimit()
	alignNS := rng.BucketSec == db.NSWindowSeconds
	series, err := h.db.QuerySeries(rng.Buckets, rng.BucketSec, appliance, alignNS, quotaLimit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	points := series.Points
	if len(points) == 0 {
		writeJSON(w, analyticsResponse{
			Range:         rngKey,
			Label:         rng.Label,
			BucketSeconds: rng.BucketSec,
			WindowSeconds: db.NSWindowSeconds,
			QuotaLimit:    quotaLimit,
		})
		return
	}
	since := time.Unix(points[0].T, 0).UTC()
	apps, err := h.db.QueryApplianceStats(since, appliance)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	statuses, err := h.db.QueryStatusBreakdown(since, appliance)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	latency, err := h.db.QueryLatencySeries(points[0].T, len(points), rng.BucketSec, appliance, series.Aligned)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	for i := range points {
		if i < len(latency.Points) {
			points[i].P50Ms = latency.Points[i].P50Ms
			points[i].P95Ms = latency.Points[i].P95Ms
			points[i].MaxMs = latency.Points[i].MaxMs
		}
	}

	resp := analyticsResponse{
		Range:         rngKey,
		Label:         rng.Label,
		BucketSeconds: rng.BucketSec,
		WindowSeconds: db.NSWindowSeconds,
		Aligned:       series.Aligned,
		QuotaLimit:    quotaLimit,
		Start:         points[0].T,
		End:           points[len(points)-1].T + rng.BucketSec,
		Points:        points,
		Consumers:     series.Consumers,
		Latency:       latency.ByAppliance,
		Appliances:    apps,
		Statuses:      statuses,
	}
	var latencyWeighted float64
	var latencyRequests int64
	for _, p := range points {
		resp.TotalRequests += p.Requests
		resp.TotalExternal += p.External
		resp.TotalErrors += p.Errors
		// A bucket with no measured latency (0) must not drag the average down.
		if p.LatencyMs > 0 {
			latencyWeighted += p.LatencyMs * float64(p.Requests)
			latencyRequests += p.Requests
		}
		if used := p.Requests + p.External; used > resp.PeakRequests {
			resp.PeakRequests = used
		}
	}
	if latencyRequests > 0 {
		resp.AvgLatencyMs = latencyWeighted / float64(latencyRequests)
	}

	h.cacheMu.Lock()
	if len(h.cache) > 64 {
		h.cache = make(map[string]cachedAnalytics)
	}
	h.cache[cacheKey] = cachedAnalytics{at: time.Now(), data: resp}
	h.cacheMu.Unlock()

	writeJSON(w, resp)
}

// ---- JSON API ----

func (h *dashHandler) apiLogs(w http.ResponseWriter, r *http.Request) {
	n := queryIntDefault(r, "n", 100)
	rows, err := h.db.QueryRecentLogs(n)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, rows)
}

func (h *dashHandler) apiWindows(w http.ResponseWriter, r *http.Request) {
	n := queryIntDefault(r, "n", 50)
	rows, err := h.db.QueryRecentWindows(n)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, rows)
}

func (h *dashHandler) apiAnomalies(w http.ResponseWriter, r *http.Request) {
	n := queryIntDefault(r, "n", 50)
	rows, err := h.db.QueryRecentAnomalies(n)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, rows)
}

func (h *dashHandler) apiStats(w http.ResponseWriter, _ *http.Request) {
	stats, err := h.db.QueryStats()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, stats)
}

func (h *dashHandler) serveEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	id, ch := h.eng.Notifier.Subscribe()
	defer h.eng.Notifier.Unsubscribe(id)

	data, _ := json.Marshal(h.buildLiveState())
	fmt.Fprintf(w, "event: live\ndata: %s\n\n", data)
	flusher.Flush()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ch:
			data, _ = json.Marshal(h.buildLiveState())
			fmt.Fprintf(w, "event: live\ndata: %s\n\n", data)
			flusher.Flush()
		case <-ticker.C:
			fmt.Fprintf(w, ": heartbeat\n\n")
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("[dashboard] json encode: %v", err)
	}
}

func queryIntDefault(r *http.Request, key string, def int) int {
	if s := r.URL.Query().Get(key); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			return n
		}
	}
	return def
}
