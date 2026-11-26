// Package db manages the SQLite analytics database.
// It runs in WAL mode so background writes do not block the hot read path.
package db

import (
	"database/sql"
	"fmt"
	"log"
	"sort"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

const schema = `
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS api_logs (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    token                 TEXT NOT NULL,
    appliance_id          TEXT NOT NULL,
    priority_class        TEXT NOT NULL,
    queued_at             TIMESTAMP NOT NULL,
    acquired_at           TIMESTAMP NOT NULL,
    api_sent_at           TIMESTAMP,
    api_recv_at           TIMESTAMP,
    ns_remaining          INTEGER,
    ns_reset              INTEGER,
    status_code           INTEGER,
    estimated_latency_ms  REAL,
    expected_remaining    INTEGER,
    implied_legacy_usage  INTEGER
);

CREATE INDEX IF NOT EXISTS idx_logs_recv  ON api_logs(api_recv_at);
CREATE INDEX IF NOT EXISTS idx_logs_token ON api_logs(token);

CREATE TABLE IF NOT EXISTS window_log (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    window_start   TIMESTAMP NOT NULL,
    window_end     TIMESTAMP NOT NULL,
    detected_via   TEXT NOT NULL,
    trigger_token  TEXT,
    logged_at      TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS anomaly_log (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type   TEXT NOT NULL,
    appliance_id TEXT,
    token        TEXT,
    detail       TEXT,
    logged_at    TIMESTAMP NOT NULL
);
`

// DB wraps *sql.DB with prepared statements for hot-path inserts.
type DB struct {
	db            *sql.DB
	insertLog     *sql.Stmt
	insertWindow  *sql.Stmt
	insertAnomaly *sql.Stmt
}

// Open opens (or creates) the SQLite database at the given path and runs migrations.
func Open(path string) (*DB, error) {
	raw, err := sql.Open("sqlite3", fmt.Sprintf("file:%s?cache=shared&mode=rwc&_journal_mode=WAL", path))
	if err != nil {
		return nil, fmt.Errorf("sqlite open: %w", err)
	}
	// Single writer to avoid SQLITE_BUSY contention; reads can still be concurrent.
	raw.SetMaxOpenConns(1)

	if _, err := raw.Exec(schema); err != nil {
		return nil, fmt.Errorf("schema migration: %w", err)
	}

	insertLog, err := raw.Prepare(`
		INSERT INTO api_logs (
			token, appliance_id, priority_class,
			queued_at, acquired_at, api_sent_at, api_recv_at,
			ns_remaining, ns_reset, status_code,
			estimated_latency_ms, expected_remaining, implied_legacy_usage
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
	`)
	if err != nil {
		return nil, fmt.Errorf("prepare insertLog: %w", err)
	}

	insertWindow, err := raw.Prepare(`
		INSERT INTO window_log (window_start, window_end, detected_via, trigger_token, logged_at)
		VALUES (?,?,?,?,?)
	`)
	if err != nil {
		return nil, fmt.Errorf("prepare insertWindow: %w", err)
	}

	insertAnomaly, err := raw.Prepare(`
		INSERT INTO anomaly_log (event_type, appliance_id, token, detail, logged_at)
		VALUES (?,?,?,?,?)
	`)
	if err != nil {
		return nil, fmt.Errorf("prepare insertAnomaly: %w", err)
	}

	log.Printf("[db] opened %s", path)
	return &DB{db: raw, insertLog: insertLog, insertWindow: insertWindow, insertAnomaly: insertAnomaly}, nil
}

// Close closes all prepared statements and the underlying DB.
func (d *DB) Close() {
	d.insertLog.Close()
	d.insertWindow.Close()
	d.insertAnomaly.Close()
	d.db.Close()
}

// LogEntry is the data written for each completed API request.
type LogEntry struct {
	Token              string
	ApplianceID        string
	PriorityClass      string
	QueuedAt           time.Time
	AcquiredAt         time.Time
	APISentAt          time.Time
	APIRecvAt          time.Time
	NSRemaining        int
	NSReset            int
	StatusCode         int
	EstimatedLatencyMs float64
	ExpectedRemaining  int
	ImpliedLegacyUsage int
}

// WriteLog persists a completed request record. It is called from a background goroutine.
func (d *DB) WriteLog(e LogEntry) {
	_, err := d.insertLog.Exec(
		e.Token, e.ApplianceID, e.PriorityClass,
		e.QueuedAt.UTC(), e.AcquiredAt.UTC(),
		nullableTime(e.APISentAt), nullableTime(e.APIRecvAt),
		e.NSRemaining, e.NSReset, e.StatusCode,
		e.EstimatedLatencyMs, e.ExpectedRemaining, e.ImpliedLegacyUsage,
	)
	if err != nil {
		log.Printf("[db] WriteLog error: %v", err)
	}
}

// WindowEntry describes a detected rate-limit window boundary.
type WindowEntry struct {
	WindowStart  time.Time
	WindowEnd    time.Time
	DetectedVia  string
	TriggerToken string
}

// WriteWindow persists a window detection event.
func (d *DB) WriteWindow(e WindowEntry) {
	_, err := d.insertWindow.Exec(
		e.WindowStart.UTC(), e.WindowEnd.UTC(),
		e.DetectedVia, e.TriggerToken,
		time.Now().UTC(),
	)
	if err != nil {
		log.Printf("[db] WriteWindow error: %v", err)
	}
}

// WriteAnomaly records an unexpected event (expired ticket, unmatched token, etc.).
func (d *DB) WriteAnomaly(eventType, applianceID, token, detail string) {
	_, err := d.insertAnomaly.Exec(eventType, applianceID, token, detail, time.Now().UTC())
	if err != nil {
		log.Printf("[db] WriteAnomaly error: %v", err)
	}
}

// nullableTime returns nil for zero time values so SQLite stores NULL.
func nullableTime(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

// ---- Dashboard query types ----

// RecentLog is a row returned by the dashboard's recent-requests query.
type RecentLog struct {
	ID                 int64
	Token              string
	ApplianceID        string
	PriorityClass      string
	QueuedAt           string
	AcquiredAt         string
	APISentAt          string
	APIRecvAt          string
	NSRemaining        *int
	NSReset            *int
	StatusCode         *int
	EstimatedLatencyMs *float64
	ExpectedRemaining  *int
	ImpliedLegacyUsage *int
}

// QueryRecentLogs returns the n most recent rows from api_logs.
func (d *DB) QueryRecentLogs(n int) ([]RecentLog, error) {
	rows, err := d.db.Query(`
		SELECT id, token, appliance_id, priority_class,
		       queued_at, acquired_at,
		       COALESCE(api_sent_at,''), COALESCE(api_recv_at,''),
		       ns_remaining, ns_reset, status_code,
		       estimated_latency_ms, expected_remaining, implied_legacy_usage
		FROM api_logs
		ORDER BY id DESC
		LIMIT ?`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []RecentLog
	for rows.Next() {
		var r RecentLog
		if err := rows.Scan(
			&r.ID, &r.Token, &r.ApplianceID, &r.PriorityClass,
			&r.QueuedAt, &r.AcquiredAt, &r.APISentAt, &r.APIRecvAt,
			&r.NSRemaining, &r.NSReset, &r.StatusCode,
			&r.EstimatedLatencyMs, &r.ExpectedRemaining, &r.ImpliedLegacyUsage,
		); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// WindowRow is a row from window_log.
type WindowRow struct {
	ID           int64
	WindowStart  string
	WindowEnd    string
	DetectedVia  string
	TriggerToken string
	LoggedAt     string
}

// QueryRecentWindows returns the n most recent window detections.
func (d *DB) QueryRecentWindows(n int) ([]WindowRow, error) {
	rows, err := d.db.Query(`
		SELECT id, window_start, window_end, detected_via,
		       COALESCE(trigger_token,''), logged_at
		FROM window_log
		ORDER BY id DESC
		LIMIT ?`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []WindowRow
	for rows.Next() {
		var r WindowRow
		if err := rows.Scan(&r.ID, &r.WindowStart, &r.WindowEnd,
			&r.DetectedVia, &r.TriggerToken, &r.LoggedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// AnomalyRow is a row from anomaly_log.
type AnomalyRow struct {
	ID          int64
	EventType   string
	ApplianceID string
	Token       string
	Detail      string
	LoggedAt    string
}

// QueryRecentAnomalies returns the n most recent anomaly records.
func (d *DB) QueryRecentAnomalies(n int) ([]AnomalyRow, error) {
	rows, err := d.db.Query(`
		SELECT id, event_type, COALESCE(appliance_id,''), COALESCE(token,''),
		       COALESCE(detail,''), logged_at
		FROM anomaly_log
		ORDER BY id DESC
		LIMIT ?`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []AnomalyRow
	for rows.Next() {
		var r AnomalyRow
		if err := rows.Scan(&r.ID, &r.EventType, &r.ApplianceID,
			&r.Token, &r.Detail, &r.LoggedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Stats aggregates headline numbers for the dashboard.
type Stats struct {
	TotalRequests    int64
	TotalLegacyUsage int64
	Total429s        int64
	Total4xx         int64
	Total5xx         int64
	AvgLatencyMs     float64
}

// QueryStats computes all-time headline stats.
func (d *DB) QueryStats() (Stats, error) {
	var s Stats
	row := d.db.QueryRow(`
		SELECT
			COUNT(*),
			COALESCE(SUM(implied_legacy_usage),0),
			COALESCE(SUM(CASE WHEN status_code=429   THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status_code>=400 AND status_code<500 AND status_code!=429 THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status_code>=500 AND status_code<600 THEN 1 ELSE 0 END),0),
			COALESCE(AVG(estimated_latency_ms),0)
		FROM api_logs`)
	if err := row.Scan(&s.TotalRequests, &s.TotalLegacyUsage, &s.Total429s, &s.Total4xx, &s.Total5xx, &s.AvgLatencyMs); err != nil {
		return s, err
	}
	return s, nil
}

// PeriodStats are stats scoped to a time window.
type PeriodStats struct {
	TotalRequests    int64
	Total429s        int64
	Total4xx         int64
	Total5xx         int64
	TotalLegacyUsage int64
	AvgLatencyMs     float64
}

// QueryStatsSince computes stats for entries at or after since.
// If appliance is non-empty, results are filtered to that appliance only.
func (d *DB) QueryStatsSince(since time.Time, appliance string) (PeriodStats, error) {
	var s PeriodStats
	query := `
		SELECT
			COUNT(*),
			COALESCE(SUM(CASE WHEN status_code=429   THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status_code>=400 AND status_code<500 AND status_code!=429 THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status_code>=500 AND status_code<600 THEN 1 ELSE 0 END),0),
			COALESCE(SUM(implied_legacy_usage),0),
			COALESCE(AVG(estimated_latency_ms),0)
		FROM api_logs WHERE api_recv_at >= ?`
	args := []interface{}{since.UTC()}
	if appliance != "" {
		query += " AND appliance_id = ?"
		args = append(args, appliance)
	}
	row := d.db.QueryRow(query, args...)
	if err := row.Scan(&s.TotalRequests, &s.Total429s, &s.Total4xx, &s.Total5xx, &s.TotalLegacyUsage, &s.AvgLatencyMs); err != nil {
		return s, err
	}
	return s, nil
}

// QueryDistinctAppliances returns all distinct appliance IDs from api_logs.
func (d *DB) QueryDistinctAppliances() ([]string, error) {
	rows, err := d.db.Query(`SELECT DISTINCT appliance_id FROM api_logs ORDER BY appliance_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// ---- Graphical dashboard queries ----

// NSWindowSeconds is the burst allocation period reported by NationStates.
// It is the natural bucket width for quota-accurate graphs.
const NSWindowSeconds int64 = 30

// SeriesPoint is one bucket in the request-volume time series.
type SeriesPoint struct {
	T         int64   `json:"t"` // bucket start, unix seconds
	Requests  int64   `json:"requests"`
	External  int64   `json:"external"`  // quota consumed by uncoordinated clients
	Errors    int64   `json:"errors"`    // total non-2xx in this bucket
	Throttled int64   `json:"throttled"` // 429 from NationStates
	Client    int64   `json:"client"`    // 4xx other than 429
	Server    int64   `json:"server"`    // 5xx
	Unknown   int64   `json:"unknown"`   // no response / unexpected status
	LatencyMs float64 `json:"latencyMs"`
	P50Ms     float64 `json:"p50Ms"`
	P95Ms     float64 `json:"p95Ms"`
	MaxMs     float64 `json:"maxMs"`
}

// ConsumerSeries is one appliance's per-bucket request counts, aligned with the
// Points slice it is returned alongside.
type ConsumerSeries struct {
	ApplianceID string  `json:"id"`
	Requests    []int64 `json:"requests"`
}

// SeriesResult is a request-volume time series plus its per-consumer breakdown.
type SeriesResult struct {
	Points    []SeriesPoint
	Consumers []ConsumerSeries
	Aligned   bool // buckets follow the NS reset phase instead of the Unix epoch
}

// maxConsumerSeries caps how many appliance series are returned. The smallest
// appliances are folded into an "other" series so the stacked chart stays
// readable; the appliance activity card still shows every appliance.
const maxConsumerSeries = 8

// bucketStart returns the start of the bucket containing v. When aligned, the
// bucket grid is shifted by phase so it follows the NS reset boundaries.
func bucketStart(v, bucketSec, phase int64, aligned bool) int64 {
	if bucketSec <= 0 {
		return v
	}
	if !aligned {
		return floorDiv(v, bucketSec) * bucketSec
	}
	return floorDiv(v-phase, bucketSec)*bucketSec + phase
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// bucketExpression returns the SQL expression that maps api_recv_at to a
// bucket start. It must stay in sync with bucketStart.
func bucketExpression(bucketSec, phase int64, aligned bool) (string, []interface{}) {
	if !aligned {
		return "CAST(strftime('%s', api_recv_at) AS INTEGER) / ? * ?",
			[]interface{}{bucketSec, bucketSec}
	}
	// api_recv_at + ns_reset is the predicted next reset. Shifting back by half
	// an NS window (15s) lands squarely inside the window instead of right on
	// its leading edge, so +-1s rounding jitter on ns_reset never splits one
	// NS window across two buckets.
	expr := fmt.Sprintf(`CASE WHEN ns_reset IS NOT NULL AND ns_reset > 0
		THEN ((((CAST(strftime('%%s', api_recv_at) AS INTEGER) + ns_reset - %d - ?) / ? * ?) + ?))
		ELSE (((CAST(strftime('%%s', api_recv_at) AS INTEGER) - ?) / ? * ? + ?))
	END`, NSWindowSeconds/2)
	return expr, []interface{}{phase, bucketSec, bucketSec, phase, phase, bucketSec, bucketSec, phase}
}

// nsWindowPhase returns the phase of the most recent NS reset boundary relative
// to bucketSec. It returns false when no row carries a usable reset countdown.
func (d *DB) nsWindowPhase(bucketSec int64, appliance string) (int64, bool) {
	if bucketSec <= 0 {
		return 0, false
	}
	query := `
		SELECT CAST(strftime('%s', api_recv_at) AS INTEGER) + ns_reset
		FROM api_logs
		WHERE api_recv_at IS NOT NULL AND ns_reset IS NOT NULL AND ns_reset > 0`
	var args []interface{}
	if appliance != "" {
		query += " AND appliance_id = ?"
		args = append(args, appliance)
	}
	query += " ORDER BY api_recv_at DESC LIMIT 1"

	var boundary int64
	if err := d.db.QueryRow(query, args...).Scan(&boundary); err != nil {
		return 0, false
	}
	phase := boundary % bucketSec
	if phase < 0 {
		phase += bucketSec
	}
	return phase, true
}

// QuerySeries buckets api_logs into bucketSec-second buckets and returns
// exactly `buckets` points ending with the current bucket. Empty buckets are
// filled with zeroes so charts have a continuous x-axis. The per-appliance
// breakdown is produced in the same scan. An optional appliance filter narrows
// the result.
//
// When alignNS is true, buckets are phase-aligned to the reset countdown
// reported by NationStates. External consumption is reconciled per actual NS
// window using the observed ratelimit-remaining minimum and total coordinated
// requests across all appliances, so concurrent/slow appliances never appear as
// external usage and total consumption in a window never exceeds quotaLimit.
func (d *DB) QuerySeries(buckets int, bucketSec int64, appliance string, alignNS bool, quotaLimit int) (SeriesResult, error) {
	return d.querySeries(buckets, bucketSec, appliance, alignNS, quotaLimit, time.Now().UTC())
}

func (d *DB) querySeries(buckets int, bucketSec int64, appliance string, alignNS bool, quotaLimit int, now time.Time) (SeriesResult, error) {
	if buckets <= 0 || bucketSec <= 0 {
		return SeriesResult{}, nil
	}
	if quotaLimit <= 0 {
		quotaLimit = 50
	}

	var phase int64
	aligned := false
	if alignNS {
		phase, aligned = d.nsWindowPhase(bucketSec, appliance)
	}

	last := bucketStart(now.Unix(), bucketSec, phase, aligned)
	start := last - int64(buckets-1)*bucketSec
	bucketExpr, bucketArgs := bucketExpression(bucketSec, phase, aligned)

	query := `
		SELECT ` + bucketExpr + ` AS bucket,
		       appliance_id,
		       COUNT(*),
		       COALESCE(SUM(CASE WHEN status_code = 429 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(CASE WHEN status_code >= 400 AND status_code < 500 AND status_code <> 429 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(CASE WHEN status_code >= 500 AND status_code < 600 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(CASE WHEN status_code IS NULL OR status_code < 200 OR (status_code >= 300 AND status_code < 400) OR status_code >= 600 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(estimated_latency_ms),0)
		FROM api_logs
		WHERE api_recv_at >= ?`
	args := append(append([]interface{}{}, bucketArgs...), time.Unix(start, 0).UTC())
	if appliance != "" {
		query += " AND appliance_id = ?"
		args = append(args, appliance)
	}
	query += " GROUP BY bucket, appliance_id ORDER BY bucket"

	rows, err := d.db.Query(query, args...)
	if err != nil {
		return SeriesResult{}, err
	}
	defer rows.Close()

	res := SeriesResult{Points: make([]SeriesPoint, buckets), Aligned: aligned}
	for i := range res.Points {
		res.Points[i].T = start + int64(i)*bucketSec
	}
	latencySum := make([]float64, buckets)
	consumerAt := make(map[string]int)
	consumerTotal := make(map[string]int64)

	for rows.Next() {
		var bucket, count, throttled, client, server, unknown int64
		var id string
		var latSum float64
		if err := rows.Scan(&bucket, &id, &count, &throttled, &client, &server, &unknown, &latSum); err != nil {
			return SeriesResult{}, err
		}
		i := (bucket - start) / bucketSec
		if i < 0 || i >= int64(buckets) {
			continue
		}
		p := &res.Points[i]
		p.Requests += count
		p.Throttled += throttled
		p.Client += client
		p.Server += server
		p.Unknown += unknown
		p.Errors += throttled + client + server + unknown
		latencySum[i] += latSum

		ci, ok := consumerAt[id]
		if !ok {
			ci = len(res.Consumers)
			consumerAt[id] = ci
			res.Consumers = append(res.Consumers, ConsumerSeries{
				ApplianceID: id,
				Requests:    make([]int64, buckets),
			})
		}
		res.Consumers[ci].Requests[i] += count
		consumerTotal[id] += count
	}
	if err := rows.Err(); err != nil {
		return SeriesResult{}, err
	}

	if err := d.fillExternalSeries(&res, start, bucketSec, phase, aligned, quotaLimit); err != nil {
		return SeriesResult{}, err
	}

	for i := range res.Points {
		if res.Points[i].Requests > 0 {
			res.Points[i].LatencyMs = latencySum[i] / float64(res.Points[i].Requests)
		}
	}

	sort.SliceStable(res.Consumers, func(i, j int) bool {
		return consumerTotal[res.Consumers[i].ApplianceID] > consumerTotal[res.Consumers[j].ApplianceID]
	})

	// Fold the least active appliances into one series so the stacked chart has
	// a bounded number of bands.
	if len(res.Consumers) > maxConsumerSeries {
		other := ConsumerSeries{ApplianceID: "other", Requests: make([]int64, buckets)}
		for _, c := range res.Consumers[maxConsumerSeries-1:] {
			for i, v := range c.Requests {
				other.Requests[i] += v
			}
		}
		res.Consumers = append(res.Consumers[:maxConsumerSeries-1], other)
	}

	return res, nil
}

// fillExternalSeries clusters all coordinated responses into actual NS reset
// windows (gaps > 12s between predicted reset times) and computes each window's
// external usage as max(0, (quotaLimit - minRemaining) - casNon429Count).
func (d *DB) fillExternalSeries(res *SeriesResult, start, bucketSec, phase int64, aligned bool, quotaLimit int) error {
	// Start one NS window earlier so a boundary window is not truncated mid-burst.
	scanFrom := time.Unix(start-NSWindowSeconds, 0).UTC()
	extQuery := fmt.Sprintf(`
		WITH ordered AS (
			SELECT CAST(strftime('%%s', api_recv_at) AS INTEGER) + COALESCE(ns_reset, 0) AS end_s,
			       ns_remaining,
			       status_code
			FROM api_logs
			WHERE api_recv_at >= ? AND ns_remaining IS NOT NULL
		),
		flagged AS (
			SELECT end_s, ns_remaining, status_code,
			       CASE WHEN end_s - LAG(end_s, 1, end_s) OVER (ORDER BY end_s) > 12 THEN 1 ELSE 0 END AS is_new
			FROM ordered
		),
		win AS (
			SELECT end_s, ns_remaining, status_code,
			       SUM(is_new) OVER (ORDER BY end_s ROWS UNBOUNDED PRECEDING) AS wid
			FROM flagged
		)
		SELECT MIN(end_s) - %d AS w_mid,
		       MAX(0, (? - MIN(CASE WHEN status_code IS NULL OR status_code <> 429 THEN ns_remaining END))
		              - SUM(CASE WHEN status_code IS NULL OR status_code <> 429 THEN 1 ELSE 0 END)) AS ext
		FROM win
		GROUP BY wid
		HAVING MIN(CASE WHEN status_code IS NULL OR status_code <> 429 THEN ns_remaining END) IS NOT NULL
		   AND ext > 0`, NSWindowSeconds/2)

	rows, err := d.db.Query(extQuery, scanFrom, quotaLimit)
	if err != nil {
		return err
	}
	defer rows.Close()

	buckets := int64(len(res.Points))
	for rows.Next() {
		var wMid, ext int64
		if err := rows.Scan(&wMid, &ext); err != nil {
			return err
		}
		b := bucketStart(wMid, bucketSec, phase, aligned)
		i := (b - start) / bucketSec
		if i >= 0 && i < buckets {
			res.Points[i].External += ext
		}
	}
	return rows.Err()
}

// LatencyPercentiles summarises the latency distribution in one bucket.
type LatencyPercentiles struct {
	P50Ms float64 `json:"p50Ms"`
	P95Ms float64 `json:"p95Ms"`
	MaxMs float64 `json:"maxMs"`
	Count int64   `json:"count"`
}

// ApplianceLatencySeries is one source's per-bucket latency distribution. The
// arrays are aligned with the analytics Points slice they are returned with.
type ApplianceLatencySeries struct {
	ApplianceID string    `json:"id"`
	Samples     []int64   `json:"samples"`
	P50Ms       []float64 `json:"p50Ms"`
	P95Ms       []float64 `json:"p95Ms"`
	MaxMs       []float64 `json:"maxMs"`
}

// LatencySeriesResult holds the aggregate distribution and, optionally, the
// same distribution split by appliance.
type LatencySeriesResult struct {
	Points      []LatencyPercentiles
	ByAppliance []ApplianceLatencySeries
}

// QueryLatencySeries computes p50, p95 and max latency per bucket. The series
// average hides a single slow request, which is exactly what backs up the
// queue, so the chart plots the distribution instead of only the mean. The
// per-appliance split keeps sources with different network overhead comparable
// without folding them into one misleading global percentile.
func (d *DB) QueryLatencySeries(start int64, buckets int, bucketSec int64, appliance string, alignNS bool) (LatencySeriesResult, error) {
	if buckets <= 0 || bucketSec <= 0 {
		return LatencySeriesResult{}, nil
	}

	phase := int64(0)
	aligned := alignNS
	if aligned {
		phase = start % bucketSec
		if phase < 0 {
			phase += bucketSec
		}
	}
	bucketExpr, bucketArgs := bucketExpression(bucketSec, phase, aligned)
	rowsQuery := `
		WITH rows AS (
			SELECT ` + bucketExpr + ` AS bucket,
			       estimated_latency_ms AS lat
			FROM api_logs
			WHERE api_recv_at >= ? AND estimated_latency_ms IS NOT NULL`
	args := append(append([]interface{}{}, bucketArgs...), time.Unix(start, 0).UTC())
	if appliance != "" {
		rowsQuery += " AND appliance_id = ?"
		args = append(args, appliance)
	}
	rowsQuery += `
		),
		ranked AS (
			SELECT bucket, lat,
			       ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY lat) AS rn,
			       COUNT(*) OVER (PARTITION BY bucket) AS cnt
			FROM rows
		)
		SELECT bucket, MAX(cnt),
		       MAX(CASE WHEN rn <= (cnt + 1) / 2 THEN lat END),
		       MAX(CASE WHEN rn <= (cnt * 95 + 99) / 100 THEN lat END),
		       MAX(lat)
		FROM ranked
		GROUP BY bucket
		ORDER BY bucket`

	rows, err := d.db.Query(rowsQuery, args...)
	if err != nil {
		return LatencySeriesResult{}, err
	}
	defer rows.Close()

	result := LatencySeriesResult{Points: make([]LatencyPercentiles, buckets)}
	for rows.Next() {
		var bucket int64
		var p LatencyPercentiles
		if err := rows.Scan(&bucket, &p.Count, &p.P50Ms, &p.P95Ms, &p.MaxMs); err != nil {
			return LatencySeriesResult{}, err
		}
		i := (bucket - start) / bucketSec
		if i >= 0 && i < int64(buckets) {
			result.Points[i] = p
		}
	}
	if err := rows.Err(); err != nil {
		return LatencySeriesResult{}, err
	}

	sourceQuery := `
		WITH rows AS (
			SELECT ` + bucketExpr + ` AS bucket,
			       appliance_id,
			       estimated_latency_ms AS lat
			FROM api_logs
			WHERE api_recv_at >= ? AND estimated_latency_ms IS NOT NULL`
	sourceArgs := append(append([]interface{}{}, bucketArgs...), time.Unix(start, 0).UTC())
	if appliance != "" {
		sourceQuery += " AND appliance_id = ?"
		sourceArgs = append(sourceArgs, appliance)
	}
	sourceQuery += `
		),
		ranked AS (
			SELECT bucket, appliance_id, lat,
			       ROW_NUMBER() OVER (PARTITION BY bucket, appliance_id ORDER BY lat) AS rn,
			       COUNT(*) OVER (PARTITION BY bucket, appliance_id) AS cnt
			FROM rows
		)
		SELECT bucket, appliance_id, MAX(cnt),
		       MAX(CASE WHEN rn <= (cnt + 1) / 2 THEN lat END),
		       MAX(CASE WHEN rn <= (cnt * 95 + 99) / 100 THEN lat END),
		       MAX(lat)
		FROM ranked
		GROUP BY bucket, appliance_id
		ORDER BY bucket, appliance_id`

	sourceRows, err := d.db.Query(sourceQuery, sourceArgs...)
	if err != nil {
		return LatencySeriesResult{}, err
	}
	defer sourceRows.Close()

	byID := make(map[string]*ApplianceLatencySeries)
	sourceTotal := make(map[string]int64)
	for sourceRows.Next() {
		var bucket int64
		var id string
		var p LatencyPercentiles
		if err := sourceRows.Scan(&bucket, &id, &p.Count, &p.P50Ms, &p.P95Ms, &p.MaxMs); err != nil {
			return LatencySeriesResult{}, err
		}
		i := (bucket - start) / bucketSec
		if i < 0 || i >= int64(buckets) {
			continue
		}
		s := byID[id]
		if s == nil {
			s = &ApplianceLatencySeries{
				ApplianceID: id,
				Samples:     make([]int64, buckets),
				P50Ms:       make([]float64, buckets),
				P95Ms:       make([]float64, buckets),
				MaxMs:       make([]float64, buckets),
			}
			byID[id] = s
		}
		s.Samples[i] = p.Count
		s.P50Ms[i] = p.P50Ms
		s.P95Ms[i] = p.P95Ms
		s.MaxMs[i] = p.MaxMs
		sourceTotal[id] += p.Count
	}
	if err := sourceRows.Err(); err != nil {
		return LatencySeriesResult{}, err
	}

	result.ByAppliance = make([]ApplianceLatencySeries, 0, len(byID))
	for _, s := range byID {
		result.ByAppliance = append(result.ByAppliance, *s)
	}
	sort.Slice(result.ByAppliance, func(i, j int) bool {
		a, b := result.ByAppliance[i], result.ByAppliance[j]
		if sourceTotal[a.ApplianceID] == sourceTotal[b.ApplianceID] {
			return a.ApplianceID < b.ApplianceID
		}
		return sourceTotal[a.ApplianceID] > sourceTotal[b.ApplianceID]
	})
	return result, nil
}

// ApplianceStat aggregates one appliance's activity over a period.
type ApplianceStat struct {
	ApplianceID string  `json:"id"`
	Requests    int64   `json:"requests"`
	Errors      int64   `json:"errors"`
	LatencyMs   float64 `json:"latencyMs"`
	P1          int64   `json:"p1"`
	P2          int64   `json:"p2"`
	P3          int64   `json:"p3"`
}

// QueryApplianceStats groups activity by appliance and priority class since the
// given time. Results are sorted by request count, highest first.
func (d *DB) QueryApplianceStats(since time.Time, appliance string) ([]ApplianceStat, error) {
	query := `
		SELECT appliance_id, priority_class, COUNT(*),
		       COALESCE(SUM(CASE WHEN status_code IS NULL OR status_code < 200 OR status_code >= 300 THEN 1 ELSE 0 END),0),
		       COALESCE(AVG(estimated_latency_ms),0)
		FROM api_logs
		WHERE api_recv_at >= ?`
	args := []interface{}{since.UTC()}
	if appliance != "" {
		query += " AND appliance_id = ?"
		args = append(args, appliance)
	}
	query += " GROUP BY appliance_id, priority_class"

	rows, err := d.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byID := make(map[string]*ApplianceStat)
	latencySum := make(map[string]float64)
	for rows.Next() {
		var id, class string
		var count, errs int64
		var latency float64
		if err := rows.Scan(&id, &class, &count, &errs, &latency); err != nil {
			return nil, err
		}
		a := byID[id]
		if a == nil {
			a = &ApplianceStat{ApplianceID: id}
			byID[id] = a
		}
		a.Requests += count
		a.Errors += errs
		latencySum[id] += latency * float64(count)
		switch class {
		case "P1_HIGH":
			a.P1 += count
		case "P2_MEDIUM":
			a.P2 += count
		default:
			a.P3 += count
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	out := make([]ApplianceStat, 0, len(byID))
	for id, a := range byID {
		if a.Requests > 0 {
			a.LatencyMs = latencySum[id] / float64(a.Requests)
		}
		out = append(out, *a)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Requests == out[j].Requests {
			return out[i].ApplianceID < out[j].ApplianceID
		}
		return out[i].Requests > out[j].Requests
	})
	return out, nil
}

// StatusBreakdown counts responses by outcome class.
type StatusBreakdown struct {
	OK        int64 `json:"ok"`
	Throttled int64 `json:"throttled"`
	Client    int64 `json:"client"`
	Server    int64 `json:"server"`
	Unknown   int64 `json:"unknown"`
}

// QueryStatusBreakdown counts response classes since the given time.
func (d *DB) QueryStatusBreakdown(since time.Time, appliance string) (StatusBreakdown, error) {
	var s StatusBreakdown
	var total int64

	query := `
		SELECT COUNT(*),
		       COALESCE(SUM(CASE WHEN status_code >= 200 AND status_code < 300 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(CASE WHEN status_code = 429 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(CASE WHEN status_code >= 400 AND status_code < 500 AND status_code <> 429 THEN 1 ELSE 0 END),0),
		       COALESCE(SUM(CASE WHEN status_code >= 500 AND status_code < 600 THEN 1 ELSE 0 END),0)
		FROM api_logs WHERE api_recv_at >= ?`
	args := []interface{}{since.UTC()}
	if appliance != "" {
		query += " AND appliance_id = ?"
		args = append(args, appliance)
	}

	if err := d.db.QueryRow(query, args...).Scan(&total, &s.OK, &s.Throttled, &s.Client, &s.Server); err != nil {
		return s, err
	}
	s.Unknown = total - s.OK - s.Throttled - s.Client - s.Server
	if s.Unknown < 0 {
		s.Unknown = 0
	}
	return s, nil
}
