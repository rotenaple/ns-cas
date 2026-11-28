package handlers

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/rotenaple/ns-cas/internal/db"
	"github.com/rotenaple/ns-cas/internal/nation"
	"github.com/rotenaple/ns-cas/internal/queue"
	"github.com/rotenaple/ns-cas/internal/state"
)

func testEngine(t *testing.T) (*Engine, *state.State) {
	t.Helper()
	return testEngineWithConfig(t, state.Config{
		BucketLimit:               50,
		PolicyWindowSec:           30,
		SustainedLimit:            10,
		SustainedWindowSec:        900,
		SustainedMinLimit:         2,
		SustainedMaxLimit:         20,
		TicketTTLSec:              10,
		ApplianceMaxFraction:      0.7,
		ApplianceActiveWindowMult: 2,
	})
}

func testEngineWithConfig(t *testing.T, cfg state.Config) (*Engine, *state.State) {
	t.Helper()

	// The database is optional. go-sqlite3 requires cgo, so on a machine without
	// a C toolchain these tests still exercise the quota logic and only the
	// persistence assertions skip.
	database, err := db.Open(filepath.Join(t.TempDir(), "cas.db"))
	if err != nil {
		t.Logf("running without analytics db (%v); persistence assertions will skip", err)
		database = nil
	} else {
		t.Cleanup(database.Close)
	}

	st := state.New(cfg)
	// Build the Engine directly rather than via NewEngine so the background
	// reaper and dispatch loop do not run: these tests drive the grant paths
	// themselves and a concurrent dispatcher would make them racy.
	eng := &Engine{
		State:      st,
		Queue:      queue.New(1.0),
		DB:         database,
		MaxQueue:   100,
		Notifier:   NewNotifier(),
		notifyChan: make(chan struct{}, 64),
	}

	// Calibrate from one report so the burst path is header-driven, then let one
	// CanDispatch establish the sustained window as it would in production. No
	// report is handled for this seed, so no ticket is left outstanding.
	now := time.Now()
	st.NoteHeaders(state.Headers{Limit: 50, Policy: "50;w=30", Remaining: 50, ResetSec: 30}, now)
	st.ConsumeWindowOpened()
	st.CanDispatch()
	st.ConsumeWindowOpened()
	return eng, st
}

// requireDB skips a persistence assertion when go-sqlite3 could not be loaded.
func testNationStore(t *testing.T) *nation.Store {
	t.Helper()
	ns, err := nation.Open(filepath.Join(t.TempDir(), "nation.db"))
	if err != nil {
		ns = nation.NewMemory()
	}
	t.Cleanup(func() { _ = ns.Close() })
	return ns
}

func requireDB(t *testing.T, eng *Engine) {
	t.Helper()
	if eng.DB == nil {
		t.Skip("no analytics db (go-sqlite3 needs cgo)")
	}
}

// reportFor puts a matching active ticket on the state so a report resolves.
func reportFor(t *testing.T, eng *Engine, applianceID string, status int) {
	t.Helper()
	eng.State.Lock()
	defer eng.State.Unlock()
	eng.State.ActiveTickets[applianceID] = &state.ActiveTicket{
		Token:       "tok-" + applianceID,
		ApplianceID: applianceID,
		IssuedAt:    time.Now(),
	}
	eng.State.InFlight++
	_ = status
}

// report builds a Report that matches the ticket reportFor installed.
func report(applianceID string, status, remaining, reset, limit int, policy string, retryAfter int) Report {
	now := time.Now()
	return Report{
		Token:         "tok-" + applianceID,
		ApplianceID:   applianceID,
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(300 * time.Millisecond),
		NSRemaining:   remaining,
		NSReset:       reset,
		NSRateLimit:   limit,
		NSPolicy:      policy,
		StatusCode:    status,
		RetryAfter:    retryAfter,
	}
}

// successfulReport builds a 200 report carrying the given real token.
func successfulReport(applianceID, token string, remaining int) Report {
	now := time.Now()
	return Report{
		Token:         token,
		ApplianceID:   applianceID,
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(100 * time.Millisecond),
		NSRemaining:   remaining,
		NSReset:       30,
		NSRateLimit:   50,
		NSPolicy:      "50;w=30",
		StatusCode:    200,
	}
}

func TestTryAcquireDeductsSustained(t *testing.T) {
	eng, st := testEngine(t)

	st.Lock()
	before := st.SustainedUsed
	st.Unlock()

	token, _, code := eng.TryAcquire(AcquireRequest{ApplianceID: "a1", PriorityClass: state.PriorityHigh})
	if code != 0 || token == "" {
		t.Fatalf("expected an immediate grant, got token=%q code=%d", token, code)
	}

	st.Lock()
	defer st.Unlock()
	if st.SustainedUsed != before+1 {
		t.Errorf("SustainedUsed = %d, want %d — the immediate grant path must deduct",
			st.SustainedUsed, before+1)
	}
}

func TestGrantFromQueueDeductsSustained(t *testing.T) {
	eng, st := testEngine(t)

	item := &queue.Item{
		ApplianceID:   "a2",
		PriorityClass: state.PriorityMedium,
		BasePriority:  50,
		QueuedAt:      time.Now(),
		ResponseChan:  make(chan bool, 1),
	}

	st.Lock()
	before := st.SustainedUsed
	st.Unlock()

	if tok := eng.GrantFromQueue(item); tok == "" {
		t.Fatal("expected a token from GrantFromQueue")
	}

	st.Lock()
	defer st.Unlock()
	if st.SustainedUsed != before+1 {
		t.Errorf("SustainedUsed = %d, want %d — GrantFromQueue must deduct",
			st.SustainedUsed, before+1)
	}
}

func TestReportAndAcquireDeductsSustained(t *testing.T) {
	eng, st := testEngine(t)
	reportFor(t, eng, "a3", 200)

	st.Lock()
	before := st.SustainedUsed
	st.Unlock()

	r := report("a3", 200, 50, 30, 50, "50;w=30", 0)
	r.NextPriorityClass = state.PriorityHigh
	token, _, code := eng.TryReportAndAcquire(r)
	if code != 0 || token == "" {
		t.Fatalf("expected an immediate grant, got token=%q code=%d", token, code)
	}

	st.Lock()
	defer st.Unlock()
	if st.SustainedUsed != before+1 {
		t.Errorf("SustainedUsed = %d, want %d — the combined path must deduct",
			st.SustainedUsed, before+1)
	}
}

func TestEveryGrantPathDeductsExactlyOnce(t *testing.T) {
	// The sustained limit is only a bound if no path can issue a ticket for free.
	eng, st := testEngine(t)

	before := st.SustainedUsed
	eng.TryAcquire(AcquireRequest{ApplianceID: "b1", PriorityClass: state.PriorityHigh})
	eng.GrantFromQueue(&queue.Item{
		ApplianceID:   "b2",
		PriorityClass: state.PriorityMedium,
		QueuedAt:      time.Now(),
		ResponseChan:  make(chan bool, 1),
	})
	reportFor(t, eng, "b3", 200)
	r := report("b3", 200, 50, 30, 50, "50;w=30", 0)
	r.NextPriorityClass = state.PriorityHigh
	eng.TryReportAndAcquire(r)

	st.Lock()
	defer st.Unlock()
	if got := st.SustainedUsed - before; got != 3 {
		t.Errorf("three grants moved the sustained budget by %d, want 3", got)
	}
}

func TestSustainedLimitStopsDispatchAcrossAppliances(t *testing.T) {
	eng, st := testEngine(t)

	st.Lock()
	st.SustainedLimit = 2
	st.SustainedUsed = 2
	st.Unlock()

	token, _, code := eng.TryAcquire(AcquireRequest{ApplianceID: "c1", PriorityClass: state.PriorityHigh})
	if code != 0 || token != "" {
		t.Fatalf("expected the request to be queued rather than granted, got token=%q code=%d", token, code)
	}
	if eng.Queue.Len() != 1 {
		t.Errorf("queue depth = %d, want the request parked at 1", eng.Queue.Len())
	}
}

func TestPenaltyAdoptsReportedWindowAndCutsLimit(t *testing.T) {
	eng, st := testEngine(t)
	reportFor(t, eng, "d1", 429)

	r := report("d1", 429, 0, 30, 50, "50;w=30", 894)
	eng.HandleReport(r)

	st.Lock()
	defer st.Unlock()
	if st.SustainedWindowSec != 894 {
		t.Errorf("SustainedWindowSec = %d, want the 894s Retry-After wired back from NS",
			st.SustainedWindowSec)
	}
	if st.SustainedLimit != 5 {
		t.Errorf("SustainedLimit = %d, want 5 — halved from 10 by the penalty", st.SustainedLimit)
	}
	if !st.LockdownActive {
		t.Error("expected the penalty to hold a lockdown")
	}
	if st.Penalties != 1 {
		t.Errorf("Penalties = %d, want 1", st.Penalties)
	}
}

func TestPenaltyStillReadsHeaders(t *testing.T) {
	// A 429 carries the rate-limit headers too, and CAS should keep using them
	// rather than freezing on stale numbers.
	eng, st := testEngine(t)
	reportFor(t, eng, "d2", 429)

	r := report("d2", 429, 0, 30, 40, "40;w=45", 894)
	eng.HandleReport(r)

	st.Lock()
	defer st.Unlock()
	if st.BucketLimit != 40 {
		t.Errorf("BucketLimit = %d, want 40 taken from the 429 response", st.BucketLimit)
	}
	if st.PolicyWindow() != 45 {
		t.Errorf("PolicyWindow() = %d, want 45 from the 429's policy header", st.PolicyWindow())
	}
}

func TestPenaltyWithoutRetryAfterKeepsLearnedWindow(t *testing.T) {
	eng, st := testEngine(t)

	reportFor(t, eng, "d3", 429)
	eng.HandleReport(report("d3", 429, 0, 30, 50, "50;w=30", 894))

	reportFor(t, eng, "d4", 429)
	eng.HandleReport(report("d4", 429, 0, 30, 50, "50;w=30", 0))

	st.Lock()
	defer st.Unlock()
	if st.SustainedWindowSec != 894 {
		t.Errorf("SustainedWindowSec = %d, want the learned 894 retained", st.SustainedWindowSec)
	}
	if !st.LockdownActive {
		t.Error("expected the penalty to still be held")
	}
}

func TestReportAndAcquireReturns429DuringPenalty(t *testing.T) {
	eng, _ := testEngine(t)
	reportFor(t, eng, "d5", 429)

	r := report("d5", 429, 0, 30, 50, "50;w=30", 600)
	_, _, code := eng.TryReportAndAcquire(r)
	if code != 429 {
		t.Errorf("code = %d, want 429 while a penalty is being served", code)
	}
}

func TestUnmatchedTokenDoesNotMoveQuota(t *testing.T) {
	eng, st := testEngine(t)

	st.Lock()
	before := st.SustainedUsed
	remaining := st.LocalRemaining
	st.Unlock()

	eng.HandleReport(report("ghost", 200, 3, 30, 50, "50;w=30", 0))

	st.Lock()
	defer st.Unlock()
	if st.SustainedUsed != before {
		t.Errorf("SustainedUsed moved to %d on an unmatched token", st.SustainedUsed)
	}
	if st.LocalRemaining != remaining {
		t.Errorf("LocalRemaining moved to %d on an unmatched token", st.LocalRemaining)
	}
}

func TestNSExhaustedIsRecordedAsAnomaly(t *testing.T) {
	eng, st := testEngine(t)
	requireDB(t, eng)
	reportFor(t, eng, "e1", 200)

	// CAS believes it has budget; NS says the bucket is empty.
	eng.HandleReport(report("e1", 200, 0, 7, 50, "50;w=30", 0))

	st.Lock()
	defer st.Unlock()
	if st.LocalRemaining != 0 {
		t.Errorf("LocalRemaining = %d, want NS's 0 adopted", st.LocalRemaining)
	}

	// The anomaly is written asynchronously; give it a moment to land.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := eng.DB.QueryRecentAnomalies(10)
		if err == nil {
			for _, r := range rows {
				if r.EventType == "ns_exhausted" && r.ApplianceID == "e1" {
					return
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("expected an ns_exhausted anomaly to be recorded")
}

func TestReportWindowIsTaggedAsHeaderSourced(t *testing.T) {
	eng, _ := testEngine(t)
	requireDB(t, eng)

	// Age the view out so the next report opens a genuinely new window.
	eng.State.Lock()
	eng.State.WindowEndTime = time.Now().Add(-time.Second)
	eng.State.Unlock()

	reportFor(t, eng, "f1", 200)
	eng.HandleReport(report("f1", 200, 30, 7, 50, "50;w=30", 0))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := eng.DB.QueryRecentWindows(10)
		if err == nil {
			for _, r := range rows {
				if r.DetectedVia == "ns_headers" {
					return
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("expected a window row tagged ns_headers")
}

func TestConcurrentAndSlowAppliancesDoNotReportFakeLegacyUsage(t *testing.T) {
	eng, _ := testEngine(t)
	requireDB(t, eng)

	// Slow appliance acquires at full bucket (50), then fast appliance runs
	// 5 coordinated requests while slow appliance is still in flight.
	slowTok, _, code := eng.TryAcquire(AcquireRequest{ApplianceID: "hare", PriorityClass: state.PriorityMedium})
	if code != 0 || slowTok == "" {
		t.Fatalf("hare acquire failed: token=%q code=%d", slowTok, code)
	}

	for i := 0; i < 5; i++ {
		tok, _, code := eng.TryAcquire(AcquireRequest{ApplianceID: "scrapper", PriorityClass: state.PriorityHigh})
		if code != 0 || tok == "" {
			t.Fatalf("scrapper acquire %d failed: code=%d", i, code)
		}
		now := time.Now()
		eng.HandleReport(Report{
			Token:         tok,
			ApplianceID:   "scrapper",
			PriorityClass: state.PriorityHigh,
			APISentAt:     now,
			APIRecvAt:     now.Add(100 * time.Millisecond),
			NSRemaining:   49 - i,
			NSReset:       29,
			NSRateLimit:   50,
			NSPolicy:      "50;w=30",
			StatusCode:    200,
		})
	}

	// Slow appliance finishes with remaining=44 (all 6 requests were CAS's).
	now := time.Now()
	eng.HandleReport(Report{
		Token:         slowTok,
		ApplianceID:   "hare",
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(800 * time.Millisecond),
		NSRemaining:   44,
		NSReset:       28,
		NSRateLimit:   50,
		NSPolicy:      "50;w=30",
		StatusCode:    200,
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := eng.DB.QueryRecentLogs(10)
		if err == nil && len(rows) >= 6 {
			for _, r := range rows {
				if r.ImpliedLegacyUsage != nil && *r.ImpliedLegacyUsage != 0 {
					t.Fatalf("expected 0 implied legacy usage for %s, got %d", r.ApplianceID, *r.ImpliedLegacyUsage)
				}
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for logs")
}

func TestRealExternalUsageIsAttributedOnceWithoutDoubleCounting(t *testing.T) {
	eng, _ := testEngine(t)
	requireDB(t, eng)

	tok1, _, _ := eng.TryAcquire(AcquireRequest{ApplianceID: "a1", PriorityClass: state.PriorityMedium})
	tok2, _, _ := eng.TryAcquire(AcquireRequest{ApplianceID: "a2", PriorityClass: state.PriorityMedium})

	// External script spent 7 requests alongside a1 and a2.
	now := time.Now()
	eng.HandleReport(Report{
		Token:         tok1,
		ApplianceID:   "a1",
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(100 * time.Millisecond),
		NSRemaining:   42, // 50 - 42 = 8 total: 1 reported (a1) + 1 inFlight (a2) -> 6 external attributed now
		NSReset:       29,
		NSRateLimit:   50,
		NSPolicy:      "50;w=30",
		StatusCode:    200,
	})
	eng.HandleReport(Report{
		Token:         tok2,
		ApplianceID:   "a2",
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(120 * time.Millisecond),
		NSRemaining:   41, // 50 - 41 = 9 total: 2 reported + 0 inFlight -> 7 external total -> +1 external attributed now
		NSReset:       29,
		NSRateLimit:   50,
		NSPolicy:      "50;w=30",
		StatusCode:    200,
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stats, err := eng.DB.QueryStats()
		if err == nil && stats.TotalRequests >= 2 {
			if stats.TotalLegacyUsage != 7 {
				t.Fatalf("TotalLegacyUsage = %d, want 7", stats.TotalLegacyUsage)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for stats")
}

func TestFairShareLimitsBurstyApplianceWhileOtherMakesProgress(t *testing.T) {
	eng, st := testEngine(t)

	// The default test sustained budget is deliberately small; fairness is what
	// this test exercises, so remove that limit from the picture.
	st.Lock()
	st.SustainedLimit = 1000
	st.Unlock()

	// Two appliances have demand. The pinger holds one ticket; the bursty
	// appliance then tries to consume the whole bucket.
	pingerTok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "pinger", PriorityClass: state.PriorityMedium,
	})
	if code != 0 || pingerTok == "" {
		t.Fatalf("pinger acquire failed: token=%q code=%d", pingerTok, code)
	}

	tok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "bursty", PriorityClass: state.PriorityHigh,
	})
	if code != 0 || tok == "" {
		t.Fatalf("bursty first acquire failed: token=%q code=%d", tok, code)
	}
	granted := 1

	for i := 0; i < 40; i++ {
		eng.HandleReport(successfulReport("bursty", tok, 50))
		tok, _, code = eng.TryAcquire(AcquireRequest{
			ApplianceID: "bursty", PriorityClass: state.PriorityHigh,
		})
		if tok == "" {
			break
		}
		granted++
	}

	if granted != 35 {
		t.Fatalf("bursty received %d grants, want exactly 35 (50 × 0.7)", granted)
	}
	if code != 0 {
		t.Errorf("a capped acquire should queue, not fail: code=%d", code)
	}
	if eng.Queue.Len() != 1 {
		t.Errorf("queue depth = %d, want the capped bursty request parked", eng.Queue.Len())
	}

	st.Lock()
	burstyGrants := st.ApplianceGrants["bursty"]
	pingerGrants := st.ApplianceGrants["pinger"]
	cap := st.ApplianceGrantCap()
	st.Unlock()
	if burstyGrants != 35 {
		t.Errorf("state counted %d bursty grants, want 35", burstyGrants)
	}
	if cap != 35 {
		t.Errorf("ApplianceGrantCap() = %d, want 35", cap)
	}
	if pingerGrants != 1 {
		t.Errorf("pinger grants = %d, want 1 before its next request", pingerGrants)
	}

	// Even with the bursty appliance queued, the pinger still gets its next
	// slot: fairness reserves capacity rather than merely throttling one side.
	eng.HandleReport(successfulReport("pinger", pingerTok, 50))
	nextPingerTok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "pinger", PriorityClass: state.PriorityMedium,
	})
	if code != 0 || nextPingerTok == "" {
		t.Fatalf("pinger could not make progress while bursty was capped: token=%q code=%d",
			nextPingerTok, code)
	}
}

func TestSingleApplianceBurstStillUsesFullBucket(t *testing.T) {
	eng, st := testEngine(t)
	st.Lock()
	st.SustainedLimit = 1000
	st.Unlock()

	tok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "solo", PriorityClass: state.PriorityHigh,
	})
	if code != 0 || tok == "" {
		t.Fatalf("first solo acquire failed: token=%q code=%d", tok, code)
	}
	granted := 1
	for i := 0; i < 40; i++ {
		eng.HandleReport(successfulReport("solo", tok, 50))
		tok, _, code = eng.TryAcquire(AcquireRequest{
			ApplianceID: "solo", PriorityClass: state.PriorityHigh,
		})
		if tok == "" {
			break
		}
		granted++
	}

	if granted != 41 {
		t.Fatalf("solo appliance received %d grants, want all 41 (no fair-share cap)", granted)
	}
	st.Lock()
	cap := st.ApplianceGrantCap()
	st.Unlock()
	if cap != 0 {
		t.Errorf("ApplianceGrantCap() = %d with one appliance, want 0 (unlimited)", cap)
	}
}

func TestPopBestGrantableSkipsCappedAppliance(t *testing.T) {
	eng, st := testEngine(t)

	st.Lock()
	defer st.Unlock()

	st.NoteApplianceDemand("bursty")
	st.NoteApplianceDemand("pinger")
	for i := 0; i < 35; i++ {
		st.NoteApplianceGrant("bursty")
	}

	eng.Queue.Enqueue(&queue.Item{
		ApplianceID:   "bursty",
		PriorityClass: state.PriorityHigh,
		BasePriority:  state.BasePriorities[state.PriorityHigh],
		QueuedAt:      time.Now(),
		ResponseChan:  make(chan bool, 1),
	})
	eng.Queue.Enqueue(&queue.Item{
		ApplianceID:   "pinger",
		PriorityClass: state.PriorityLow,
		BasePriority:  state.BasePriorities[state.PriorityLow],
		QueuedAt:      time.Now(),
		ResponseChan:  make(chan bool, 1),
	})

	item := eng.popBestGrantable()
	if item == nil {
		t.Fatal("expected a grantable item")
	}
	if item.ApplianceID != "pinger" {
		t.Errorf("popBestGrantable picked %q, want pinger", item.ApplianceID)
	}
	if eng.Queue.Len() != 1 {
		t.Errorf("queue depth = %d, want bursty's item held back", eng.Queue.Len())
	}
}

func TestLegacyRequestsWithoutInstanceIDStillWork(t *testing.T) {
	eng, st := testEngine(t)

	// Old clients send only appliance_id / priority_class / backlog.
	tok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "legacy", PriorityClass: state.PriorityMedium, Backlog: 2,
	})
	if code != 0 || tok == "" {
		t.Fatalf("legacy acquire failed: token=%q code=%d", tok, code)
	}

	// Old /report payload, with no instance_id.
	eng.HandleReport(Report{
		Token:         tok,
		ApplianceID:   "legacy",
		PriorityClass: state.PriorityMedium,
		APISentAt:     time.Now(),
		APIRecvAt:     time.Now().Add(100 * time.Millisecond),
		NSRemaining:   49,
		NSReset:       30,
		NSRateLimit:   50,
		NSPolicy:      "50;w=30",
		StatusCode:    200,
	})

	st.Lock()
	_, stillActive := st.ActiveTickets["legacy"]
	st.Unlock()
	if stillActive {
		t.Error("legacy report did not release the appliance-keyed ticket")
	}

	// Old combined flow, with next_priority_class omitted.
	tok, _, code = eng.TryAcquire(AcquireRequest{
		ApplianceID: "legacy", PriorityClass: state.PriorityMedium,
	})
	if code != 0 || tok == "" {
		t.Fatalf("legacy re-acquire failed: token=%q code=%d", tok, code)
	}
	next, ch, code := eng.TryReportAndAcquire(successfulReport("legacy", tok, 48))
	if code != 0 || next == "" || ch != nil {
		t.Fatalf("legacy report-and-acquire failed: token=%q ch=%v code=%d", next, ch, code)
	}
}

func TestReaperReclaimsAtConfiguredTTLAndClassifiesLateReport(t *testing.T) {
	cfg := state.Config{
		BucketLimit:               50,
		PolicyWindowSec:           30,
		SustainedLimit:            1000,
		SustainedWindowSec:        900,
		SustainedMinLimit:         25,
		SustainedMaxLimit:         1200,
		TicketTTLSec:              3,
		ApplianceMaxFraction:      0.7,
		ApplianceActiveWindowMult: 2,
	}
	eng, st := testEngineWithConfig(t, cfg)
	now := time.Now()

	st.Lock()
	st.ActiveTickets["expired"] = &state.ActiveTicket{
		Token: "expired-token", ApplianceID: "hung", IssuedAt: now.Add(-4 * time.Second),
	}
	st.ActiveTickets["fresh"] = &state.ActiveTicket{
		Token: "fresh-token", ApplianceID: "fine", IssuedAt: now.Add(-2 * time.Second),
	}
	st.InFlight = 2
	st.Unlock()

	if n := eng.reapTickets(now); n != 1 {
		t.Fatalf("reapTickets() reclaimed %d tickets, want 1 at a 3s TTL", n)
	}

	st.Lock()
	if _, ok := st.ActiveTickets["expired"]; ok {
		t.Error("the 4s-old ticket should have been reclaimed")
	}
	if _, ok := st.ActiveTickets["fresh"]; !ok {
		t.Error("the 2s-old ticket should still be active at a 3s TTL")
	}
	if st.InFlight != 1 {
		t.Errorf("InFlight = %d, want 1", st.InFlight)
	}
	if st.ExpiredTickets != 1 {
		t.Errorf("ExpiredTickets = %d, want 1", st.ExpiredTickets)
	}
	if st.LostQuotaSlots != 1 {
		t.Errorf("LostQuotaSlots = %d, want 1 for the reaped ticket", st.LostQuotaSlots)
	}
	if got := st.Available(); got != 48 {
		t.Errorf("Available() = %d, want 48 (50 − fresh in-flight − lost slot)", got)
	}
	st.Unlock()

	// The client gave up on the hung request and reports late. That is the
	// expected abandon path: count it, do not file an unmatched-token anomaly.
	eng.HandleReport(successfulReport("hung", "expired-token", 45))

	st.Lock()
	abandoned := st.AbandonedReports
	lost := st.LostQuotaSlots
	st.Unlock()
	if abandoned != 1 {
		t.Errorf("AbandonedReports = %d, want 1", abandoned)
	}
	if lost != 1 {
		t.Errorf("LostQuotaSlots = %d, want 1 — a late report must not charge the loss twice", lost)
	}

	if eng.DB != nil {
		rows, err := eng.DB.QueryRecentAnomalies(10)
		if err != nil {
			t.Fatalf("query anomalies: %v", err)
		}
		for _, row := range rows {
			if row.ApplianceID == "hung" {
				t.Errorf("late report produced an anomaly %q; want it counted as an expected abandon",
					row.EventType)
			}
		}
	}
}

func TestAbandonedStatusZeroReleasesTicketWithoutQuotaAccounting(t *testing.T) {
	eng, st := testEngine(t)

	tok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "hung", PriorityClass: state.PriorityMedium,
	})
	if code != 0 || tok == "" {
		t.Fatalf("acquire failed: token=%q code=%d", tok, code)
	}

	st.Lock()
	windowReports := st.WindowReports
	localRemaining := st.LocalRemaining
	bucketLimit := st.BucketLimit
	windowMinRemaining := st.WindowMinRemaining
	availableBeforeAbandon := st.Available()
	st.Unlock()

	// The scrapper abandons a hung NS call: status 0 and negative placeholder
	// quota fields. None of those values may reach quota accounting.
	now := time.Now()
	eng.HandleReport(Report{
		Token:         tok,
		ApplianceID:   "hung",
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(30 * time.Second),
		NSRemaining:   -1,
		NSReset:       -1,
		NSRateLimit:   -1,
		StatusCode:    0,
	})

	st.Lock()
	if _, ok := st.ActiveTickets["hung"]; ok {
		t.Error("abandoned request should release the active ticket")
	}
	if st.InFlight != 0 {
		t.Errorf("InFlight = %d, want 0 after the abandon", st.InFlight)
	}
	if st.AbandonedRequests != 1 {
		t.Errorf("AbandonedRequests = %d, want 1", st.AbandonedRequests)
	}
	if st.AbandonedReports != 0 {
		t.Errorf("AbandonedReports = %d, want 0 — the report arrived before TTL expiry", st.AbandonedReports)
	}
	if st.WindowReports != windowReports {
		t.Errorf("WindowReports = %d, want %d — a status-0 report has no NS headers",
			st.WindowReports, windowReports)
	}
	if st.LocalRemaining != localRemaining {
		t.Errorf("LocalRemaining = %d, want %d unchanged", st.LocalRemaining, localRemaining)
	}
	if st.BucketLimit != bucketLimit {
		t.Errorf("BucketLimit = %d, want %d unchanged", st.BucketLimit, bucketLimit)
	}
	if st.WindowMinRemaining != windowMinRemaining {
		t.Errorf("WindowMinRemaining = %d, want %d unchanged", st.WindowMinRemaining, windowMinRemaining)
	}
	if st.LostQuotaSlots != 1 {
		t.Errorf("LostQuotaSlots = %d, want 1 for the abandoned request", st.LostQuotaSlots)
	}
	if got := st.Available(); got != availableBeforeAbandon || got != localRemaining-1 {
		t.Errorf("Available() = %d, want %d (one slot consumed, not returned)", got, localRemaining-1)
	}
	if !st.Calibrated {
		t.Error("status 0 must not disturb calibration state")
	}
	st.Unlock()

	if eng.DB != nil {
		rows, err := eng.DB.QueryRecentLogs(10)
		if err != nil {
			t.Fatalf("query logs: %v", err)
		}
		for _, row := range rows {
			if row.ApplianceID == "hung" {
				t.Error("abandoned request should not be written to api_logs with sentinel quota values")
			}
		}
	}
}

func TestLostQuotaSlotIsClearedByAuthoritativeHeaders(t *testing.T) {
	eng, st := testEngine(t)

	// Abandon one request so the local view carries a provisional lost slot.
	hungTok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "hung", PriorityClass: state.PriorityMedium,
	})
	if code != 0 || hungTok == "" {
		t.Fatalf("hung acquire failed: token=%q code=%d", hungTok, code)
	}
	eng.HandleReport(Report{
		Token:         hungTok,
		ApplianceID:   "hung",
		PriorityClass: state.PriorityMedium,
		NSRemaining:   -1,
		NSReset:       -1,
		NSRateLimit:   -1,
		StatusCode:    0,
	})

	st.Lock()
	if st.LostQuotaSlots != 1 {
		t.Fatalf("LostQuotaSlots = %d, want 1 before recalibration", st.LostQuotaSlots)
	}
	if got := st.Available(); got != 49 {
		t.Fatalf("Available() = %d, want 49 after the abandon", got)
	}
	st.Unlock()

	// Another request runs normally. Its headers are authoritative and must
	// replace the provisional loss, not subtract from it again. Reporting the
	// full bucket here is deliberate: if the abandoned call never reached NS,
	// the header is the source of truth and the provisional loss must clear
	// without being suppressed by out-of-order-remaining heuristics.
	tok, _, code := eng.TryAcquire(AcquireRequest{
		ApplianceID: "normal", PriorityClass: state.PriorityMedium,
	})
	if code != 0 || tok == "" {
		t.Fatalf("normal acquire failed: token=%q code=%d", tok, code)
	}
	eng.HandleReport(successfulReport("normal", tok, 50))

	st.Lock()
	defer st.Unlock()
	if st.LostQuotaSlots != 0 {
		t.Errorf("LostQuotaSlots = %d, want 0 after authoritative headers", st.LostQuotaSlots)
	}
	if st.LocalRemaining != 50 {
		t.Errorf("LocalRemaining = %d, want 50 from the NS header", st.LocalRemaining)
	}
	if st.InFlight != 0 {
		t.Errorf("InFlight = %d, want 0", st.InFlight)
	}
	if got := st.Available(); got != 50 {
		t.Errorf("Available() = %d, want 50 — the loss must not compound", got)
	}
}

func TestReapedTicketConsumesLocalSlot(t *testing.T) {
	cfg := state.Config{
		BucketLimit:               50,
		PolicyWindowSec:           30,
		SustainedLimit:            1000,
		SustainedWindowSec:        900,
		SustainedMinLimit:         25,
		SustainedMaxLimit:         1200,
		TicketTTLSec:              3,
		ApplianceMaxFraction:      0.7,
		ApplianceActiveWindowMult: 2,
	}
	eng, st := testEngineWithConfig(t, cfg)
	now := time.Now()

	st.Lock()
	st.ActiveTickets["hung"] = &state.ActiveTicket{
		Token: "reaped-token", ApplianceID: "hung", IssuedAt: now.Add(-4 * time.Second),
	}
	st.InFlight = 1
	availableBefore := st.Available() // 49: the slot is held by a live ticket
	st.Unlock()

	if n := eng.reapTickets(now); n != 1 {
		t.Fatalf("reapTickets() reclaimed %d tickets, want 1", n)
	}

	st.Lock()
	defer st.Unlock()
	if st.InFlight != 0 {
		t.Errorf("InFlight = %d, want 0 after reaping", st.InFlight)
	}
	if st.LostQuotaSlots != 1 {
		t.Errorf("LostQuotaSlots = %d, want 1 for the reaped ticket", st.LostQuotaSlots)
	}
	if got := st.Available(); got != availableBefore || got != 49 {
		t.Errorf("Available() = %d, want 49 — reaping must consume the slot, not return it", got)
	}
}

func TestAbandonedStatusZeroAfterReapIsExpected(t *testing.T) {
	cfg := state.Config{
		BucketLimit:               50,
		PolicyWindowSec:           30,
		SustainedLimit:            1000,
		SustainedWindowSec:        900,
		SustainedMinLimit:         25,
		SustainedMaxLimit:         1200,
		TicketTTLSec:              3,
		ApplianceMaxFraction:      0.7,
		ApplianceActiveWindowMult: 2,
	}
	eng, st := testEngineWithConfig(t, cfg)
	now := time.Now()

	st.Lock()
	st.ActiveTickets["hung"] = &state.ActiveTicket{
		Token: "reaped-token", ApplianceID: "hung", IssuedAt: now.Add(-4 * time.Second),
	}
	st.InFlight = 1
	st.Unlock()

	if n := eng.reapTickets(now); n != 1 {
		t.Fatalf("reapTickets() reclaimed %d tickets, want 1", n)
	}

	st.Lock()
	lostAfterReap := st.LostQuotaSlots
	st.Unlock()
	if lostAfterReap != 1 {
		t.Fatalf("LostQuotaSlots = %d, want 1 after reaping", lostAfterReap)
	}

	// The client only gets around to reporting after the reaper already freed
	// the slot. The tombstone path must still treat it as expected.
	eng.HandleReport(Report{
		Token:         "reaped-token",
		ApplianceID:   "hung",
		PriorityClass: state.PriorityMedium,
		APISentAt:     now,
		APIRecvAt:     now.Add(30 * time.Second),
		NSRemaining:   -1,
		NSReset:       -1,
		NSRateLimit:   -1,
		StatusCode:    0,
	})

	st.Lock()
	abandonedReports := st.AbandonedReports
	abandonedRequests := st.AbandonedRequests
	inFlight := st.InFlight
	lostQuotaSlots := st.LostQuotaSlots
	st.Unlock()

	if abandonedReports != 1 {
		t.Errorf("AbandonedReports = %d, want 1 for a late status-0 report", abandonedReports)
	}
	if abandonedRequests != 0 {
		t.Errorf("AbandonedRequests = %d, want 0 — the live-ticket path was missed", abandonedRequests)
	}
	if inFlight != 0 {
		t.Errorf("InFlight = %d, want 0", inFlight)
	}
	if lostQuotaSlots != 1 {
		t.Errorf("LostQuotaSlots = %d, want 1 — a late report must not charge the loss twice", lostQuotaSlots)
	}

	if eng.DB != nil {
		rows, err := eng.DB.QueryRecentAnomalies(10)
		if err != nil {
			t.Fatalf("query anomalies: %v", err)
		}
		for _, row := range rows {
			if row.ApplianceID == "hung" {
				t.Errorf("late status-0 report produced an anomaly %q; want expected abandon",
					row.EventType)
			}
		}
	}
}

func TestAcquireIntentAdmissionAndReportState(t *testing.T) {
	eng, _ := testEngine(t)
	ns := testNationStore(t)
	eng.Nations = ns
	eng.IntentMode = "enforce"

	after := time.Now().UTC().Add(-time.Hour)
	ns.Record(nation.Report{
		Token: "external", ApplianceID: "issuebot-01", InstanceID: "i1",
		Intent:  &nation.Intent{Nation: "aber_uniaion", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})

	skip := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "obf-pinger-5001", InstanceID: "session-1",
		PriorityClass: state.PriorityMedium,
		Intent: &nation.Intent{
			Nation: "aber_uniaion", Action: "ping",
			Admission: &nation.Admission{SkipIfExternalLoginAfter: &after},
		},
	})
	if skip.Action != "SKIP" || skip.Token != "" || skip.Code != 0 {
		t.Fatalf("acquire outcome = %+v, want SKIP without token", skip)
	}

	proceed := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "issuebot-01", InstanceID: "session-2",
		PriorityClass: state.PriorityMedium,
		Intent: &nation.Intent{
			Nation: "aber_uniaion", Action: "issue_answer", CountsAsLogin: true,
			Admission: &nation.Admission{SkipIfExternalLoginAfter: &after},
		},
	})
	if proceed.Action != "PROCEED" || proceed.Token == "" {
		t.Fatalf("same-appliance outcome = %+v, want PROCEED", proceed)
	}

	success := true
	eng.HandleReport(Report{
		Token: proceed.Token, ApplianceID: "issuebot-01", InstanceID: "session-2",
		StatusCode: 200, Success: &success,
	})
	st, ok := ns.Get("aber_uniaion")
	if !ok || st.LastLoginAt == nil || st.LastLoginAppliance != "issuebot-01" {
		t.Fatalf("report state = %+v ok=%v", st, ok)
	}
}

func TestAcquireIntentShadowReturnsProceed(t *testing.T) {
	eng, _ := testEngine(t)
	ns := testNationStore(t)
	eng.Nations = ns
	eng.IntentMode = "shadow"

	after := time.Now().UTC().Add(-time.Hour)
	ns.Record(nation.Report{
		Token: "external", ApplianceID: "issuebot-01", InstanceID: "i1",
		Intent:  &nation.Intent{Nation: "n", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})
	out := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "obf-pinger", InstanceID: "i2",
		PriorityClass: state.PriorityMedium,
		Intent: &nation.Intent{
			Nation: "n", Action: "ping",
			Admission: &nation.Admission{SkipIfExternalLoginAfter: &after},
		},
	})
	if out.Action != "PROCEED" || out.Token == "" || out.WouldSkip != "external_login" {
		t.Fatalf("shadow outcome = %+v, want PROCEED with would_skip", out)
	}
}
