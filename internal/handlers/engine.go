// Package handlers contains all HTTP handlers for the CAS.
// The handlers share a single *Engine which coordinates State, Queue, and DB.
package handlers

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/rotenaple/ns-cas/internal/db"
	"github.com/rotenaple/ns-cas/internal/nation"
	"github.com/rotenaple/ns-cas/internal/queue"
	"github.com/rotenaple/ns-cas/internal/state"
)

// Report is the payload of POST /report.
type Report struct {
	Token             string    `json:"token"`
	ApplianceID       string    `json:"appliance_id"`
	InstanceID        string    `json:"instance_id,omitempty"`
	PriorityClass     string    `json:"priority_class"`
	NextPriorityClass string    `json:"next_priority_class,omitempty"`
	Backlog           int       `json:"backlog,omitempty"` // pending requests for the next acquire (combined flow)
	QueuedAt          time.Time `json:"queued_at"`
	AcquiredAt        time.Time `json:"acquired_at"`
	APISentAt         time.Time `json:"api_sent_at"`
	APIRecvAt         time.Time `json:"api_recv_at"`
	NSRemaining       int       `json:"ns_remaining"`
	NSReset           int       `json:"ns_reset"`
	NSRateLimit       int       `json:"ns_rate_limit"`
	NSPolicy          string    `json:"ns_policy,omitempty"` // ratelimit-policy, e.g. "50;w=30"
	StatusCode        int       `json:"status_code"`
	RetryAfter        int       `json:"retry_after"`

	// Phase 3 intent result. Success is a pointer so an old client that omits
	// it is distinguishable from an explicit failure.
	Success  *bool  `json:"success,omitempty"`
	EventID  string `json:"event_id,omitempty"`
	Metadata string `json:"metadata,omitempty"`

	// ReleaseLease releases the intent's nation lease on terminal reports.
	// Single-action clients set this; multi-call clients release explicitly.
	ReleaseLease bool `json:"release_lease,omitempty"`
}

// AcquireRequest is the payload of POST /acquire.
type AcquireRequest struct {
	ApplianceID   string               `json:"appliance_id"`
	InstanceID    string               `json:"instance_id,omitempty"`
	PriorityClass string               `json:"priority_class"`
	Backlog       int                  `json:"backlog,omitempty"` // pending requests behind this one
	Intent        *nation.Intent       `json:"intent,omitempty"`
	Lease         *nation.LeaseRequest `json:"lease,omitempty"`
}

// clientKey scopes active tickets and queue entries to an individual instance
// when InstanceID is provided, while keeping ApplianceID for telemetry/filtering.
func clientKey(applianceID, instanceID string) string {
	if instanceID == "" {
		return applianceID
	}
	return applianceID + ":" + instanceID
}

// Engine coordinates shared state, the priority queue, and analytics DB.
type Engine struct {
	State    *state.State
	Queue    *queue.Queue
	DB       *db.DB
	MaxQueue int

	// Nations is the optional per-nation intent ledger. When nil, intent
	// metadata is ignored and old clients behave exactly as before.
	Nations    *nation.Store
	IntentMode string // off | shadow | enforce (empty = enforce)

	// Notifier broadcasts state-change signals to SSE subscribers.
	Notifier *Notifier

	// notifyChan is buffered; a send unblocks the dispatch loop after state changes.
	notifyChan chan struct{}
}

// NewEngine constructs an Engine and launches background goroutines.
func NewEngine(s *state.State, q *queue.Queue, database *db.DB, maxQueue int) *Engine {
	e := &Engine{
		State:      s,
		Queue:      q,
		DB:         database,
		MaxQueue:   maxQueue,
		Notifier:   NewNotifier(),
		notifyChan: make(chan struct{}, 64),
	}
	go e.ticketReaper()
	go e.dispatchLoop()
	return e
}

// notify pings the dispatch loop non-blockingly.
func (e *Engine) notify() {
	select {
	case e.notifyChan <- struct{}{}:
	default:
	}
}

// ---- analytics ----
//
// Telemetry must never be able to fail a dispatch, so each write is fire-and-
// forget and tolerates a missing database. That also lets the quota logic be
// tested without one: go-sqlite3 needs cgo, which not every environment has.

func (e *Engine) recordLog(entry db.LogEntry) {
	if e.DB == nil {
		return
	}
	go e.DB.WriteLog(entry)
}

func (e *Engine) recordWindow(entry db.WindowEntry) {
	if e.DB == nil {
		return
	}
	go e.DB.WriteWindow(entry)
}

// recordReportLog persists a completed report unless it was an abandoned
// request, which has no trustworthy NS headers to record.
func (e *Engine) recordReportLog(res reportResult) {
	if res.skipLog {
		return
	}
	e.recordLog(res.logEntry)
}

func (e *Engine) recordAnomaly(eventType, applianceID, token, detail string) {
	if e.DB == nil {
		return
	}
	go e.DB.WriteAnomaly(eventType, applianceID, token, detail)
}

// ---- Acquire ----

// AcquireOutcome is the full result of an acquire, including the optional
// intent verdict. Token/ch/code retain the old behavior.
type AcquireOutcome struct {
	Token       string
	Wait        chan bool
	Code        int
	Action      string // PROCEED | SKIP | BUSY
	Reason      string
	WouldSkip   string
	State       *nation.State
	Lease       *nation.Lease
	LeaseHolder *nation.Lease
	RetryAt     *time.Time
	AutoLease   bool
}

// TryAcquire preserves the original signature for existing callers and tests.
func (e *Engine) TryAcquire(req AcquireRequest) (token string, ch chan bool, code int) {
	out := e.TryAcquireOutcome(req)
	return out.Token, out.Wait, out.Code
}

// TryAcquireOutcome attempts to immediately grant a ticket when quota is
// available, or enqueues a long-poll waiter. Optional intent admission happens
// before quota is touched; a SKIP consumes no slot.
func (e *Engine) TryAcquireOutcome(req AcquireRequest) AcquireOutcome {
	out := AcquireOutcome{Action: "PROCEED"}

	e.State.Lock()
	defer e.State.Unlock()

	key := clientKey(req.ApplianceID, req.InstanceID)

	// Reject if this client instance already has an active ticket.
	if _, exists := e.State.ActiveTickets[key]; exists {
		out.Code = 409
		return out
	}

	// Also reject if this client instance is already in the wait queue (duplicate long-poll).
	if e.Queue.HasAppliance(key) {
		out.Code = 409
		return out
	}

	if req.Intent != nil {
		if msg := nation.ValidateIntent(req.Intent); msg != "" {
			out.Code = 400
			out.Reason = msg
			return out
		}
		if e.Nations != nil {
			admit := e.Nations.Admit(req.Intent, req.ApplianceID, req.InstanceID, intentMode(e.IntentMode))
			if admit.State.Nation != "" {
				out.State = &admit.State
			}
			if admit.Invalid != "" {
				out.Code = 400
				out.Reason = admit.Invalid
				return out
			}
			if admit.Reason != "" {
				out.Reason = admit.Reason
			}
			if admit.WouldSkip {
				out.WouldSkip = admit.Reason
			}
			if admit.Busy {
				out.Code = 409
				out.Action = "BUSY"
				out.LeaseHolder = admit.Lease
				out.RetryAt = admit.RetryAt
				log.Printf("[acquire] intent busy appliance=%s instance=%s nation=%s reason=%s",
					req.ApplianceID, req.InstanceID, req.Intent.Nation, admit.Reason)
				return out
			}
			if admit.Skip {
				out.Action = "SKIP"
				out.LeaseHolder = admit.Lease
				out.RetryAt = admit.RetryAt
				log.Printf("[acquire] intent skip appliance=%s instance=%s nation=%s reason=%s",
					req.ApplianceID, req.InstanceID, req.Intent.Nation, admit.Reason)
				return out
			}
			if admit.Lease != nil {
				out.Lease = admit.Lease
			}
		}
	}

	if req.Lease != nil {
		if e.Nations == nil {
			out.Code = 400
			out.Reason = "nation ledger disabled"
			return out
		}
		if req.Intent == nil {
			out.Code = 400
			out.Reason = "lease requires intent"
			return out
		}
		leaseName := nation.Normalize(req.Lease.Nation)
		if leaseName == "" {
			leaseName = nation.Normalize(req.Intent.Nation)
		}
		if leaseName != nation.Normalize(req.Intent.Nation) {
			out.Code = 400
			out.Reason = "lease nation must match intent"
			return out
		}
		action := strings.TrimSpace(req.Lease.Action)
		if action == "" {
			action = req.Intent.Action
		}
		ttl := time.Duration(req.Lease.TTLSeconds) * time.Second
		// An auto-lease is acquired before the long-poll, so it must survive a
		// 30 s queue wait plus the ticket's short lifetime.
		if ttl < 60*time.Second {
			ttl = 60 * time.Second
		}
		res := e.Nations.AcquireLease(leaseName, req.ApplianceID, req.InstanceID, action, ttl)
		if res.Holder != nil {
			out.Code = 409
			out.Action = "BUSY"
			out.Reason = res.Reason
			out.LeaseHolder = res.Holder
			out.RetryAt = res.RetryAt
			return out
		}
		if res.Lease == nil {
			out.Code = 400
			out.Reason = res.Reason
			return out
		}
		out.Lease = res.Lease
		out.AutoLease = true
		req.Intent.LeaseToken = res.Lease.Token
	}

	bp, ok := state.BasePriorities[req.PriorityClass]
	if !ok {
		bp = state.BasePriorities[state.PriorityMedium]
	}

	// Track demand for class budget allocation at the next window boundary.
	// Use the normalised class name so unknown values don't leak into DemandSum.
	demandClass := req.PriorityClass
	if _, valid := state.BasePriorities[demandClass]; !valid {
		demandClass = state.PriorityMedium
	}
	e.State.DemandSum[demandClass] += 1 + req.Backlog
	// Fairness demand is per appliance and ignores backlog: one acquire call is
	// one future ticket, and backlog is already reflected in class demand.
	e.State.NoteApplianceDemand(req.ApplianceID)

	if e.State.CanDispatch() && e.State.CanGrantAppliance(req.ApplianceID) {
		// Immediate grant.
		tok := uuid.New().String()
		ticket := &state.ActiveTicket{
			Token:       tok,
			ApplianceID: req.ApplianceID,
			InstanceID:  req.InstanceID,
			Intent:      req.Intent,
			IssuedAt:    time.Now(),
		}
		e.State.InFlight++
		e.State.DeductSustained()
		e.State.NoteApplianceGrant(req.ApplianceID)
		ticket.ExpectedRemaining = e.State.LocalRemaining - e.State.InFlight - e.State.LostQuotaSlots
		e.State.ActiveTickets[key] = ticket
		log.Printf("[acquire] immediate grant appliance=%s instance=%s token=%s in_flight=%d remaining=%d sustained=%d/%d",
			req.ApplianceID, req.InstanceID, tok, e.State.InFlight, e.State.LocalRemaining, e.State.SustainedUsed, e.State.SustainedLimit)
		e.Notifier.Notify()
		out.Token = tok
		return out
	}

	// Check queue capacity.
	if e.Queue.Len() >= e.MaxQueue {
		out.Code = 503
		return out
	}

	// Enqueue long-poll waiter.
	ch := make(chan bool, 1)
	e.Queue.Enqueue(&queue.Item{
		Key:           key,
		ApplianceID:   req.ApplianceID,
		InstanceID:    req.InstanceID,
		Intent:        req.Intent,
		PriorityClass: req.PriorityClass,
		BasePriority:  bp,
		QueuedAt:      time.Now(),
		Backlog:       req.Backlog,
		ResponseChan:  ch,
	})
	log.Printf("[acquire] queued appliance=%s instance=%s priority=%s queue_depth=%d", req.ApplianceID, req.InstanceID, req.PriorityClass, e.Queue.Len())
	e.Notifier.Notify()
	out.Wait = ch
	return out
}

func intentMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "off", "shadow", "enforce":
		return strings.ToLower(strings.TrimSpace(mode))
	case "":
		return "enforce"
	default:
		return "enforce"
	}
}

// GrantFromQueue grants a ticket to the item retrieved from the queue.
// Returns the issued token.
func (e *Engine) GrantFromQueue(item *queue.Item) string {
	key := item.Key
	if key == "" {
		key = item.ApplianceID
	}
	tok := uuid.New().String()
	ticket := &state.ActiveTicket{
		Token:       tok,
		ApplianceID: item.ApplianceID,
		InstanceID:  item.InstanceID,
		Intent:      item.Intent,
		IssuedAt:    time.Now(),
	}
	e.State.InFlight++
	e.State.DeductSustained()
	e.State.NoteApplianceGrant(item.ApplianceID)
	ticket.ExpectedRemaining = e.State.LocalRemaining - e.State.InFlight - e.State.LostQuotaSlots
	e.State.ActiveTickets[key] = ticket
	log.Printf("[dispatch] grant appliance=%s key=%s token=%s in_flight=%d remaining=%d sustained=%d/%d",
		item.ApplianceID, key, tok, e.State.InFlight, e.State.LocalRemaining, e.State.SustainedUsed, e.State.SustainedLimit)
	return tok
}

// RemoveFromQueue removes a client key from the wait queue (long-poll timed out).
func (e *Engine) RemoveFromQueue(key string) {
	e.State.Lock()
	e.Queue.Remove(key)
	e.State.Unlock()
}

// ---- Shared report processing ----

type reportResult struct {
	ok         bool
	isLockdown bool
	skipLog    bool // abandoned request: no NS headers, do not persist a log row
	logEntry   db.LogEntry
	ticket     *state.ActiveTicket
}

// processReportUnderLock handles the report processing while caller holds state.Lock().
// If ok=false, the token was unmatched and the lock has been released.
// If ok=true, the lock is still held and the caller must unlock.
func (e *Engine) processReportUnderLock(r Report) reportResult {
	key := clientKey(r.ApplianceID, r.InstanceID)
	ticket, ok := e.State.ActiveTickets[key]
	if !ok || ticket.Token != r.Token {
		// A report for a token the reaper already reclaimed is the expected
		// abandon path when NationStates hangs and the client moves on. Count it
		// as such instead of writing an unmatched-token anomaly, so a few hung
		// requests do not look like a broken client.
		expectedAbandon := e.State.ConsumeExpiredToken(r.Token, time.Now())
		if expectedAbandon {
			e.State.AbandonedReports++
		}
		e.State.Unlock()
		if expectedAbandon {
			log.Printf("[report] late report after ticket expiry (expected abandon) appliance=%s instance=%s token=%s",
				r.ApplianceID, r.InstanceID, r.Token)
			return reportResult{ok: false}
		}
		log.Printf("[report] anomaly: unmatched token appliance=%s instance=%s token=%s", r.ApplianceID, r.InstanceID, r.Token)
		e.recordAnomaly("unmatched_token", r.ApplianceID, r.Token,
			fmt.Sprintf("known_token=%v", func() string {
				if ticket != nil {
					return ticket.Token
				}
				return "none"
			}()))
		return reportResult{ok: false}
	}

	delete(e.State.ActiveTickets, key)
	e.State.InFlight--

	// status_code=0 means the client abandoned a hung NS request. There are no
	// rate-limit headers, so folding the negative placeholders into quota state
	// or counting this as a completed window report would corrupt accounting.
	// Release the slot and record the abandon, but leave the budget untouched.
	if r.StatusCode == 0 {
		e.State.AbandonedRequests++
		// The hung call may already have spent a slot at NationStates even
		// though no headers came back. Keep the slot consumed rather than
		// returning it to the budget.
		e.State.LostQuotaSlots++
		log.Printf("[report] abandoned request appliance=%s instance=%s token=%s (status_code=0, lost_slot=true)",
			r.ApplianceID, r.InstanceID, r.Token)
		// No api_logs row: it would carry sentinel negative quota values and
		// distort the dashboard's external-usage and latency series.
		return reportResult{ok: true, skipLog: true, ticket: ticket}
	}

	if r.NSRateLimit > 0 {
		e.State.BucketLimit = r.NSRateLimit
	}

	if !e.State.Calibrated {
		e.State.LocalRemaining = r.NSRemaining
		e.State.Calibrated = true
		log.Printf("[report] calibrated: remaining=%d bucket=%d", r.NSRemaining, e.State.BucketLimit)
	}

	if r.StatusCode == 429 {
		// A 429 still carries the rate-limit headers, so fold them in before
		// serving the penalty: NS reports how long the penalty lasts, and that
		// duration drives the sustained window rather than a configured
		// assumption. A missing or zero Retry-After keeps the window CAS has
		// already learned instead of collapsing the penalty to nothing, which is
		// what previously turned a 429 into an immediate half-bucket re-dispatch
		// and then another 429.
		e.State.NoteHeaders(e.headersFrom(r), r.APIRecvAt)
		p := e.State.NotePenalty(r.RetryAfter)
		log.Printf("[report] penalty appliance=%s: window %ds->%ds sustained_limit %d->%d until=%s penalties_total=%d",
			r.ApplianceID, p.OldWindowSec, p.NewWindowSec,
			p.OldLimit, p.NewLimit, p.Until.Format(time.RFC3339), e.State.Penalties)
		snapTicket := *ticket
		return reportResult{
			ok:         true,
			isLockdown: true,
			logEntry:   buildEntry(r, snapTicket, 0),
			ticket:     ticket,
		}
	}

	// Ignore late reports from an expiring previous window once another
	// response has already opened a fresh one, so they neither overwrite the
	// fresh LocalRemaining nor pollute external-usage accounting.
	staleWindowReport := e.State.WindowActive && e.State.WindowReports > 0 &&
		ticket.IssuedAt.Before(e.State.WindowStartTime) &&
		r.NSReset > 0 && r.NSReset < e.State.PolicyWindow()/2 &&
		time.Until(e.State.WindowEndTime) > time.Duration(e.State.PolicyWindow()*3/4)*time.Second

	impliedLegacy := 0
	if !staleWindowReport {
		e.observeQuota(r)
		impliedLegacy = e.State.NoteLegacyUsage(r.NSRemaining)
		if impliedLegacy > 0 {
			log.Printf("[report] legacy usage detected: implied=%d appliance=%s", impliedLegacy, r.ApplianceID)
		}
	}

	snapTicket := *ticket
	return reportResult{
		ok:         true,
		isLockdown: false,
		logEntry:   buildEntry(r, snapTicket, impliedLegacy),
		ticket:     ticket,
	}
}

// headersFrom lifts the rate-limit headers out of a report.
func (e *Engine) headersFrom(r Report) state.Headers {
	return state.Headers{
		Limit:     r.NSRateLimit,
		Policy:    r.NSPolicy,
		Remaining: r.NSRemaining,
		ResetSec:  r.NSReset,
	}
}

// ---- dispatchLoop ----

// dispatchLoop drains the priority queue whenever state changes are signalled.
// It runs in a dedicated goroutine and is the only place Queue.PopBest is called.
// Each iteration checks both the overall CanDispatch gate and the per-class quota.
// If the best-priority item's class (and the shared pool) are both exhausted the loop
// breaks immediately — remaining items wait for the next window reset.
func (e *Engine) dispatchLoop() {
	for range e.notifyChan {
		e.State.Lock()
		for e.State.CanDispatch() && e.Queue.Len() > 0 {
			item := e.popBestGrantable()
			if item == nil {
				// Every waiting appliance is at its fair-share cap. Leave the
				// queue intact; the next window reset releases it.
				break
			}

			if e.State.HasClassQuota(item.PriorityClass) {
				e.State.DeductClassQuota(item.PriorityClass)
			} else if e.State.HasSharedQuota() {
				e.State.DeductShared()
			} else {
				// Neither class quota nor shared pool has capacity; re-queue the
				// item and stop — no further dispatches until the next window.
				e.Queue.Enqueue(item)
				break
			}

			itemKey := item.Key
			if itemKey == "" {
				itemKey = item.ApplianceID
			}
			tok := e.GrantFromQueue(item)
			select {
			case item.ResponseChan <- true:
				e.State.Unlock()
				e.storeQueueToken(itemKey, tok)
				e.State.Lock()
			default:
				// Handler already gone (timed out); reclaim slot.
				delete(e.State.ActiveTickets, itemKey)
				e.State.InFlight--
				e.State.RevokeApplianceGrant(item.ApplianceID)
			}
		}
		e.State.Unlock()
		e.Notifier.Notify()
	}
}

// popBestGrantable removes and returns the highest-priority queued item whose
// appliance still has fair-share capacity. Higher-priority items that are over
// their cap are held back and re-enqueued, so a bursty appliance cannot sit on
// top of the queue and block everyone else.
// The caller must hold the state lock.
func (e *Engine) popBestGrantable() *queue.Item {
	var skipped []*queue.Item
	for e.Queue.Len() > 0 {
		item := e.Queue.PopBest()
		if e.State.CanGrantAppliance(item.ApplianceID) {
			for _, held := range skipped {
				e.Queue.Enqueue(held)
			}
			return item
		}
		skipped = append(skipped, item)
	}
	for _, held := range skipped {
		e.Queue.Enqueue(held)
	}
	return nil
}

// queueTokens maps applianceID → token for items granted by the dispatch loop.
// Protected by queueTokenMu.
var (
	queueTokensMu = make(chan struct{}, 1)
	queueTokenMap = map[string]string{}
)

func init() { queueTokensMu <- struct{}{} }

func (e *Engine) storeQueueToken(applianceID, token string) {
	<-queueTokensMu
	queueTokenMap[applianceID] = token
	queueTokensMu <- struct{}{}
}

// ConsumeQueueToken retrieves and deletes the token stored for a just-woken waiter.
func (e *Engine) ConsumeQueueToken(applianceID string) (string, bool) {
	<-queueTokensMu
	tok, ok := queueTokenMap[applianceID]
	if ok {
		delete(queueTokenMap, applianceID)
	}
	queueTokensMu <- struct{}{}
	return tok, ok
}

// ---- Telemetry ----

// HandleReport processes a /report payload. It updates State, logs to DB,
// detects window boundaries, and notifies the dispatch loop.
func (e *Engine) HandleReport(r Report) {
	e.State.Lock()
	res := e.processReportUnderLock(r)
	if !res.ok {
		return
	}
	e.State.Unlock()
	if e.Nations != nil && res.ticket != nil && res.ticket.Intent != nil {
		success := r.StatusCode >= 200 && r.StatusCode < 300
		if r.StatusCode == 0 {
			success = false
		} else if r.Success != nil {
			success = *r.Success
		}
		e.Nations.Record(nation.Report{
			Token:       r.Token,
			ApplianceID: res.ticket.ApplianceID,
			InstanceID:  res.ticket.InstanceID,
			Intent:      res.ticket.Intent,
			Success:     success,
			EventID:     r.EventID,
			Metadata:    r.Metadata,
		})
		e.releaseReportLease(r, res.ticket)
	}
	e.recordReportLog(res)
	e.notify()
	e.Notifier.Notify()
}

// releaseReportLease releases a single-action lease when the client asked the
// report to do so. The lease token was bound to the ticket's intent at acquire.
func (e *Engine) releaseReportLease(r Report, ticket *state.ActiveTicket) {
	if !r.ReleaseLease || e.Nations == nil || ticket == nil || ticket.Intent == nil ||
		ticket.Intent.LeaseToken == "" {
		return
	}
	if _, err := e.Nations.ReleaseLease(ticket.Intent.LeaseToken, ticket.ApplianceID, ticket.InstanceID); err != nil {
		log.Printf("[lease] release on report %s: %v", ticket.Intent.Nation, err)
	}
}

// TryReportAndAcquire processes a report and immediately attempts to acquire
// the next ticket for the same appliance, all under a single lock acquisition.
// Returns the same shape as TryAcquire: (token, ch, code).
func (e *Engine) TryReportAndAcquire(r Report) (token string, ch chan bool, code int) {
	if r.NextPriorityClass == "" {
		r.NextPriorityClass = "P2_MEDIUM"
	}

	e.State.Lock()
	res := e.processReportUnderLock(r)
	if !res.ok {
		return "", nil, 409
	}
	if res.isLockdown {
		e.State.Unlock()
		if e.Nations != nil && res.ticket != nil {
			e.Nations.Record(nation.Report{
				Token: r.Token, ApplianceID: res.ticket.ApplianceID,
				InstanceID: res.ticket.InstanceID, Intent: res.ticket.Intent,
				Success: false, EventID: r.EventID, Metadata: r.Metadata,
			})
			e.releaseReportLease(r, res.ticket)
		}
		e.recordReportLog(res)
		e.notify()
		e.Notifier.Notify()
		return "", nil, 429
	}
	if e.Nations != nil && res.ticket != nil {
		success := r.StatusCode >= 200 && r.StatusCode < 300
		if r.StatusCode == 0 {
			success = false
		} else if r.Success != nil {
			success = *r.Success
		}
		e.Nations.Record(nation.Report{
			Token: r.Token, ApplianceID: res.ticket.ApplianceID,
			InstanceID: res.ticket.InstanceID, Intent: res.ticket.Intent,
			Success: success, EventID: r.EventID, Metadata: r.Metadata,
		})
		e.releaseReportLease(r, res.ticket)
	}

	// Track demand for the next acquire's class so the window budget is informed.
	nextClass := r.NextPriorityClass
	if _, valid := state.BasePriorities[nextClass]; !valid {
		nextClass = state.PriorityMedium
	}
	e.State.DemandSum[nextClass] += 1 + r.Backlog
	e.State.NoteApplianceDemand(r.ApplianceID)

	key := clientKey(r.ApplianceID, r.InstanceID)

	// Acquire logic — lock still held, active ticket already freed by report.
	if e.State.CanDispatch() && e.State.CanGrantAppliance(r.ApplianceID) {
		tok := uuid.New().String()
		ticket := &state.ActiveTicket{
			Token:       tok,
			ApplianceID: r.ApplianceID,
			IssuedAt:    time.Now(),
		}
		e.State.InFlight++
		e.State.DeductSustained()
		e.State.NoteApplianceGrant(r.ApplianceID)
		ticket.ExpectedRemaining = e.State.LocalRemaining - e.State.InFlight - e.State.LostQuotaSlots
		e.State.ActiveTickets[key] = ticket
		log.Printf("[acquire] immediate grant (combined) appliance=%s instance=%s token=%s in_flight=%d remaining=%d sustained=%d/%d",
			r.ApplianceID, r.InstanceID, tok, e.State.InFlight, e.State.LocalRemaining, e.State.SustainedUsed, e.State.SustainedLimit)
		e.State.Unlock()
		e.recordReportLog(res)
		e.notify()
		e.Notifier.Notify()
		return tok, nil, 0
	}

	if e.Queue.Len() >= e.MaxQueue {
		e.State.Unlock()
		e.recordReportLog(res)
		e.notify()
		e.Notifier.Notify()
		return "", nil, 503
	}

	bp, ok := state.BasePriorities[r.NextPriorityClass]
	if !ok {
		bp = state.BasePriorities[state.PriorityMedium]
	}
	ch = make(chan bool, 1)
	e.Queue.Enqueue(&queue.Item{
		Key:           key,
		ApplianceID:   r.ApplianceID,
		PriorityClass: r.NextPriorityClass,
		BasePriority:  bp,
		QueuedAt:      time.Now(),
		Backlog:       r.Backlog,
		ResponseChan:  ch,
	})
	log.Printf("[acquire] queued (combined) appliance=%s instance=%s priority=%s queue_depth=%d",
		r.ApplianceID, r.InstanceID, r.NextPriorityClass, e.Queue.Len())
	e.State.Unlock()
	e.recordReportLog(res)
	e.notify()
	e.Notifier.Notify()
	return "", ch, 0
}

func buildEntry(r Report, ticket state.ActiveTicket, impliedLegacy int) db.LogEntry {
	var latMs float64
	if !r.APISentAt.IsZero() && !r.APIRecvAt.IsZero() {
		latMs = float64(r.APIRecvAt.Sub(r.APISentAt).Milliseconds())
	}
	return db.LogEntry{
		Token:              r.Token,
		ApplianceID:        r.ApplianceID,
		PriorityClass:      r.PriorityClass,
		QueuedAt:           r.QueuedAt,
		AcquiredAt:         r.AcquiredAt,
		APISentAt:          r.APISentAt,
		APIRecvAt:          r.APIRecvAt,
		NSRemaining:        r.NSRemaining,
		NSReset:            r.NSReset,
		StatusCode:         r.StatusCode,
		EstimatedLatencyMs: latMs,
		ExpectedRemaining:  ticket.ExpectedRemaining,
		ImpliedLegacyUsage: impliedLegacy,
	}
}

// ---- Quota observation (called with state.Lock held) ----

// observeQuota folds the rate-limit headers into state and records what they say
// about CAS's own model.
//
// CAS runs on what NationStates reports rather than on a window it infers for
// itself: ratelimit-limit is the allowance, ratelimit-policy's w= is how long a
// reported remaining stays trustworthy, and ratelimit-remaining is the budget
// left. What the headers cannot tell CAS is why its view and NS's disagree, so
// the disagreement is recorded rather than guessed at.
// Called with state.Lock held.
func (e *Engine) observeQuota(r Report) {
	casRemaining := e.State.LocalRemaining - e.State.LostQuotaSlots
	if casRemaining < 0 {
		casRemaining = 0
	}

	e.State.NoteHeaders(e.headersFrom(r), r.APIRecvAt)

	if e.State.ConsumeWindowOpened() {
		e.recordWindow(db.WindowEntry{
			WindowStart:  e.State.WindowStartTime,
			WindowEnd:    e.State.WindowEndTime,
			DetectedVia:  "ns_headers",
			TriggerToken: r.Token,
		})
	}

	// NS reporting an empty budget while CAS still believes it holds some means
	// the sustained allowance is too generous, or something outside CAS spent the
	// quota. Either way it is worth seeing, because it is the only signal that the
	// limit CAS is enforcing does not match the limit NS is enforcing.
	if r.NSRemaining == 0 && casRemaining > 0 {
		e.recordAnomaly("ns_exhausted", r.ApplianceID, r.Token, fmt.Sprintf(
			"cas_remaining=%d policy_window_sec=%d sustained_used=%d sustained_limit=%d sustained_window_sec=%d",
			casRemaining, e.State.PolicyWindow(), e.State.SustainedUsed, e.State.SustainedLimit, e.State.SustainedWindowSec))
		log.Printf("[report] NS out of budget while cas held %d (policy_window=%ds sustained=%d/%d) appliance=%s",
			casRemaining, e.State.PolicyWindow(), e.State.SustainedUsed, e.State.SustainedLimit, r.ApplianceID)
	}
}

// ---- Stale ticket reaper ----

func (e *Engine) ticketReaper() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		e.reapTickets(time.Now())
	}
}

// reapTickets reclaims tickets older than the configured TTL and notifies the
// dispatcher. Extracted from the ticker loop so tests can drive a specific
// clock without waiting on wall time.
func (e *Engine) reapTickets(now time.Time) int {
	e.State.Lock()
	expired := e.State.ExpireTickets(now)
	for _, ticket := range expired {
		// Expected path: the NS call hung, the client gave up, and the slot is
		// being returned. This is logged but deliberately not recorded as an
		// anomaly.
		log.Printf("[reaper] reclaimed ticket appliance=%s token=%s age=%s (expected abandon)",
			ticket.ApplianceID, ticket.Token, now.Sub(ticket.IssuedAt))
	}
	e.State.Unlock()
	e.notify()
	e.Notifier.Notify()
	return len(expired)
}
