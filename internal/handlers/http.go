package handlers

import (
	"encoding/json"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/rotenaple/ns-cas/internal/nation"
)

// RegisterRoutes wires all HTTP routes on the given mux.
func RegisterRoutes(mux *http.ServeMux, eng *Engine) {
	mux.HandleFunc("/acquire", eng.handleAcquire)
	mux.HandleFunc("/report", eng.handleReport)
	mux.HandleFunc("/report-and-acquire", eng.handleReportAndAcquire)
	mux.HandleFunc("/v1/leases", eng.handleLeaseAcquire)
	mux.HandleFunc("/v1/leases/renew", eng.handleLeaseRenew)
	mux.HandleFunc("/v1/leases/release", eng.handleLeaseRelease)
	mux.HandleFunc("/v1/leases/", eng.handleLeaseGet)
	mux.HandleFunc("/v1/nations/query", eng.handleNationQuery)
	mux.HandleFunc("/v1/nations/", eng.handleNationGet)
	mux.HandleFunc("/status", eng.handleStatus)
	mux.HandleFunc("/healthz", eng.handleHealthz)
}

// ---- POST /acquire ----

func (e *Engine) handleAcquire(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req AcquireRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ApplianceID == "" {
		http.Error(w, "bad request: appliance_id required", http.StatusBadRequest)
		return
	}
	if req.PriorityClass == "" {
		req.PriorityClass = "P2_MEDIUM"
	}

	out := e.TryAcquireOutcome(req)

	switch out.Code {
	case 400:
		http.Error(w, `{"error":"`+out.Reason+`"}`, http.StatusBadRequest)
		return
	case 409:
		if out.Action == "BUSY" {
			resp := map[string]any{
				"action": "BUSY",
				"reason": out.Reason,
			}
			if out.LeaseHolder != nil {
				resp["holder"] = out.LeaseHolder
			}
			if out.RetryAt != nil {
				resp["retry_at"] = out.RetryAt.UTC().Format(time.RFC3339Nano)
			}
			writeJSON(w, http.StatusConflict, resp)
			return
		}
		http.Error(w, `{"error":"appliance already holds an active ticket"}`, http.StatusConflict)
		return
	case 503:
		e.releaseAutoLease(out, req)
		http.Error(w, `{"error":"queue full"}`, http.StatusServiceUnavailable)
		return
	}

	if out.Action == "SKIP" {
		resp := map[string]any{"action": "SKIP", "reason": out.Reason}
		if out.State != nil {
			resp["state"] = out.State
		}
		if out.LeaseHolder != nil {
			resp["holder"] = out.LeaseHolder
		}
		if out.RetryAt != nil {
			resp["retry_at"] = out.RetryAt.UTC().Format(time.RFC3339Nano)
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}

	writeAcquireResponse := func(token string) {
		resp := map[string]any{"action": "PROCEED"}
		if token != "" {
			resp["token"] = token
		}
		if out.State != nil {
			resp["state"] = out.State
		}
		if out.WouldSkip != "" {
			resp["would_skip"] = out.WouldSkip
		}
		if out.Lease != nil {
			resp["lease"] = out.Lease
		}
		writeJSON(w, http.StatusOK, resp)
	}

	if out.Token != "" {
		// Immediate grant.
		writeAcquireResponse(out.Token)
		return
	}

	key := clientKey(req.ApplianceID, req.InstanceID)

	// Long-poll: wait up to 30 s for a slot.
	const pollTimeout = 30 * time.Second
	timer := time.NewTimer(pollTimeout)
	defer timer.Stop()

	select {
	case granted, ok := <-out.Wait:
		if !ok || !granted {
			e.RemoveFromQueue(key)
			http.Error(w, `{"error":"no slot available"}`, http.StatusServiceUnavailable)
			return
		}
		// Retrieve token stored by dispatch loop.
		tok, found := e.ConsumeQueueToken(key)
		if !found {
			// Race: dispatch loop stored nothing (should not happen).
			log.Printf("[acquire] token missing after grant appliance=%s", req.ApplianceID)
			http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
			return
		}
		writeAcquireResponse(tok)

	case <-timer.C:
		e.RemoveFromQueue(key)
		e.releaseAutoLease(out, req)
		http.Error(w, `{"error":"timeout waiting for slot"}`, http.StatusServiceUnavailable)

	case <-r.Context().Done():
		e.RemoveFromQueue(key)
		e.releaseAutoLease(out, req)
		// Client disconnected; nothing to send.
	}
}

// releaseAutoLease undoes a lease that was acquired only as part of a
// single-action acquire but never reached a ticket (queue full/timeout/cancel).
func (e *Engine) releaseAutoLease(out AcquireOutcome, req AcquireRequest) {
	if !out.AutoLease || out.Lease == nil || e.Nations == nil {
		return
	}
	if _, err := e.Nations.ReleaseLease(out.Lease.Token, req.ApplianceID, req.InstanceID); err != nil {
		log.Printf("[lease] release after failed acquire %s: %v", out.Lease.Nation, err)
	}
}

// ---- POST /report ----

func (e *Engine) handleReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var rep Report
	if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if rep.Token == "" || rep.ApplianceID == "" {
		http.Error(w, "bad request: token and appliance_id required", http.StatusBadRequest)
		return
	}

	// Process the report before acknowledging so intent state is visible to the
	// next acquire. Quota persistence/logging still happens on background
	// writers where applicable; the in-memory update is cheap.
	e.HandleReport(rep)
	w.WriteHeader(http.StatusNoContent)
}

// ---- POST /report-and-acquire ----

func (e *Engine) handleReportAndAcquire(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var rep Report
	if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if rep.Token == "" || rep.ApplianceID == "" {
		http.Error(w, "bad request: token and appliance_id required", http.StatusBadRequest)
		return
	}

	token, ch, code := e.TryReportAndAcquire(rep)

	switch code {
	case 409:
		http.Error(w, `{"error":"report failed: unmatched token"}`, http.StatusConflict)
		return
	case 429:
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"action": "LOCKDOWN"})
		return
	case 503:
		http.Error(w, `{"error":"queue full"}`, http.StatusServiceUnavailable)
		return
	}

	if token != "" {
		writeJSON(w, http.StatusOK, map[string]string{"action": "PROCEED", "token": token})
		return
	}

	key := clientKey(rep.ApplianceID, rep.InstanceID)

	// Long-poll for the queued acquire.
	const pollTimeout = 30 * time.Second
	timer := time.NewTimer(pollTimeout)
	defer timer.Stop()

	select {
	case granted, ok := <-ch:
		if !ok || !granted {
			e.RemoveFromQueue(key)
			http.Error(w, `{"error":"no slot available"}`, http.StatusServiceUnavailable)
			return
		}
		tok, found := e.ConsumeQueueToken(key)
		if !found {
			log.Printf("[report-and-acquire] token missing after grant appliance=%s", rep.ApplianceID)
			http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"action": "PROCEED", "token": tok})

	case <-timer.C:
		e.RemoveFromQueue(key)
		http.Error(w, `{"error":"timeout waiting for slot"}`, http.StatusServiceUnavailable)

	case <-r.Context().Done():
		e.RemoveFromQueue(key)
	}
}

// ---- GET /status ----

type statusResponse struct {
	Calibrated       bool     `json:"calibrated"`
	BucketLimit      int      `json:"bucket_limit"`
	LocalRemaining   int      `json:"local_remaining"`
	InFlight         int      `json:"in_flight"`
	Available        int      `json:"available"`
	QueueDepth       int      `json:"queue_depth"`
	LostQuotaSlots   int      `json:"lost_quota_slots"`
	LockdownActive   bool     `json:"lockdown_active"`
	LockdownUntil    *string  `json:"lockdown_until,omitempty"`
	WindowActive     bool     `json:"window_active"`
	WindowEndTime    *string  `json:"window_end_time,omitempty"`
	PolicyWindowSec  int      `json:"policy_window_sec"`
	ActiveAppliances []string `json:"active_appliances"`

	// Sustained budget. SustainedLimit is the live value: a 429 halves it and a
	// clean window adds one back, so SustainedBaseline is what it recovers
	// towards. Penalties is the lifetime 429 count.
	SustainedLimit     int     `json:"sustained_limit"`
	SustainedBaseline  int     `json:"sustained_baseline"`
	SustainedUsed      int     `json:"sustained_used"`
	SustainedRemaining int     `json:"sustained_remaining"`
	SustainedWindowSec int     `json:"sustained_window_sec"`
	SustainedWindowEnd *string `json:"sustained_window_end,omitempty"`
	Penalties          int     `json:"penalties"`

	// Expected-abandon counters: tickets reclaimed by the reaper, late reports
	// that arrived after their slot was already returned, and live tickets
	// whose client reported status_code=0 after giving up on a hung NS request.
	TicketTTLSec      int `json:"ticket_ttl_sec"`
	ExpiredTickets    int `json:"expired_tickets"`
	AbandonedReports  int `json:"abandoned_reports"`
	AbandonedRequests int `json:"abandoned_requests"`

	// Per-appliance window usage. Cap is 0 when no fairness cap is active.
	ApplianceUsage []applianceUsage `json:"appliance_usage,omitempty"`

	// Phase 3 intent ledger and leases.
	IntentVersion  int    `json:"intent_version,omitempty"`
	IntentMode     string `json:"intent_mode,omitempty"`
	NationsTracked int    `json:"nations_tracked"`
	LeasesActive   int    `json:"leases_active"`
}

type applianceUsage struct {
	ApplianceID string `json:"appliance_id"`
	Grants      int    `json:"grants"`
	Demand      int    `json:"demand"`
	Cap         int    `json:"cap"`
}

func (e *Engine) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	e.State.Lock()
	defer e.State.Unlock()

	avail := e.State.Available()
	sustainedRemaining := e.State.SustainedLimit - e.State.SustainedUsed
	if sustainedRemaining < 0 {
		sustainedRemaining = 0
	}

	cfg := e.State.Config()

	resp := statusResponse{
		Calibrated:      e.State.Calibrated,
		BucketLimit:     e.State.BucketLimit,
		LocalRemaining:  e.State.LocalRemaining,
		InFlight:        e.State.InFlight,
		Available:       avail,
		QueueDepth:      e.Queue.Len(),
		LostQuotaSlots:  e.State.LostQuotaSlots,
		LockdownActive:  e.State.LockdownActive,
		WindowActive:    e.State.WindowActive,
		PolicyWindowSec: e.State.PolicyWindow(),

		SustainedLimit:     e.State.SustainedLimit,
		SustainedBaseline:  cfg.SustainedLimit,
		SustainedUsed:      e.State.SustainedUsed,
		SustainedRemaining: sustainedRemaining,
		SustainedWindowSec: e.State.SustainedWindowSec,
		Penalties:          e.State.Penalties,

		TicketTTLSec:      int(e.State.TicketTTL() / time.Second),
		ExpiredTickets:    e.State.ExpiredTickets,
		AbandonedReports:  e.State.AbandonedReports,
		AbandonedRequests: e.State.AbandonedRequests,

		IntentVersion: 1,
		IntentMode:    intentMode(e.IntentMode),
	}
	if e.Nations != nil {
		resp.NationsTracked = e.Nations.Count()
		resp.LeasesActive = e.Nations.LeaseCount()
	}

	if e.State.LockdownActive {
		s := e.State.LockdownUntil.UTC().Format(time.RFC3339)
		resp.LockdownUntil = &s
	}
	if e.State.WindowActive {
		s := e.State.WindowEndTime.UTC().Format(time.RFC3339)
		resp.WindowEndTime = &s
	}
	if !e.State.SustainedWindowEnd.IsZero() {
		s := e.State.SustainedWindowEnd.UTC().Format(time.RFC3339)
		resp.SustainedWindowEnd = &s
	}

	for _, ticket := range e.State.ActiveTickets {
		resp.ActiveAppliances = append(resp.ActiveAppliances, ticket.ApplianceID)
	}

	ids := make([]string, 0, len(e.State.ApplianceDemand)+len(e.State.ApplianceGrants))
	seen := make(map[string]bool, len(ids))
	add := func(id string) {
		if id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	for id := range e.State.ApplianceDemand {
		add(id)
	}
	for id := range e.State.ApplianceGrants {
		add(id)
	}
	for id := range e.State.ApplianceLastDemand {
		add(id)
	}
	sort.Strings(ids)
	grantCap := e.State.ApplianceGrantCap()
	for _, id := range ids {
		resp.ApplianceUsage = append(resp.ApplianceUsage, applianceUsage{
			ApplianceID: id,
			Grants:      e.State.ApplianceGrants[id],
			Demand:      e.State.ApplianceDemand[id],
			Cap:         grantCap,
		})
	}

	writeJSON(w, http.StatusOK, resp)
}

// ---- Phase 3 nation read API ----

func (e *Engine) handleNationGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if e.Nations == nil {
		http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
		return
	}
	name := nation.Normalize(strings.TrimPrefix(r.URL.Path, "/v1/nations/"))
	if name == "" {
		http.Error(w, "nation required", http.StatusBadRequest)
		return
	}
	st, ok := e.Nations.Get(name)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (e *Engine) handleNationQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if e.Nations == nil {
		http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
		return
	}
	var req struct {
		Names []string `json:"names"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.Names) > 500 {
		http.Error(w, "too many names (max 500)", http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nations": e.Nations.Query(req.Names)})
}

// ---- GET /healthz ----

func (e *Engine) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ---- helpers ----

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("[http] json encode error: %v", err)
	}
}
