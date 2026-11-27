package handlers

import (
	"encoding/json"
	"log"
	"net/http"
	"sort"
	"time"
)

// RegisterRoutes wires all HTTP routes on the given mux.
func RegisterRoutes(mux *http.ServeMux, eng *Engine) {
	mux.HandleFunc("/acquire", eng.handleAcquire)
	mux.HandleFunc("/report", eng.handleReport)
	mux.HandleFunc("/report-and-acquire", eng.handleReportAndAcquire)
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

	token, ch, code := e.TryAcquire(req)

	switch code {
	case 409:
		http.Error(w, `{"error":"appliance already holds an active ticket"}`, http.StatusConflict)
		return
	case 503:
		http.Error(w, `{"error":"queue full"}`, http.StatusServiceUnavailable)
		return
	}

	if token != "" {
		// Immediate grant.
		writeJSON(w, http.StatusOK, map[string]string{"action": "PROCEED", "token": token})
		return
	}

	key := clientKey(req.ApplianceID, req.InstanceID)

	// Long-poll: wait up to 30 s for a slot.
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
		// Retrieve token stored by dispatch loop.
		tok, found := e.ConsumeQueueToken(key)
		if !found {
			// Race: dispatch loop stored nothing (should not happen).
			log.Printf("[acquire] token missing after grant appliance=%s", req.ApplianceID)
			http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"action": "PROCEED", "token": tok})

	case <-timer.C:
		e.RemoveFromQueue(key)
		http.Error(w, `{"error":"timeout waiting for slot"}`, http.StatusServiceUnavailable)

	case <-r.Context().Done():
		e.RemoveFromQueue(key)
		// Client disconnected; nothing to send.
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

	// Fire-and-forget: respond immediately, process asynchronously.
	w.WriteHeader(http.StatusNoContent)
	go e.HandleReport(rep)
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
