package handlers

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/rotenaple/ns-cas/internal/nation"
)

// leaseAcquireRequest is the body of POST /v1/leases.
type leaseAcquireRequest struct {
	ApplianceID string `json:"appliance_id"`
	InstanceID  string `json:"instance_id"`
	Nation      string `json:"nation"`
	Action      string `json:"action,omitempty"`
	TTLSeconds  int    `json:"ttl_seconds,omitempty"`
}

type leaseTokenRequest struct {
	ApplianceID string `json:"appliance_id"`
	InstanceID  string `json:"instance_id"`
	Token       string `json:"token"`
	TTLSeconds  int    `json:"ttl_seconds,omitempty"`
}

func (e *Engine) handleLeaseAcquire(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		if e.Nations == nil {
			http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"leases": e.Nations.Leases()})
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if e.Nations == nil {
		http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
		return
	}
	var req leaseAcquireRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	req.Nation = nation.Normalize(req.Nation)
	if req.ApplianceID == "" || req.InstanceID == "" || req.Nation == "" {
		http.Error(w, "bad request: appliance_id, instance_id, and nation required", http.StatusBadRequest)
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	res := e.Nations.AcquireLease(req.Nation, req.ApplianceID, req.InstanceID, req.Action, ttl)
	if res.Holder != nil {
		resp := map[string]any{"action": "BUSY", "reason": res.Reason, "holder": res.Holder}
		if res.RetryAt != nil {
			resp["retry_at"] = res.RetryAt.UTC().Format(time.RFC3339Nano)
		}
		writeJSON(w, http.StatusConflict, resp)
		return
	}
	if res.Lease == nil {
		http.Error(w, "bad request: "+res.Reason, http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, res.Lease)
}

func (e *Engine) handleLeaseRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if e.Nations == nil {
		http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
		return
	}
	var req leaseTokenRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Token == "" || req.ApplianceID == "" || req.InstanceID == "" {
		http.Error(w, "bad request: token, appliance_id, and instance_id required", http.StatusBadRequest)
		return
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	lease, err := e.Nations.RenewLease(req.Token, req.ApplianceID, req.InstanceID, ttl)
	switch {
	case errors.Is(err, nation.ErrLeaseNotFound):
		http.Error(w, "lease not found or expired", http.StatusNotFound)
	case errors.Is(err, nation.ErrLeaseHolder):
		http.Error(w, "lease held by another holder", http.StatusConflict)
	case err != nil:
		http.Error(w, "lease renew failed", http.StatusInternalServerError)
	default:
		writeJSON(w, http.StatusOK, lease)
	}
}

func (e *Engine) handleLeaseRelease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if e.Nations == nil {
		http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
		return
	}
	var req leaseTokenRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Token == "" || req.ApplianceID == "" || req.InstanceID == "" {
		http.Error(w, "bad request: token, appliance_id, and instance_id required", http.StatusBadRequest)
		return
	}
	_, err := e.Nations.ReleaseLease(req.Token, req.ApplianceID, req.InstanceID)
	switch {
	case errors.Is(err, nation.ErrLeaseHolder):
		http.Error(w, "lease held by another holder", http.StatusConflict)
	case err != nil:
		log.Printf("[lease] release failed: %v", err)
		http.Error(w, "lease release failed", http.StatusInternalServerError)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (e *Engine) handleLeaseGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if e.Nations == nil {
		http.Error(w, "nation ledger disabled", http.StatusServiceUnavailable)
		return
	}
	name := nation.Normalize(strings.TrimPrefix(r.URL.Path, "/v1/leases/"))
	if name == "" {
		http.Error(w, "nation required", http.StatusBadRequest)
		return
	}
	lease, ok := e.Nations.GetLease(name)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, lease)
}
