package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rotenaple/ns-cas/internal/nation"
)

func postJSON(t *testing.T, srv *httptest.Server, path string, body any) *http.Response {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+path, "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestHTTPLeaseEndpoints(t *testing.T) {
	eng, _ := testEngine(t)
	eng.Nations = nation.NewMemory()
	mux := http.NewServeMux()
	RegisterRoutes(mux, eng)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := postJSON(t, srv, "/v1/leases", map[string]any{
		"appliance_id": "scrapper", "instance_id": "run-1",
		"nation": "nation_x", "action": "cards", "ttl_seconds": 30,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("acquire status %d", resp.StatusCode)
	}
	var lease nation.Lease
	if err := json.NewDecoder(resp.Body).Decode(&lease); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if lease.Token == "" || lease.Nation != "nation_x" || lease.InstanceID != "run-1" {
		t.Fatalf("lease = %+v", lease)
	}

	listResp, err := http.Get(srv.URL + "/v1/leases")
	if err != nil {
		t.Fatal(err)
	}
	var listed struct {
		Leases []nation.Lease `json:"leases"`
	}
	if err := json.NewDecoder(listResp.Body).Decode(&listed); err != nil {
		t.Fatal(err)
	}
	listResp.Body.Close()
	if len(listed.Leases) != 1 || listed.Leases[0].Token != lease.Token {
		t.Fatalf("listed leases = %+v", listed.Leases)
	}

	resp = postJSON(t, srv, "/v1/leases", map[string]any{
		"appliance_id": "pinger", "instance_id": "run-2",
		"nation": "nation_x", "action": "issue", "ttl_seconds": 30,
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("second acquire status %d", resp.StatusCode)
	}
	var busy map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&busy)
	resp.Body.Close()
	if busy["action"] != "BUSY" || busy["holder"] == nil {
		t.Fatalf("busy = %+v", busy)
	}

	resp = postJSON(t, srv, "/v1/leases/renew", map[string]any{
		"appliance_id": "scrapper", "instance_id": "run-1",
		"token": lease.Token, "ttl_seconds": 60,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("renew status %d", resp.StatusCode)
	}
	resp.Body.Close()

	getResp, err := http.Get(srv.URL + "/v1/leases/nation_x")
	if err != nil {
		t.Fatal(err)
	}
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("get status %d", getResp.StatusCode)
	}
	getResp.Body.Close()

	resp = postJSON(t, srv, "/v1/leases/release", map[string]any{
		"appliance_id": "scrapper", "instance_id": "run-1", "token": lease.Token,
	})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("release status %d", resp.StatusCode)
	}
	resp.Body.Close()
	if _, ok := eng.Nations.GetLease("nation_x"); ok {
		t.Fatal("lease survived release")
	}
}

func TestAcquireAutoLeaseAndReportRelease(t *testing.T) {
	eng, _ := testEngine(t)
	eng.Nations = nation.NewMemory()
	out := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "pinger", InstanceID: "run-1", PriorityClass: "P2_MEDIUM",
		Intent: &nation.Intent{Nation: "nation_x", Action: "ping", CountsAsLogin: true},
		Lease:  &nation.LeaseRequest{Nation: "nation_x", Action: "ping", TTLSeconds: 30},
	})
	if out.Token == "" || out.Lease == nil || out.AutoLease == false {
		t.Fatalf("outcome = %+v", out)
	}
	ticket := eng.State.ActiveTickets[clientKey("pinger", "run-1")]
	if ticket == nil || ticket.Intent == nil || ticket.Intent.LeaseToken != out.Lease.Token {
		t.Fatalf("ticket = %+v", ticket)
	}
	success := true
	eng.HandleReport(Report{
		Token: out.Token, ApplianceID: "pinger", InstanceID: "run-1",
		PriorityClass: "P2_MEDIUM", StatusCode: 200, NSRemaining: 49,
		NSReset: 30, NSRateLimit: 50, NSPolicy: "50;w=30",
		Success: &success, ReleaseLease: true,
	})
	if _, ok := eng.Nations.GetLease("nation_x"); ok {
		t.Fatal("auto lease survived report release")
	}
}

func TestAcquireAutoLeaseBusy(t *testing.T) {
	eng, _ := testEngine(t)
	eng.Nations = nation.NewMemory()
	held := eng.Nations.AcquireLease("nation_x", "scrapper", "run-1", "cards", time.Minute).Lease
	if held == nil {
		t.Fatal("no lease")
	}
	out := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "pinger", InstanceID: "run-2", PriorityClass: "P2_MEDIUM",
		Intent: &nation.Intent{Nation: "nation_x", Action: "ping", CountsAsLogin: true},
		Lease:  &nation.LeaseRequest{Nation: "nation_x", Action: "ping", TTLSeconds: 60},
	})
	if out.Code != 409 || out.Action != "BUSY" || out.LeaseHolder == nil {
		t.Fatalf("outcome = %+v", out)
	}
	if _, ok := eng.State.ActiveTickets[clientKey("pinger", "run-2")]; ok {
		t.Fatal("ticket granted while lease was busy")
	}
}

func TestAcquireIntentRequiresLiveLease(t *testing.T) {
	eng, _ := testEngine(t)
	eng.Nations = nation.NewMemory()
	out := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "pinger", InstanceID: "run-1", PriorityClass: "P2_MEDIUM",
		Intent: &nation.Intent{Nation: "nation_x", Action: "issue_read", LeaseToken: "missing"},
	})
	if out.Code != 409 || out.Action != "BUSY" || out.Reason != "lease_expired" {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestAcquireSkipIfLeased(t *testing.T) {
	eng, _ := testEngine(t)
	eng.Nations = nation.NewMemory()
	lease := eng.Nations.AcquireLease("nation_x", "scrapper", "run-1", "cards", time.Minute).Lease
	if lease == nil {
		t.Fatal("no lease")
	}
	out := eng.TryAcquireOutcome(AcquireRequest{
		ApplianceID: "pinger", InstanceID: "run-2", PriorityClass: "P2_MEDIUM",
		Intent: &nation.Intent{Nation: "nation_x", Action: "ping",
			Admission: &nation.Admission{SkipIfLeased: true}},
	})
	if out.Action != "SKIP" || out.Reason != "leased" || out.LeaseHolder == nil {
		t.Fatalf("outcome = %+v", out)
	}
}
