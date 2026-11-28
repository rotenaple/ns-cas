package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rotenaple/ns-cas/internal/nation"
	"github.com/rotenaple/ns-cas/internal/state"
)

func TestHTTPAcquireIntentSkipAndReport(t *testing.T) {
	eng, _ := testEngine(t)
	ns := testNationStore(t)
	eng.Nations = ns
	eng.IntentMode = "enforce"
	mux := http.NewServeMux()
	RegisterRoutes(mux, eng)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	after := time.Now().UTC().Add(-time.Hour)
	ns.Record(nation.Report{
		Token: "external", ApplianceID: "issuebot-01", InstanceID: "i1",
		Intent:  &nation.Intent{Nation: "nation_x", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})

	post := func(path string, body any) (*http.Response, map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(body)
		resp, err := http.Post(srv.URL+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp, out
	}

	resp, out := post("/acquire", map[string]any{
		"appliance_id": "obf-pinger", "instance_id": "i2", "priority_class": state.PriorityMedium,
		"intent": map[string]any{
			"nation": "nation_x", "action": "ping",
			"admission": map[string]any{
				"skip_if_external_login_after": after.Format(time.RFC3339),
			},
		},
	})
	if resp.StatusCode != http.StatusOK || out["action"] != "SKIP" || out["reason"] != "external_login" {
		t.Fatalf("skip response %d %#v", resp.StatusCode, out)
	}
	if out["token"] != nil {
		t.Fatalf("SKIP issued token: %#v", out)
	}

	resp, out = post("/acquire", map[string]any{
		"appliance_id": "issuebot-01", "instance_id": "i3", "priority_class": state.PriorityMedium,
		"intent": map[string]any{
			"nation": "nation_x", "action": "issue_answer", "counts_as_login": true,
			"admission": map[string]any{
				"skip_if_external_login_after": after.Format(time.RFC3339),
			},
		},
	})
	if resp.StatusCode != http.StatusOK || out["action"] != "PROCEED" || out["token"] == nil {
		t.Fatalf("same-appliance response %d %#v", resp.StatusCode, out)
	}

	token, _ := out["token"].(string)
	resp, _ = post("/report", map[string]any{
		"token": token, "appliance_id": "issuebot-01", "instance_id": "i3",
		"status_code": 200, "success": true,
	})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("report status = %d", resp.StatusCode)
	}
	st, ok := ns.Get("nation_x")
	if !ok || st.LastLoginAt == nil || st.LastLoginAppliance != "issuebot-01" {
		t.Fatalf("state = %+v ok=%v", st, ok)
	}
}
