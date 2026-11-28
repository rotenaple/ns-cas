package nation

import (
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	s := NewMemory()
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestAdmitExternalLoginButNotSameAppliance(t *testing.T) {
	s := openTestStore(t)
	after := time.Now().UTC().Add(-time.Hour)
	s.Record(Report{
		Token: "tok", ApplianceID: "issuebot-01", InstanceID: "i1",
		Intent:  &Intent{Nation: "aber_uniaion", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})

	in := &Intent{
		Nation: "aber_uniaion", Action: "ping",
		Admission: &Admission{SkipIfExternalLoginAfter: &after},
	}
	if got := s.Admit(in, "obf-pinger-5001", "i2", "enforce"); !got.Skip || got.Reason != "external_login" {
		t.Fatalf("external admission = %+v, want skip", got)
	}
	if got := s.Admit(in, "issuebot-01", "i3", "enforce"); got.Skip || got.WouldSkip {
		t.Fatalf("same-appliance admission = %+v, want proceed", got)
	}
}

func TestAdmitShadowAndOff(t *testing.T) {
	s := openTestStore(t)
	after := time.Now().UTC().Add(-time.Hour)
	s.Record(Report{
		Token: "tok", ApplianceID: "issuebot-01", InstanceID: "i1",
		Intent:  &Intent{Nation: "n", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})
	in := &Intent{
		Nation: "n", Action: "ping",
		Admission: &Admission{SkipIfExternalLoginAfter: &after},
	}
	if got := s.Admit(in, "obf-pinger", "i2", "shadow"); got.Skip || !got.WouldSkip {
		t.Fatalf("shadow admission = %+v, want would-skip only", got)
	}
	if got := s.Admit(in, "obf-pinger", "i2", "off"); got.Skip || got.WouldSkip {
		t.Fatalf("off admission = %+v, want proceed", got)
	}
	in.Admission.Shadow = true
	if got := s.Admit(in, "obf-pinger", "i2", "enforce"); got.Skip || !got.WouldSkip {
		t.Fatalf("client-shadow admission = %+v, want would-skip only", got)
	}
}

func TestFailureDoesNotAdvanceLogin(t *testing.T) {
	s := openTestStore(t)
	in := &Intent{Nation: "n", Action: "ping", CountsAsLogin: true}
	s.Record(Report{Token: "ok", ApplianceID: "a", InstanceID: "i", Intent: in, Success: true})
	state, _ := s.Get("n")
	first := state.LastLoginAt

	s.Record(Report{Token: "fail", ApplianceID: "a", InstanceID: "i", Intent: in, Success: false})
	state, _ = s.Get("n")
	if state.LastLoginAt == nil || !state.LastLoginAt.Equal(*first) {
		t.Fatalf("failed report advanced login: %+v -> %+v", first, state.LastLoginAt)
	}
	if state.LastAttemptAt == nil {
		t.Fatal("failed report did not record attempt")
	}
}

func TestStatePersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nation.db")
	s, err := Open(path)
	if err != nil {
		t.Skipf("SQLite unavailable: %v", err)
	}
	s.Record(Report{
		Token: "tok", ApplianceID: "issuebot-01", InstanceID: "i1",
		Intent:  &Intent{Nation: "n", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	st, ok := s2.Get("n")
	if !ok || st.LastLoginAt == nil || st.LastLoginAppliance != "issuebot-01" {
		t.Fatalf("state not persisted: %+v ok=%v", st, ok)
	}
}

func TestValidateIntentNormalizes(t *testing.T) {
	in := &Intent{Nation: "  Test Nation ", Action: " Ping "}
	if msg := ValidateIntent(in); msg != "" {
		t.Fatal(msg)
	}
	if in.Nation != "test_nation" || in.Action != "ping" {
		t.Fatalf("normalized = %+v", in)
	}
	if msg := ValidateIntent(&Intent{Nation: "../bad", Action: "ping"}); msg == "" {
		t.Fatal("invalid nation accepted")
	}
}
