package nation

import (
	"errors"
	"testing"
	"time"
)

func TestLeaseLifecycle(t *testing.T) {
	s := NewMemory()
	first := s.AcquireLease("Nation X", "pinger", "inst-1", "issue", 30*time.Second)
	if first.Lease == nil || first.Holder != nil {
		t.Fatalf("first acquire = %+v", first)
	}
	if first.Lease.Nation != "nation_x" || first.Lease.Token == "" {
		t.Fatalf("lease = %+v", first.Lease)
	}

	same := s.AcquireLease("nation_x", "pinger", "inst-1", "issue", 60*time.Second)
	if same.Lease == nil || same.Lease.Token != first.Lease.Token {
		t.Fatalf("same holder acquire = %+v", same)
	}
	if !same.Lease.ExpiresAt.After(first.Lease.ExpiresAt) {
		t.Fatalf("same holder did not extend lease: %v -> %v", first.Lease.ExpiresAt, same.Lease.ExpiresAt)
	}

	other := s.AcquireLease("nation_x", "scrapper", "inst-2", "cards", time.Minute)
	if other.Holder == nil || other.Holder.Token != first.Lease.Token || other.Reason != "leased" {
		t.Fatalf("other holder acquire = %+v", other)
	}

	lease, ok := s.ValidateLease(first.Lease.Token, "nation_x", "pinger", "inst-1")
	if !ok || lease.Token != first.Lease.Token {
		t.Fatalf("validate = %+v ok=%v", lease, ok)
	}
	if _, ok := s.ValidateLease(first.Lease.Token, "nation_x", "pinger", "inst-2"); ok {
		t.Fatal("wrong instance validated")
	}

	if _, err := s.RenewLease(first.Lease.Token, "scrapper", "inst-2", time.Minute); !errors.Is(err, ErrLeaseHolder) {
		t.Fatalf("renew by other err = %v", err)
	}
	renewed, err := s.RenewLease(first.Lease.Token, "pinger", "inst-1", 2*time.Minute)
	if err != nil || !renewed.ExpiresAt.After(lease.ExpiresAt) {
		t.Fatalf("renewed = %+v err=%v", renewed, err)
	}

	if released, err := s.ReleaseLease(first.Lease.Token, "scrapper", "inst-2"); err == nil || released {
		t.Fatalf("release by other released=%v err=%v", released, err)
	}
	if released, err := s.ReleaseLease(first.Lease.Token, "pinger", "inst-1"); err != nil || !released {
		t.Fatalf("release released=%v err=%v", released, err)
	}
	if _, ok := s.GetLease("nation_x"); ok {
		t.Fatal("lease still present after release")
	}
	if released, err := s.ReleaseLease(first.Lease.Token, "pinger", "inst-1"); err != nil || released {
		t.Fatalf("idempotent release released=%v err=%v", released, err)
	}
}

func TestLeaseExpiryAllowsTakeover(t *testing.T) {
	s := NewMemory()
	first := s.AcquireLease("n", "pinger", "i1", "issue", time.Minute)
	if first.Lease == nil {
		t.Fatal("no lease")
	}
	s.mu.Lock()
	l := s.leases["n"]
	l.ExpiresAt = time.Now().UTC().Add(-time.Second)
	s.leases["n"] = l
	s.mu.Unlock()

	if _, ok := s.GetLease("n"); ok {
		t.Fatal("expired lease returned")
	}
	if _, ok := s.ValidateLease(first.Lease.Token, "n", "pinger", "i1"); ok {
		t.Fatal("expired lease validated")
	}
	second := s.AcquireLease("n", "scrapper", "i2", "cards", time.Minute)
	if second.Lease == nil || second.Holder != nil || second.Lease.Token == first.Lease.Token {
		t.Fatalf("takeover = %+v", second)
	}
	if removed := s.ReapLeases(time.Now().UTC().Add(2 * time.Minute)); removed != 1 {
		t.Fatalf("reaped = %d, want 1", removed)
	}
}

func TestLeasesListsActiveSorted(t *testing.T) {
	s := NewMemory()
	s.AcquireLease("z_nation", "scrapper", "run-1", "cards", time.Minute)
	s.AcquireLease("a_nation", "pinger", "run-1", "issue", time.Minute)
	leases := s.Leases()
	if len(leases) != 2 || leases[0].Nation != "a_nation" || leases[1].Nation != "z_nation" {
		t.Fatalf("leases = %+v", leases)
	}
}

func TestLeaseVisibleWithoutPriorState(t *testing.T) {
	s := NewMemory()
	lease := s.AcquireLease("nation_x", "scrapper", "run-1", "cards", time.Minute).Lease
	if lease == nil {
		t.Fatal("no lease")
	}
	st, ok := s.Get("nation_x")
	if !ok || st.Nation != "nation_x" || st.Lease == nil || st.Lease.Token != lease.Token {
		t.Fatalf("state = %+v ok=%v", st, ok)
	}
	q := s.Query([]string{"nation_x"})
	if q["nation_x"].Lease == nil || q["nation_x"].Lease.Token != lease.Token {
		t.Fatalf("query = %+v", q)
	}
}

func TestAdmissionLeaseRules(t *testing.T) {
	s := NewMemory()
	lease := s.AcquireLease("nation_x", "pinger", "i1", "issue", time.Minute).Lease
	if lease == nil {
		t.Fatal("no lease")
	}

	ok := s.Admit(&Intent{Nation: "nation_x", Action: "issue_read", LeaseToken: lease.Token},
		"pinger", "i1", "enforce")
	if ok.Busy || ok.Skip || ok.Lease == nil {
		t.Fatalf("holder admission = %+v", ok)
	}

	wrongInstance := s.Admit(&Intent{Nation: "nation_x", Action: "issue_read", LeaseToken: lease.Token},
		"pinger", "i2", "enforce")
	if !wrongInstance.Busy || wrongInstance.Reason != "lease_expired" {
		t.Fatalf("wrong instance admission = %+v", wrongInstance)
	}

	required := s.Admit(&Intent{Nation: "nation_x", Action: "ping",
		Admission: &Admission{RequireLease: true}}, "pinger", "i1", "enforce")
	if !required.Busy || required.Reason != "lease_required" {
		t.Fatalf("required admission = %+v", required)
	}

	skip := s.Admit(&Intent{Nation: "nation_x", Action: "ping",
		Admission: &Admission{SkipIfLeased: true}}, "scrapper", "i2", "enforce")
	if !skip.Skip || skip.Reason != "leased" || skip.RetryAt == nil {
		t.Fatalf("skip admission = %+v", skip)
	}

	same := s.Admit(&Intent{Nation: "nation_x", Action: "ping",
		Admission: &Admission{SkipIfLeased: true}}, "pinger", "i1", "enforce")
	if same.Skip || same.Busy {
		t.Fatalf("same holder admission = %+v", same)
	}
}

func TestAdmissionLeaseWithLoginPolicy(t *testing.T) {
	s := NewMemory()
	s.Record(Report{
		Token: "external", ApplianceID: "issuebot", InstanceID: "i9",
		Intent:  &Intent{Nation: "nation_x", Action: "issue_answer", CountsAsLogin: true},
		Success: true,
	})
	lease := s.AcquireLease("nation_x", "pinger", "i1", "issue", time.Minute).Lease
	after := time.Now().UTC().Add(-time.Hour)
	res := s.Admit(&Intent{
		Nation: "nation_x", Action: "issue_read", LeaseToken: lease.Token,
		Admission: &Admission{SkipIfExternalLoginAfter: &after},
	}, "pinger", "i1", "enforce")
	if !res.Skip || res.Reason != "external_login" {
		t.Fatalf("lease holder should still honor login admission: %+v", res)
	}
}
