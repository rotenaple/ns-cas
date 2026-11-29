package nation

import (
	"path/filepath"
	"testing"
	"time"
)

func TestLeasePersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nation.db")
	s, err := Open(path)
	if err != nil {
		t.Skipf("sqlite unavailable: %v", err)
	}
	lease := s.AcquireLease("nation_x", "scrapper", "run-1", "cards", time.Minute).Lease
	if lease == nil {
		t.Fatal("no lease")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	loaded, ok := s2.GetLease("nation_x")
	if !ok || loaded.Token != lease.Token || loaded.InstanceID != "run-1" {
		t.Fatalf("loaded lease = %+v ok=%v", loaded, ok)
	}
	if _, err := s2.ReleaseLease(lease.Token, "scrapper", "run-1"); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}

	s3, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if _, ok := s3.GetLease("nation_x"); ok {
		t.Fatal("released lease was reloaded")
	}
}
