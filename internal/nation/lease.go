package nation

import (
	"database/sql"
	"errors"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// DefaultLeaseTTL is the default lifetime of a per-nation lease.
	DefaultLeaseTTL = 120 * time.Second
	// MinLeaseTTL prevents a caller from creating a lease too short to cover
	// even a single ticket.
	MinLeaseTTL = 10 * time.Second
	// MaxLeaseTTL bounds how long a stale client can block other consumers.
	MaxLeaseTTL = 600 * time.Second
)

var (
	ErrLeaseNotFound = errors.New("lease not found")
	ErrLeaseHolder   = errors.New("lease held by another holder")
)

// Lease is one consumer/instance's claim on a nation's authenticated session.
// The nation is the primary key; action is descriptive metadata only.
type Lease struct {
	Nation      string    `json:"nation"`
	Token       string    `json:"token"`
	ApplianceID string    `json:"appliance_id"`
	InstanceID  string    `json:"instance_id"`
	Action      string    `json:"action,omitempty"`
	AcquiredAt  time.Time `json:"acquired_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}

// LeaseRequest is the client-supplied portion of a lease acquisition. The
// appliance and instance identity travel on the enclosing acquire request.
type LeaseRequest struct {
	Nation     string `json:"nation"`
	Action     string `json:"action,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

// LeaseAcquireResult is either a new/extended lease or the current holder when
// another consumer already owns the nation.
type LeaseAcquireResult struct {
	Lease   *Lease     `json:"lease,omitempty"`
	Holder  *Lease     `json:"holder,omitempty"`
	Reason  string     `json:"reason,omitempty"`
	RetryAt *time.Time `json:"retry_at,omitempty"`
}

// NormalizeLeaseTTL applies defaults and bounds to a requested lease TTL.
func NormalizeLeaseTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		ttl = DefaultLeaseTTL
	}
	if ttl < MinLeaseTTL {
		ttl = MinLeaseTTL
	}
	if ttl > MaxLeaseTTL {
		ttl = MaxLeaseTTL
	}
	return ttl
}

func leaseAction(action string) string {
	action = strings.ToLower(strings.TrimSpace(action))
	if action == "" {
		return "auth"
	}
	if !actionRE.MatchString(action) {
		return ""
	}
	return action
}

func sameLeaseHolder(l Lease, applianceID, instanceID string) bool {
	return l.ApplianceID == applianceID && l.InstanceID == instanceID
}

// activeLeaseLocked returns an unexpired lease. The caller must hold s.mu.
func (s *Store) activeLeaseLocked(name string, now time.Time) (Lease, bool) {
	lease, ok := s.leases[name]
	if !ok || !lease.ExpiresAt.After(now) {
		return Lease{}, false
	}
	return lease, true
}

// AcquireLease creates or extends a nation lease. A different consumer or
// instance receives the current holder instead.
func (s *Store) AcquireLease(name, applianceID, instanceID, action string, ttl time.Duration) LeaseAcquireResult {
	name = Normalize(name)
	action = leaseAction(action)
	if !nameRE.MatchString(name) || action == "" || applianceID == "" || instanceID == "" {
		return LeaseAcquireResult{Reason: "invalid_lease"}
	}
	ttl = NormalizeLeaseTTL(ttl)
	now := time.Now().UTC()
	expires := now.Add(ttl)

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.leases[name]; ok {
		if existing.ExpiresAt.After(now) {
			if !sameLeaseHolder(existing, applianceID, instanceID) {
				holder := existing
				retry := existing.ExpiresAt
				return LeaseAcquireResult{Holder: &holder, Reason: "leased", RetryAt: &retry}
			}
			if expires.After(existing.ExpiresAt) {
				existing.ExpiresAt = expires
			}
			if existing.Action == "" {
				existing.Action = action
			}
			s.leases[name] = existing
			s.persistLeaseLocked(existing)
			lease := existing
			return LeaseAcquireResult{Lease: &lease}
		}
	}

	lease := Lease{
		Nation:      name,
		Token:       uuid.NewString(),
		ApplianceID: applianceID,
		InstanceID:  instanceID,
		Action:      action,
		AcquiredAt:  now,
		ExpiresAt:   expires,
	}
	s.leases[name] = lease
	s.persistLeaseLocked(lease)
	out := lease
	return LeaseAcquireResult{Lease: &out}
}

// RenewLease extends a lease when the same holder presents its token.
func (s *Store) RenewLease(token, applianceID, instanceID string, ttl time.Duration) (Lease, error) {
	ttl = NormalizeLeaseTTL(ttl)
	now := time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	for name, lease := range s.leases {
		if lease.Token != token {
			continue
		}
		if !lease.ExpiresAt.After(now) {
			delete(s.leases, name)
			s.deleteLeaseLocked(name)
			return Lease{}, ErrLeaseNotFound
		}
		if !sameLeaseHolder(lease, applianceID, instanceID) {
			return Lease{}, ErrLeaseHolder
		}
		lease.ExpiresAt = now.Add(ttl)
		s.leases[name] = lease
		s.persistLeaseLocked(lease)
		return lease, nil
	}
	return Lease{}, ErrLeaseNotFound
}

// ReleaseLease removes a lease when the same holder presents its token. Missing
// or already-expired leases are an idempotent success.
func (s *Store) ReleaseLease(token, applianceID, instanceID string) (bool, error) {
	now := time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	for name, lease := range s.leases {
		if lease.Token != token {
			continue
		}
		if !lease.ExpiresAt.After(now) {
			delete(s.leases, name)
			s.deleteLeaseLocked(name)
			return false, nil
		}
		if !sameLeaseHolder(lease, applianceID, instanceID) {
			return false, ErrLeaseHolder
		}
		delete(s.leases, name)
		s.deleteLeaseLocked(name)
		return true, nil
	}
	return false, nil
}

// GetLease returns the active lease for a nation.
func (s *Store) GetLease(name string) (Lease, bool) {
	name = Normalize(name)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.activeLeaseLocked(name, time.Now().UTC())
}

// ValidateLease checks token, nation, holder, and expiry.
func (s *Store) ValidateLease(token, name, applianceID, instanceID string) (Lease, bool) {
	name = Normalize(name)
	s.mu.RLock()
	defer s.mu.RUnlock()
	lease, ok := s.activeLeaseLocked(name, time.Now().UTC())
	if !ok || lease.Token != token || !sameLeaseHolder(lease, applianceID, instanceID) {
		return Lease{}, false
	}
	return lease, true
}

// ReapLeases removes expired leases. It is safe to call from a background
// goroutine or lazily from acquire paths.
func (s *Store) ReapLeases(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for name, lease := range s.leases {
		if lease.ExpiresAt.After(now) {
			continue
		}
		delete(s.leases, name)
		s.deleteLeaseLocked(name)
		removed++
	}
	return removed
}

// LeaseCount returns the number of active leases.
func (s *Store) LeaseCount() int {
	now := time.Now().UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, lease := range s.leases {
		if lease.ExpiresAt.After(now) {
			n++
		}
	}
	return n
}

// Leases returns active leases sorted by nation name.
func (s *Store) Leases() []Lease {
	now := time.Now().UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Lease, 0, len(s.leases))
	for _, lease := range s.leases {
		if lease.ExpiresAt.After(now) {
			out = append(out, lease)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Nation < out[j].Nation })
	return out
}

func (s *Store) loadLeases() error {
	if s == nil || s.db == nil {
		return nil
	}
	rows, err := s.db.Query(`
		SELECT nation, token, appliance_id, instance_id, action, acquired_at, expires_at
		FROM nation_leases`)
	if err != nil {
		return err
	}
	defer rows.Close()
	now := time.Now().UTC()
	for rows.Next() {
		var l Lease
		var acquiredAt, expiresAt int64
		var action sql.NullString
		if err := rows.Scan(&l.Nation, &l.Token, &l.ApplianceID, &l.InstanceID,
			&action, &acquiredAt, &expiresAt); err != nil {
			return err
		}
		l.Action = action.String
		l.AcquiredAt = time.UnixMilli(acquiredAt).UTC()
		l.ExpiresAt = time.UnixMilli(expiresAt).UTC()
		if l.ExpiresAt.After(now) {
			s.leases[l.Nation] = l
		}
	}
	return rows.Err()
}

func (s *Store) persistLeaseLocked(l Lease) {
	if s == nil || s.db == nil {
		return
	}
	_, err := s.db.Exec(`
		INSERT INTO nation_leases
		(nation, token, appliance_id, instance_id, action, acquired_at, expires_at)
		VALUES (?,?,?,?,?,?,?)
		ON CONFLICT(nation) DO UPDATE SET
			token=excluded.token,
			appliance_id=excluded.appliance_id,
			instance_id=excluded.instance_id,
			action=excluded.action,
			acquired_at=excluded.acquired_at,
			expires_at=excluded.expires_at`,
		l.Nation, l.Token, l.ApplianceID, l.InstanceID, nullString(l.Action),
		l.AcquiredAt.UnixMilli(), l.ExpiresAt.UnixMilli())
	if err != nil {
		log.Printf("[lease] persist %s: %v", l.Nation, err)
	}
}

func (s *Store) deleteLeaseLocked(name string) {
	if s == nil || s.db == nil {
		return
	}
	if _, err := s.db.Exec(`DELETE FROM nation_leases WHERE nation=?`, name); err != nil {
		log.Printf("[lease] delete %s: %v", name, err)
	}
}
