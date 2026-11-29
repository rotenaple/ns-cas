// Package nation stores the small, durable per-nation ledger used by CAS
// intent admission. It is intentionally separate from the disposable api_logs
// analytics database: state is worth backing up, logs are not.
package nation

import (
	"database/sql"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

const schema = `
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS nation_events (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id         TEXT NOT NULL UNIQUE,
    nation           TEXT NOT NULL,
    action           TEXT NOT NULL,
    actor_appliance  TEXT NOT NULL,
    actor_instance   TEXT NOT NULL,
    at               INTEGER NOT NULL,
    received_at      INTEGER NOT NULL,
    success          INTEGER NOT NULL,
    counts_as_login  INTEGER NOT NULL,
    source           TEXT NOT NULL,
    metadata         TEXT
);
CREATE INDEX IF NOT EXISTS idx_ne_nation_at ON nation_events(nation, at DESC);
CREATE INDEX IF NOT EXISTS idx_ne_received  ON nation_events(received_at);

CREATE TABLE IF NOT EXISTS nation_state (
    nation                TEXT PRIMARY KEY,
    last_action_at        INTEGER,
    last_action           TEXT,
    last_action_appliance TEXT,
    last_action_instance  TEXT,
    last_success_at       INTEGER,
    last_login_at         INTEGER,
    last_login_action     TEXT,
    last_login_appliance  TEXT,
    last_login_instance   TEXT,
    last_attempt_at       INTEGER,
    status                TEXT,
    status_at             INTEGER,
    updated_at            INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS nation_leases (
    nation       TEXT PRIMARY KEY,
    token        TEXT NOT NULL UNIQUE,
    appliance_id TEXT NOT NULL,
    instance_id  TEXT NOT NULL,
    action       TEXT,
    acquired_at  INTEGER NOT NULL,
    expires_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_nl_expires ON nation_leases(expires_at);
`

var (
	nameRE   = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)
	actionRE = regexp.MustCompile(`^[a-z0-9_.:-]{1,64}$`)
)

// Intent is the optional metadata attached to an acquire. A ticket binds it so
// a later report cannot rewrite the nation or action.
type Intent struct {
	ID            string     `json:"id,omitempty"`
	Nation        string     `json:"nation"`
	Action        string     `json:"action"`
	CountsAsLogin bool       `json:"counts_as_login,omitempty"`
	LeaseToken    string     `json:"lease_token,omitempty"`
	Admission     *Admission `json:"admission,omitempty"`
}

// Admission is client-supplied policy. CAS does not hardcode thresholds.
type Admission struct {
	// SkipIfExternalLoginAfter asks CAS to skip when a different appliance
	// logged in after this timestamp. Same-appliance logins are ignored so
	// overlapping pinger sessions do not suppress each other.
	SkipIfExternalLoginAfter *time.Time `json:"skip_if_external_login_after,omitempty"`
	// SkipIfLoginWithinSeconds is the convenience form for clients without a
	// local last-ping timestamp.
	SkipIfLoginWithinSeconds int `json:"skip_if_login_within_seconds,omitempty"`
	// SkipIfLeased asks CAS to skip when another consumer/instance holds the
	// nation lease. Same-holder requests proceed.
	SkipIfLeased bool `json:"skip_if_leased,omitempty"`
	// RequireLease makes a missing/expired lease a BUSY verdict instead of
	// proceeding unleased.
	RequireLease bool `json:"require_lease,omitempty"`
	// Shadow asks CAS to return PROCEED with would_skip even when enforcement
	// is on. This is how clients run admission in shadow mode.
	Shadow bool `json:"shadow,omitempty"`
}

// State is the public per-nation view.
type State struct {
	Nation              string     `json:"nation"`
	LastActionAt        *time.Time `json:"last_action_at,omitempty"`
	LastAction          string     `json:"last_action,omitempty"`
	LastActionAppliance string     `json:"last_action_appliance,omitempty"`
	LastActionInstance  string     `json:"last_action_instance,omitempty"`
	LastSuccessAt       *time.Time `json:"last_success_at,omitempty"`
	LastLoginAt         *time.Time `json:"last_login_at,omitempty"`
	LastLoginAction     string     `json:"last_login_action,omitempty"`
	LastLoginAppliance  string     `json:"last_login_appliance,omitempty"`
	LastLoginInstance   string     `json:"last_login_instance,omitempty"`
	LastAttemptAt       *time.Time `json:"last_attempt_at,omitempty"`
	Status              string     `json:"status,omitempty"`
	StatusAt            *time.Time `json:"status_at,omitempty"`
	UpdatedAt           *time.Time `json:"updated_at,omitempty"`
	// Lease is the current auth/work lease for the nation, when one exists.
	Lease *Lease `json:"lease,omitempty"`
}

// AdmissionResult is the verdict returned by Admit.
type AdmissionResult struct {
	Skip      bool
	Busy      bool
	WouldSkip bool
	Reason    string
	RetryAt   *time.Time
	State     State
	Lease     *Lease
	Invalid   string
}

// Report is the state update from a completed ticket.
type Report struct {
	Token       string
	ApplianceID string
	InstanceID  string
	Intent      *Intent
	Success     bool
	EventID     string
	Source      string
	Metadata    string
}

// Store is the in-memory projection plus its durable SQLite file.
type Store struct {
	db *sql.DB

	mu     sync.RWMutex
	states map[string]State
	leases map[string]Lease
}

// NewMemory returns an in-memory ledger. It is used by tests and by builds
// where the SQLite driver is unavailable; production should use Open.
func NewMemory() *Store {
	return &Store{states: map[string]State{}, leases: map[string]Lease{}}
}

// Open opens or creates the nation ledger.
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite3", fmt.Sprintf("file:%s?cache=shared&mode=rwc&_journal_mode=WAL", path))
	if err != nil {
		return nil, fmt.Errorf("nation sqlite open: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("nation schema: %w", err)
	}
	s := &Store{db: db, states: map[string]State{}, leases: map[string]Lease{}}
	if err := s.load(); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.loadLeases(); err != nil {
		db.Close()
		return nil, err
	}
	log.Printf("[nation] opened %s (%d nations)", path, len(s.states))
	return s, nil
}

// Close closes the ledger.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// Normalize returns the canonical nation key used by CAS and the pinger.
func Normalize(name string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(name)), " ", "_")
}

// ValidateIntent checks the client-supplied intent before it is bound.
func ValidateIntent(in *Intent) string {
	if in == nil {
		return ""
	}
	in.Nation = Normalize(in.Nation)
	in.Action = strings.ToLower(strings.TrimSpace(in.Action))
	if !nameRE.MatchString(in.Nation) {
		return "invalid intent.nation"
	}
	if !actionRE.MatchString(in.Action) {
		return "invalid intent.action"
	}
	if len(in.ID) > 200 {
		return "invalid intent.id"
	}
	if len(in.LeaseToken) > 128 {
		return "invalid intent.lease_token"
	}
	if in.Admission != nil && in.Admission.SkipIfLoginWithinSeconds < 0 {
		return "invalid admission.skip_if_login_within_seconds"
	}
	return ""
}

// Get returns one nation state.
func (s *Store) Get(name string) (State, bool) {
	name = Normalize(name)
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.states[name]
	lease, hasLease := s.activeLeaseLocked(name, time.Now().UTC())
	if !ok && !hasLease {
		return st, false
	}
	st.Nation = name
	if hasLease {
		st.Lease = &lease
	}
	return st, true
}

// Query returns the states for a set of names. Unknown nations are omitted.
func (s *Store) Query(names []string) map[string]State {
	out := make(map[string]State, len(names))
	now := time.Now().UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, raw := range names {
		name := Normalize(raw)
		st, ok := s.states[name]
		lease, hasLease := s.activeLeaseLocked(name, now)
		if !ok && !hasLease {
			continue
		}
		st.Nation = name
		if hasLease {
			st.Lease = &lease
		}
		out[name] = st
	}
	return out
}

// Count returns the number of nations with recorded state.
func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.states)
}

// Admit evaluates the optional admission rules. mode is off, shadow, or
// enforce. A nil intent always proceeds.
func (s *Store) Admit(in *Intent, applianceID, instanceID, mode string) AdmissionResult {
	if in == nil {
		return AdmissionResult{}
	}
	st, _ := s.Get(in.Nation)
	if lease, ok := s.GetLease(in.Nation); ok {
		st.Lease = &lease
	}
	res := AdmissionResult{State: st}

	// Leases are enforced whenever the client uses them, regardless of the
	// login-admission mode. A client that believes it holds a lease must not
	// continue unleased if that lease expired or was taken over.
	now := time.Now().UTC()
	if in.LeaseToken != "" {
		lease, ok := s.ValidateLease(in.LeaseToken, in.Nation, applianceID, instanceID)
		if !ok {
			res.Busy = true
			res.Reason = "lease_expired"
			if st.Lease != nil {
				res.Lease = st.Lease
				res.RetryAt = &st.Lease.ExpiresAt
			}
			return res
		}
		res.Lease = &lease
	} else if in.Admission != nil && in.Admission.RequireLease {
		res.Busy = true
		res.Reason = "lease_required"
		if st.Lease != nil {
			res.Lease = st.Lease
			res.RetryAt = &st.Lease.ExpiresAt
		}
		return res
	} else if in.Admission != nil && in.Admission.SkipIfLeased && st.Lease != nil &&
		(st.Lease.ApplianceID != applianceID || st.Lease.InstanceID != instanceID) {
		res.Skip = true
		res.Reason = "leased"
		res.Lease = st.Lease
		res.RetryAt = &st.Lease.ExpiresAt
		return res
	}

	if in.Admission == nil || mode == "off" {
		return res
	}
	reason := ""
	var retryAt *time.Time
	if in.Admission.SkipIfExternalLoginAfter != nil && st.LastLoginAt != nil {
		after := *in.Admission.SkipIfExternalLoginAfter
		if st.LastLoginAt.After(after) && st.LastLoginAppliance != applianceID {
			reason = "external_login"
			retryAt = st.LastLoginAt
		}
	}
	if reason == "" && in.Admission.SkipIfLoginWithinSeconds > 0 && st.LastLoginAt != nil {
		horizon := now.Add(-time.Duration(in.Admission.SkipIfLoginWithinSeconds) * time.Second)
		if st.LastLoginAt.After(horizon) && st.LastLoginAppliance != applianceID {
			reason = "external_login"
			retryAt = st.LastLoginAt
		}
	}
	if reason == "" {
		return res
	}
	res.Reason = reason
	res.RetryAt = retryAt
	if mode == "shadow" || in.Admission.Shadow {
		res.WouldSkip = true
		return res
	}
	res.Skip = true
	return res
}

// Record applies a completed report to memory immediately, then persists the
// event and state projection. Persistence is best-effort; memory is authoritative
// for admission until restart.
func (s *Store) Record(r Report) {
	if s == nil || r.Intent == nil {
		return
	}
	in := r.Intent
	name := Normalize(in.Nation)
	if !nameRE.MatchString(name) {
		return
	}
	s.mu.Lock()
	now := time.Now().UTC()
	eventID := strings.TrimSpace(r.EventID)
	if eventID == "" {
		eventID = strings.TrimSpace(r.Token)
	}
	if eventID == "" {
		eventID = fmt.Sprintf("%s-%d", name, now.UnixNano())
	}
	if len(eventID) > 200 {
		eventID = eventID[:200]
	}
	st := s.states[name]
	st.Nation = name
	st.LastAttemptAt = ptrTime(now)
	if r.Success {
		st.LastSuccessAt = ptrTime(now)
		st.LastActionAt = ptrTime(now)
		st.LastAction = in.Action
		st.LastActionAppliance = r.ApplianceID
		st.LastActionInstance = r.InstanceID
		if in.CountsAsLogin {
			st.LastLoginAt = ptrTime(now)
			st.LastLoginAction = in.Action
			st.LastLoginAppliance = r.ApplianceID
			st.LastLoginInstance = r.InstanceID
		}
	}
	st.UpdatedAt = ptrTime(now)
	s.states[name] = st
	s.mu.Unlock()

	source := r.Source
	if source == "" {
		source = "cas"
	}
	metadata := r.Metadata
	if len(metadata) > 4096 {
		metadata = metadata[:4096]
	}
	if err := s.persist(eventID, name, in.Action, r.ApplianceID, r.InstanceID, now,
		r.Success, in.CountsAsLogin, source, metadata, st); err != nil {
		log.Printf("[nation] persist %s: %v", name, err)
	}
}

func (s *Store) persist(eventID, name, action, applianceID, instanceID string,
	at time.Time, success, countsAsLogin bool, source, metadata string, st State) error {
	if s == nil || s.db == nil {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`
		INSERT OR IGNORE INTO nation_events
		(event_id, nation, action, actor_appliance, actor_instance, at, received_at,
		 success, counts_as_login, source, metadata)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		eventID, name, action, applianceID, instanceID,
		at.UnixMilli(), at.UnixMilli(), boolInt(success), boolInt(countsAsLogin),
		source, nullString(metadata)); err != nil {
		return err
	}
	if _, err := tx.Exec(`
		INSERT INTO nation_state
		(nation, last_action_at, last_action, last_action_appliance, last_action_instance,
		 last_success_at, last_login_at, last_login_action, last_login_appliance,
		 last_login_instance, last_attempt_at, status, status_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(nation) DO UPDATE SET
			last_action_at=excluded.last_action_at,
			last_action=excluded.last_action,
			last_action_appliance=excluded.last_action_appliance,
			last_action_instance=excluded.last_action_instance,
			last_success_at=excluded.last_success_at,
			last_login_at=excluded.last_login_at,
			last_login_action=excluded.last_login_action,
			last_login_appliance=excluded.last_login_appliance,
			last_login_instance=excluded.last_login_instance,
			last_attempt_at=excluded.last_attempt_at,
			status=excluded.status,
			status_at=excluded.status_at,
			updated_at=excluded.updated_at
		WHERE excluded.updated_at >= nation_state.updated_at`,
		name, timeInt(st.LastActionAt), nullString(st.LastAction),
		nullString(st.LastActionAppliance), nullString(st.LastActionInstance),
		timeInt(st.LastSuccessAt), timeInt(st.LastLoginAt),
		nullString(st.LastLoginAction), nullString(st.LastLoginAppliance),
		nullString(st.LastLoginInstance), timeInt(st.LastAttemptAt),
		nullString(st.Status), timeInt(st.StatusAt), timeInt(st.UpdatedAt)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) load() error {
	rows, err := s.db.Query(`
		SELECT nation, last_action_at, last_action, last_action_appliance,
		       last_action_instance, last_success_at, last_login_at, last_login_action,
		       last_login_appliance, last_login_instance, last_attempt_at,
		       status, status_at, updated_at
		FROM nation_state`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var st State
		var lastActionAt, lastSuccessAt, lastLoginAt, lastAttemptAt, statusAt, updatedAt sql.NullInt64
		var lastAction, lastActionAppliance, lastActionInstance sql.NullString
		var lastLoginAction, lastLoginAppliance, lastLoginInstance sql.NullString
		var status sql.NullString
		if err := rows.Scan(&st.Nation, &lastActionAt, &lastAction, &lastActionAppliance,
			&lastActionInstance, &lastSuccessAt, &lastLoginAt, &lastLoginAction,
			&lastLoginAppliance, &lastLoginInstance, &lastAttemptAt, &status,
			&statusAt, &updatedAt); err != nil {
			return err
		}
		st.LastActionAt = intTime(lastActionAt)
		st.LastAction = lastAction.String
		st.LastActionAppliance = lastActionAppliance.String
		st.LastActionInstance = lastActionInstance.String
		st.LastSuccessAt = intTime(lastSuccessAt)
		st.LastLoginAt = intTime(lastLoginAt)
		st.LastLoginAction = lastLoginAction.String
		st.LastLoginAppliance = lastLoginAppliance.String
		st.LastLoginInstance = lastLoginInstance.String
		st.LastAttemptAt = intTime(lastAttemptAt)
		st.Status = status.String
		st.StatusAt = intTime(statusAt)
		st.UpdatedAt = intTime(updatedAt)
		s.states[st.Nation] = st
	}
	return rows.Err()
}

func ptrTime(t time.Time) *time.Time { return &t }

func timeInt(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC().UnixMilli()
}

func intTime(v sql.NullInt64) *time.Time {
	if !v.Valid {
		return nil
	}
	t := time.UnixMilli(v.Int64).UTC()
	return &t
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}

// ErrNotFound is returned by callers that require an existing state.
var ErrNotFound = errors.New("nation state not found")
