# NS Coordinated Allocation Server

A lightweight Go service that coordinates NationStates API quota across multiple appliances on your LAN. Clients acquire a ticket from CAS before calling NS, then report back the response headers, eliminating 429s.

---

## Quick Start

```bash
git clone https://github.com/rotenaple/ns-cas && cd ns-cas
docker compose build
docker compose up -d
curl http://192.168.1.50:8080/healthz
```

Open `http://192.168.1.50:8080/dashboard` for the live analytics dashboard.

---

## API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/acquire` | POST | Long-poll for a dispatch ticket (blocks up to 30 s) |
| `/report` | POST | Fire-and-forget telemetry after NS responds |
| `/report-and-acquire` | POST | Report the prior ticket and acquire a new one atomically |
| `/status` | GET | Live quota state, including intent mode/ledger count |
| `/v1/nations/{nation}` | GET | Per-nation intent state |
| `/v1/nations/query` | POST | Batch state query (`{"names":[...]}`, max 500) |
| `/healthz` | GET | Liveness probe |
| `/api/logs` | GET | Recent request log (JSON, `?n=100`) |
| `/api/windows` | GET | Recent window detections (JSON) |
| `/api/anomalies` | GET | Recent anomalies (JSON) |
| `/api/stats` | GET | Aggregate statistics (JSON) |

### Acquire a ticket

```json
// POST /acquire {"appliance_id": "node-04", "priority_class": "P1_HIGH", "backlog": 3}
// → 200 {"action": "PROCEED", "token": "550e8400-..."}
// → 409 (ticket already active for this appliance)
// → 503 (queue full or timeout)
```

Save the `token` — you need it for `/report`.

`backlog` *(optional, default 0)* — the number of additional requests this appliance has waiting
behind the current one. CAS uses `1 + backlog` to weight demand for [class quota allocation](#class-based-quota-allocation), giving high-throughput appliances a proportionally larger slice of the next window.

### Report telemetry

```json
// POST /report → 204
{
  "token": "550e8400-...",
  "appliance_id": "node-04",
  "priority_class": "P1_HIGH",
  "backlog": 0,
  "queued_at": "2026-05-23T14:32:00.010Z",
  "acquired_at": "2026-05-23T14:32:00.012Z",
  "api_sent_at": "2026-05-23T14:32:00.015Z",
  "api_recv_at": "2026-05-23T14:32:00.615Z",
  "ns_remaining": 47,
  "ns_reset": 27,
  "ns_rate_limit": 50,
  "ns_policy": "50;w=30",
  "status_code": 200,
  "retry_after": 0
}
```

All timestamps are RFC 3339. `retry_after` is only non-zero when `status_code = 429`.
`ns_policy` is the `ratelimit-policy` header verbatim; send it, because it is the only
header that says how long an allocation lasts.

### Optional intent (phase 3)

`/acquire` accepts an optional `intent` object:

```json
{
  "appliance_id": "obf-pinger-5001",
  "instance_id": "obf-pinger-5001-<uuid>",
  "priority_class": "P2_MEDIUM",
  "backlog": 3,
  "intent": {
    "id": "session-1-ping-nation_x",
    "nation": "nation_x",
    "action": "ping",
    "counts_as_login": true,
    "admission": {
      "skip_if_external_login_after": "2026-11-20T00:00:00Z",
      "shadow": false
    }
  }
}
```

CAS binds the intent to the issued ticket. A report for that ticket may omit
`nation`/`action`; they cannot be rewritten. `counts_as_login` only matters when
`success` is true. `/report` accepts additive `success`, `event_id`, and
`metadata` fields:

```json
{"token":"...","appliance_id":"...","status_code":200,
 "success":true,"event_id":"session-1-ping-nation_x"}
```

Admission:

* `skip_if_external_login_after`: return `SKIP` when a **different appliance**
  logged in after the timestamp. Same-appliance logins are ignored so
  overlapping pinger sessions do not suppress each other.
* `skip_if_login_within_seconds`: convenience form with the same external rule.
* `shadow`: return `PROCEED` with `would_skip` instead of `SKIP`.
* `CAS_INTENT_MODE=off|shadow|enforce` controls server behavior. `off` ignores
  admission, `shadow` computes `would_skip` without skipping, and `enforce`
  honors it. Intent is opt-in, so old clients are unaffected.
* `SKIP` and `BUSY` do not consume quota or issue a token.

The ledger is stored in `CAS_NATION_DB_PATH` (default `/data/nation.db`),
separate from `cas.db`. `CAS_INTENT_MODE` defaults to `enforce`; clients that do
not send intents see exactly the old behavior.

### Nation leases

Tickets coordinate quota per request. Leases coordinate a nation's **login
session** across a multi-call block (issue solving, card junk/gift batches).
Leases are per nation; the holder is `appliance_id` + `instance_id`. They are
independent of the 10 s ticket lifetime.

```json
// POST /v1/leases
{"appliance_id":"ns-scrapper","instance_id":"run-uuid","nation":"nation_x","action":"cards","ttl_seconds":300}
// -> 200 {"nation":"nation_x","token":"...","appliance_id":"...","instance_id":"...","action":"cards","acquired_at":"...","expires_at":"..."}
// -> 409 {"action":"BUSY","reason":"leased","holder":{...},"retry_at":"..."}

// POST /v1/leases/renew
{"appliance_id":"ns-scrapper","instance_id":"run-uuid","token":"...","ttl_seconds":300}

// POST /v1/leases/release
{"appliance_id":"ns-scrapper","instance_id":"run-uuid","token":"..."}
// -> 204 (idempotent)

// GET /v1/leases
// -> 200 {"leases":[...]} (active leases, sorted by nation)

// GET /v1/leases/{nation}
// -> 200 lease or 404
```

The dashboard shows active leases with consumer, instance, action, acquire and
expiry times in the **Active nation leases** panel.

Use the lease token on every acquire in the block:

```json
{"appliance_id":"ns-scrapper","instance_id":"run-uuid","priority_class":"P2_MEDIUM",
 "intent":{"nation":"nation_x","action":"junk_card_prepare","counts_as_login":true,"lease_token":"..."}}
```

Admission:

* `lease_token`: a supplied token must match the live lease for the same
  appliance/instance. Missing/expired tokens return `409 BUSY` with reason
  `lease_expired`, so a client never silently continues unleased.
* `admission.require_lease`: no token means `409 BUSY` reason `lease_required`.
* `admission.skip_if_leased`: another holder means `200 SKIP` reason `leased`;
  the same holder proceeds.

Single actions can use an auto-lease on `/acquire` and release it with the
report, with no extra round trip:

```json
{"appliance_id":"obf-pinger","instance_id":"session-uuid","priority_class":"P2_MEDIUM",
 "intent":{"nation":"nation_x","action":"ping","counts_as_login":true},
 "lease":{"nation":"nation_x","action":"ping","ttl_seconds":60}}
// 200 response includes "lease": {...}

// POST /report
{"token":"...","appliance_id":"obf-pinger","instance_id":"session-uuid",
 "status_code":200,"success":true,"release_lease":true}
```

TTL defaults to 120 s, minimum 10 s, maximum 600 s. Auto-leases are clamped to
at least 60 s so they survive the long-poll. Same-holder re-acquire extends the
lease. Expired leases are reclaimable; a holder crash does not block the nation
beyond the TTL.

For `/report-and-acquire`, include `next_priority_class` (the class of the next request) and
optionally `backlog` (same semantics as `/acquire`).

```json
// POST /report-and-acquire → 200
{
  "token": "550e8400-...",
  "appliance_id": "node-04",
  "priority_class": "P1_HIGH",
  "next_priority_class": "P1_HIGH",
  "backlog": 0,
  "queued_at": "2026-05-23T14:32:00.010Z",
  "acquired_at": "2026-05-23T14:32:00.012Z",
  "api_sent_at": "2026-05-23T14:32:00.015Z",
  "api_recv_at": "2026-05-23T14:32:00.615Z",
  "ns_remaining": 47,
  "ns_reset": 27,
  "ns_rate_limit": 50,
  "status_code": 200,
  "retry_after": 0
}
```

---

## Priority Classes

The server expects each application to use **one** priority class based on the type of work:

| Class | Recommended use |
|-------|----------------|
| `P1_HIGH` | Latency-sensitive requests |
| `P2_MEDIUM` | Bulk requests |
| `P3_LOW` | Automated processes |

---

## Class-Based Quota Allocation

At each window boundary CAS allocates the full `BucketLimit` (e.g. 50) across the three
priority classes in proportion to demand observed in the prior window, subject to a hard
per-class ceiling:

| Class | Weight | Max fraction |
|-------|--------|-------------|
| `P1_HIGH` | 4 | 50 % |
| `P2_MEDIUM` | 2 | 70 % |
| `P3_LOW` | 1 | 100 % |

**Example** — only P1 and P2 have demand (total weight = 6):

- P1 raw = round(50 × 4/6) = 33 → capped at floor(50 × 0.5) = 25 → **25 slots**
- P2 raw = round(50 × 2/6) = 17 → within 70 % cap → **17 slots**
- Shared spill pool: 50 − 25 − 17 = **8 slots** (any class may use these)

Classes with no demand are excluded from the proportional split so their weight doesn't
dilute active classes. Unused class quota from one class does not carry over; unused shared
quota is discarded at the next reset.

The `backlog` field shapes this allocation: CAS counts `1 + backlog` units of demand per
acquire call, so an appliance with 9 requests waiting signals 10 units, not 1.

---

## Per-Appliance Fairness

Class quotas divide the bucket by work type, but they do not stop a single appliance
in one class from consuming the whole burst. CAS therefore also tracks **grants per
appliance per NationStates window**:

- Every acquire attempt registers that appliance as having demand. Active demand is
  remembered for `CAS_APPLIANCE_ACTIVE_WINDOW_MULT` policy windows (default `2`, i.e.
  about 60 s at a 30 s NS window), so a bursty peer cannot drain a fresh bucket during a
  quiet gap between an intermittent appliance's requests.
- When **two or more appliances** have shown demand within that horizon, each appliance
  may receive at most `floor(BucketLimit × CAS_APPLIANCE_MAX_FRACTION)` tickets in the
  current window. The default fraction is `0.7`, so a 50-request bucket gives each active
  appliance 35 slots.
- When **only one appliance** has shown demand within that horizon, no proportional cap
  applies and that appliance can use the full bucket. A single-appliance deployment is
  therefore unaffected.
- `CAS_APPLIANCE_MAX_PER_WINDOW` adds an optional absolute ceiling per appliance
  (`0` disables it). It applies even when only one appliance has demand.
- Grant counters reset whenever a new NS quota window opens, so a bursty appliance gets
  a fresh share afterwards. Demand timestamps are retained for the active-demand horizon
  so fairness survives window boundaries and short inter-request gaps.

The cap is applied both to immediate grants and to long-polled queue grants. A capped
request stays queued rather than failing, and the dispatcher skips over capped
appliances to serve other waiting appliances, so a bursty client cannot sit on top of
the queue. Priority classes, aging and the shared spill pool still decide *order* and
*which quota bucket* a request uses; fairness only adds a per-appliance ceiling.

Because the cap reserves headroom for other appliances, the bucket can be left partly
unused if the other appliance does not consume its share. In particular, a peer that has
gone quiet remains counted for up to `CAS_APPLIANCE_ACTIVE_WINDOW_MULT × policy window`
seconds (60 s by default), so expect up to a minute of reserved headroom after its last
request before a solo appliance regains the full bucket. That is intentional: the goal
is to prevent one appliance from monopolizing bursts across realistic 15–60 s polling
gaps, not to guarantee maximum utilization in every window.

---

## Ticket Lifetime and Abandoned Requests

Tickets expire after `CAS_TICKET_TTL_SEC` (default **10 s**). The short TTL is
deliberate. NationStates sometimes hangs a request; the client is expected to abandon
that request, treat the consumed quota as lost, and move on. The reaper then releases
the in-flight ticket within about a second of the TTL, so one hung request does not
hold up the rest of the system.

Both abandon paths — a live `status_code=0` report and a ticket reclaimed by the
reaper — consume one slot from the local budget rather than returning it. The request
may already have spent quota at NationStates even though no headers arrived, so
`LostQuotaSlots` is subtracted from availability until fresh headers re-anchor the
view or a new NS window starts. `/status` exposes `lost_quota_slots`; a later normal
report replaces the provisional loss with NS's authoritative `ratelimit-remaining`
instead of compounding it.

A late `/report` for a token the reaper already reclaimed is an **expected abandon**,
not an anomaly: CAS remembers recently reaped tokens, counts the report in
`abandoned_reports`, and does not write an `unmatched_token` anomaly. The `/status`
endpoint exposes lifetime `expired_tickets`, `abandoned_reports`, and
`abandoned_requests` counters, plus the live per-appliance window usage and cap.

A client that gives up on a hung request while its ticket is still live can report
`status_code=0` with sentinel negative quota fields (`ns_remaining`, `ns_reset`,
`ns_rate_limit` may all be `-1`). CAS releases the ticket, increments
`abandoned_requests`, and charges the slot as lost (`lost_quota_slots`), but
deliberately skips `NoteHeaders`, `NoteLegacyUsage`, and external-usage accounting
because there are no real NS headers. The request is not written to `api_logs`, since
the sentinel values would distort the dashboard's external-usage and latency series.
This is the normal abandon path, not an anomaly.

The 30 s long-poll timeout is independent of the ticket TTL: a client waiting in the
queue is not holding a ticket yet, and the queue/HTTP behavior is unchanged.

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `CAS_PORT` | `8080` | HTTP listen port |
| `CAS_TLS_PORT` | unset | Optional **additional** HTTPS listen port; the HTTP port keeps serving existing clients |
| `CAS_CERT_FILE` | unset | TLS certificate path; with `CAS_KEY_FILE` enables HTTPS |
| `CAS_KEY_FILE` | unset | TLS private key path; with `CAS_CERT_FILE` enables HTTPS |
| `CAS_DB_PATH` | `/data/cas.db` | SQLite analytics database path |
| `CAS_NATION_DB_PATH` | `/data/nation.db` | Separate intent/nation-state ledger |
| `CAS_INTENT_MODE` | `enforce` | `off`, `shadow` (compute `would_skip` but proceed), or `enforce` |
| `CAS_AGING_WEIGHT` | `1.0` | Starvation prevention: rate at which low-priority tickets age into higher priority |
| `CAS_MAX_QUEUE` | `100` | Max long-poll connections before returning 503 |
| `CAS_TICKET_TTL_SEC` | `10` | Ticket lifetime before the reaper reclaims the slot. Keep it short: abandoned/hung NS calls should not hold capacity |
| `CAS_APPLIANCE_MAX_FRACTION` | `0.7` | Per-appliance share of `BucketLimit` while multiple appliances have demand; `>=1` disables the proportional cap |
| `CAS_APPLIANCE_MAX_PER_WINDOW` | `0` | Absolute per-appliance ticket cap per window; `0` disables it |
| `CAS_APPLIANCE_ACTIVE_WINDOW_MULT` | `2` | Number of policy windows an appliance's recent demand keeps it counted as active for fairness (minimum effective 1) |
| `CAS_BUCKET_LIMIT` | `50` | Fallback burst allowance, used until `ratelimit-limit` arrives |
| `CAS_POLICY_WINDOW_SEC` | `30` | Fallback for the `w=` component of `ratelimit-policy` |
| `CAS_SUSTAINED_LIMIT` | `300` | Initial dispatches allowed per sustained window |
| `CAS_SUSTAINED_WINDOW_SEC` | `900` | Initial sustained window length; superseded by the `Retry-After` NS reports |
| `CAS_SUSTAINED_MIN_LIMIT` | `25` | Floor the sustained allowance is cut down to by penalties |
| `CAS_SUSTAINED_MAX_LIMIT` | `1200` | Ceiling the sustained allowance climbs back to |

Setting `CAS_TLS_PORT` together with `CAS_CERT_FILE` / `CAS_KEY_FILE` starts an
**additional** HTTPS-only listener on that port while `CAS_PORT` keeps serving
plain HTTP. That lets an HTTPS-served client (e.g. Hare behind Tailscale Serve)
reach CAS without changing anything for existing HTTP consumers. Without
`CAS_TLS_PORT`, the legacy behavior is unchanged: a cert/key pair makes
`CAS_PORT` itself serve HTTPS instead of HTTP.

For a Tailnet-only certificate, run `tailscale cert <host>.<tailnet>.ts.net` on
the host, mount the resulting `.crt` and `.key` into the container, and use
`https://<host>.<tailnet>.ts.net:<CAS_TLS_PORT>` as the CAS URL. The certificate
is valid for that hostname, not for the bare Tailscale IP address.

---

## Rate limiting: what CAS runs on

CAS does not model NationStates' quota. It runs on the headers NS returns, in
both normal operation and penalty:

| Header | Use |
|--------|-----|
| `ratelimit-limit` | The allowance (`BucketLimit`) |
| `ratelimit-policy` | `50;w=30` — the only header that states how long an allocation lasts. Its `w=` is how long a reported remaining stays trustworthy |
| `ratelimit-remaining` | The budget actually left, which is what gates dispatch |
| `ratelimit-reset` | Countdown to the next refill. **Not** a window length |
| `Retry-After` (on 429) | Penalty duration, which becomes the sustained window |

The env vars above are cold-start and fallback only. `ratelimit-reset` is
deliberately not used as a window length: doing so grants a fresh allowance
several times faster than NS resets its own, which is what produced the
sustained 429s CAS is meant to prevent.

### Two budgets

**Burst** — `ratelimit-remaining` is authoritative. CAS dispatches only while
`remaining − in_flight > 0`. Once a reported figure is older than the policy
window it is discarded and the bucket is assumed refilled, because a stale `0`
would otherwise wedge CAS: the value only clears when a report arrives, and if
the budget is what stopped dispatch then no report is coming.

**Sustained** — NationStates also enforces a longer-run limit whose penalty
duration it reports per occurrence. CAS caps dispatches across that window, and
the window length is learned from `Retry-After` rather than assumed, since the
duration varies.

The sustained allowance adapts, because the limit NS enforces is not published:

- a 429 **halves** it — direct evidence the rate was too high — clamped to `CAS_SUSTAINED_MIN_LIMIT`
- a sustained window that completes without a 429 **adds one** back, up to `CAS_SUSTAINED_MAX_LIMIT`
- a window containing a penalty earns nothing back

Every change is logged with the old and new values, and `/status` reports the
live allowance against the configured baseline.

A 429 with no `Retry-After` keeps the window already learned rather than
collapsing the penalty to zero. Collapsing it released dispatch immediately and
walked straight back into another 429.

---

## Features

- **Zero-429 enforcement** — never dispatches when `ratelimit-remaining − in_flight ≤ 0`
- **Header-driven quota** — allowance, window length and budget all come from `ratelimit-limit` / `ratelimit-policy` / `ratelimit-remaining`, never from a local model
- **Sustained budget** — caps dispatches across the penalty window, whose length is learned from the `Retry-After` NS reports; the allowance halves on a 429 and recovers one request per clean window
- **Class-based quota allocation** — at each window boundary, slots are divided across `P1_HIGH / P2_MEDIUM / P3_LOW` proportionally by demand with configurable hard ceilings; a shared spill pool absorbs unused budget
- **Per-appliance fairness** — when several appliances have shown recent demand, each is capped to a configurable fraction of the bucket; a lone appliance can still use the full bucket
- **Priority scheduling** — `P1_HIGH` / `P2_MEDIUM` / `P3_LOW` with aging-based starvation prevention
- **Cold-start safety** — boots with `LocalRemaining = 1` until first telemetry calibrates state
- **Stale-figure recovery** — a reported remaining older than the policy window is discarded rather than allowed to wedge dispatch
- **Hard lockdown on 429** — blocks all dispatch for the reported penalty duration; resumes at full allowance afterwards
- **Short ticket reaper** — tickets older than `CAS_TICKET_TTL_SEC` (default 10 s) are reclaimed so an abandoned/hung NS request never leaks an in-flight slot; the slot is charged as lost quota and late reports are counted as expected abandons, not anomalies
- **Legacy interference measurement** — quantifies quota consumed by uncoordinated scripts between dispatch and response
- **Live dashboard** - responsive, auto-refreshing dark UI at `/dashboard` with live quota rings, an NS-window-aligned request-volume chart (30-second buckets for 1h, with a quota ceiling and saturation markers) that switches between total and stacked-by-consumer views with external quota consumption, a p50/p95/max latency plot that can be viewed overall or per source, response-health and per-appliance breakdowns, and drill-down tables
- **Graceful shutdown** — `SIGTERM` drains the queue and closes SQLite cleanly

---

## Example Client Implementation (Python)

Drop this into your appliance script. Pattern: acquire → call NS → report.

```python

```python
import time
import threading
import logging
from datetime import datetime, timezone
from typing import Optional

import requests


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


class CASClient:
    """Thread-safe CAS client. One instance per appliance."""

    def __init__(self, cas_url: str, appliance_id: str) -> None:
        self.cas_url = cas_url.rstrip("/")
        self.appliance_id = appliance_id
        self.logger = logging.getLogger(__name__)

    def acquire(self, priority: str = "P2_MEDIUM") -> Optional[str]:
        """
        Request a dispatch ticket. Long-polls up to 35 s.

        Returns a token on success, or None on fallback (always sleeps 1.5 s).
        """
        try:
            r = requests.post(
                f"{self.cas_url}/acquire",
                json={"appliance_id": self.appliance_id, "priority_class": priority},
                timeout=35,
            )
            if r.status_code == 409:
                self.logger.warning("CAS 409: appliance already has an active ticket")
                time.sleep(1.5)
                return None
            if r.status_code == 503:
                self.logger.warning("CAS 503: queue full or timeout")
                time.sleep(1.5)
                return None
            if r.ok:
                return r.json().get("token")
            self.logger.warning("CAS unexpected status %d", r.status_code)
            time.sleep(1.5)
            return None
        except requests.RequestException:
            self.logger.warning("CAS unreachable")
            time.sleep(1.5)
            return None

    def report(
        self,
        token: str,
        priority: str,
        queued_at: float,
        acquired_at: float,
        api_sent_at: float,
        api_recv_at: float,
        ns_remaining: int,
        ns_reset: int,
        ns_rate_limit: int,
        status_code: int,
        retry_after: int = 0,
    ) -> None:
        """Fire-and-forget telemetry to /report (daemon thread)."""
        payload = {
            "token": token,
            "appliance_id": self.appliance_id,
            "priority_class": priority,
            "queued_at": _iso(queued_at),
            "acquired_at": _iso(acquired_at),
            "api_sent_at": _iso(api_sent_at),
            "api_recv_at": _iso(api_recv_at),
            "ns_remaining": ns_remaining,
            "ns_reset": ns_reset,
            "ns_rate_limit": ns_rate_limit,
            "status_code": status_code,
            "retry_after": retry_after,
        }

        def _do() -> None:
            try:
                requests.post(f"{self.cas_url}/report", json=payload, timeout=2)
            except Exception:
                pass

        threading.Thread(target=_do, daemon=True).start()
```