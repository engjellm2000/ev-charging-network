# Chargeway: an EV charging network in Go and Postgres

Drivers plan a trip, the planner picks charging stops along the way, and every
stop is booked in one transaction. Chargers stream telemetry, and when one
overheats, a background job cancels its bookings and re-plans the affected
trips from where the car is now.

The four parts depend on each other:

```
 simulator ──readings──▶ ingestor ──COPY──▶ readings (day partitions) ──▶ minute ──▶ hour ──▶ daily report
                            │ ring buffers, 30 s moving average                    (job queue, nightly DAG)
                            ▼
                   avg temp > 70 °C ──▶ job: charger_overheated (priority 1000)
                                           │ chargers.health = 'overheated'
                                           │ cancel live bookings on it
                                           ▼
                                        job: replan_trip (priority 500)
                                           │ locate the car on its plan
                                           ▼
 route planner ◀── only healthy chargers (telemetry) + free slots (bookings)
   │ Dijkstra / A* on the road graph, then a battery-aware search
   ▼
 book every stop in ONE transaction ──▶ bookings (exclusion constraint) + expiry jobs
```

## Run it

You need Go 1.22 or newer and Docker.

```powershell
docker compose up -d
```

```powershell
go build -o bin/evcharge.exe ./cmd/evcharge
```

```powershell
./bin/evcharge.exe seed
```

```powershell
./bin/evcharge.exe serve
```

`seed` gives every demo account a new random password and writes them to
`data/demo-credentials.txt` (ignored by git). There are three drivers (Ava,
Ben, Cy) and an operator account. Then open http://127.0.0.1:8080 and sign
in. The database URL defaults to
`postgres://ev:ev@127.0.0.1:5433/ev` and can be overridden with `DATABASE_URL`.

Map data © OpenStreetMap contributors, available under the ODbL.

To refresh the map, download main roads and places for an area from the
Overpass API into `data/osm-raw/` (ignored by git), then run
`evcharge import-osm -in roads.json,places.json -out internal/osm/maps/<name>.json -name <Name>`
and rebuild.

To see the main flow, sign in as Ava (the small battery). Click two
far-apart points on the map, for example the far north and the far south.
Keep 35% charge and click **Plan and book stops**. Then click **Pay for all
stops**, which opens the MockPay test checkout, and pay there. Back on the
map the booking turns confirmed a moment later, when the signed webhook
arrives.

To see a re-plan, sign in as the operator. Plan a trip and click **Make next
charger overheat**. Within about 40 seconds the charger turns red, its
booking is cancelled, and the trip moves to revision 2 with a different
stop. The Jobs and Audit tabs show each step.

Other commands:

```powershell
./bin/evcharge.exe lab -n 20
```

```powershell
go test ./...
```

```powershell
./bin/evcharge.exe migrate status
```

```powershell
./bin/evcharge.exe migrate down -steps 1
```

The tests use separate databases (`ev_test_<package>`) and never touch your dev data.

## 1. Booking (SQL)

`internal/db/migrations/0001_core.sql`, `internal/booking/`

```sql
CONSTRAINT bookings_no_overlap EXCLUDE USING gist (
    charger_id WITH =, slot WITH &&
) WHERE (status IN ('pending_payment', 'confirmed'))
```

* Two live bookings on the same charger can never overlap, whatever the app
  code does. Slots are half-open `[start, end)`, so back-to-back bookings are
  allowed. Cancelled and expired rows don't count.
* `CreateTx` reads the charger `FOR SHARE`, so a concurrent "mark overheated"
  waits until the booking commits. It inserts in a savepoint, so a clash
  doesn't break the caller's transaction, and enqueues the 10-minute expiry
  job **in the same transaction**. Booking and timer commit together or not at all.
* Audit: a trigger on bookings, chargers and trips writes the old and new
  rows to `audit_log`. The app tags each transaction with
  `set_config('app.actor', …)`, so the log says who did it (`api:dashboard`,
  `job:replan_trip`, …).
* Migrations are embedded SQL files, applied in order, one transaction each,
  under an advisory lock.

**The booking lab** (`internal/booking/lab.go`; the *Booking lab* tab or
`evcharge lab`) races N goroutines for the same slot on a table that has no
constraint. A typical result:

| strategy | won | double-booked | why |
|---|---|---|---|
| naive (READ COMMITTED, check then insert) | 20 | 190 pairs | everyone checks before anyone inserts |
| repeatable_read | 20 | 190 pairs | snapshots don't stop write skew: nobody updates a shared row |
| serializable | 1 | 0 | SSI aborts the losers with 40001; they retry and see the winner |
| for_update (lock the charger row) | 1 | 0 | bookers for one charger take turns |
| exclusion constraint | 1 | 0 | the index rejects the overlap, and it's the fastest |

## 2. Time series

`internal/telemetry/`, `0002_telemetry.sql`

* **Simulator:** each charger reports power, temperature and status every
  2 s. Power follows the charger's real bookings plus random walk-ins, and
  temperature follows power with lag.
* **Ring buffers:** each charger keeps its last 300 readings (10 minutes) in
  a fixed-size `Ring[T]`. `MovingAvg` gives an O(1) 30-second temperature
  average from a running sum. `Window(d)` computes time-based stats (1 min,
  5 min).
* **Alarm with hysteresis:** a charger is flagged above 70 °C average and
  cleared below 50 °C, so a single spike or a value hovering at the line
  doesn't flap.
* **Ingestion:** batched `COPY` into `readings` every second.
* **Partitioning by hand:** `readings` is `PARTITION BY RANGE (ts)` with one
  table per UTC day (`readings_p20261213`). Partitions are created ahead by a
  job, and on the fly if a write hits a missing one (SQLSTATE 23514). Retention
  is `DETACH` + `DROP TABLE`, and only for days the minute rollup has finished.
* **Rollups:** raw → `readings_minute` → `readings_hour` → `daily_report`.
  Rollup tables store sums and counts, not averages, so the next level is
  exact. Each level keeps a watermark and upserts, so runs are idempotent
  and catch up in bounded chunks.

## 3. Job queue

`internal/jobs/`, `0003_jobs.sql`

* **Claim:** `… ORDER BY priority DESC, run_at FOR UPDATE SKIP LOCKED LIMIT 1`,
  then mark the job running. N workers claim N different jobs without waiting
  on each other.
* **Retries:** exponential backoff (2 s, 4 s … 5 min) plus jitter, up to
  `max_attempts`, then `dead`. Handlers can return `jobs.Permanent(err)` to
  skip retries. Panics count as failures.
* **Priorities:** overheat 1000 > re-plan 500 > booking expiry 100 > rollups 10.
* **Delayed jobs:** `run_at`. The booking expiry is created with
  `run_at = created_at + 10 min`.
* **Dedupe:** a partial unique index on `dedupe_key` for live jobs, so a
  burst of alarms queues one overheat job per charger and one re-plan per trip.
* **Wake-ups:** an insert trigger calls `pg_notify('jobs')`. Workers `LISTEN`,
  and also poll every second in case a notification is missed.
* **Crash safety:** a reaper puts jobs that have been "running" too long back
  in the queue. Completion is guarded by `locked_by`.
* **Scheduler:** periodic jobs fire once per time slot across any number of
  instances, using a conditional `UPDATE schedules SET last_slot = …`.
* **Nightly DAG:** tasks declare `After: [...]`. `TopoSort` (Kahn's
  algorithm) checks the graph for cycles and unknown names, then enqueues
  the tasks in order with `depends_on` job ids. A job is only claimable once
  all of its dependencies have succeeded. If one dies, everything downstream
  is marked `skipped` (a recursive CTE) and the workflow fails.

```
partitions ─▶ minute ─▶ hour ─▶ report
                     └─▶ retention          prune_jobs (independent)
```

## 4. Route planner

`internal/roadgraph/`, `internal/planner/`

* **Road graph:** Luxembourg's real road network from OpenStreetMap:
  motorways, trunk, primary and secondary roads plus their slip roads,
  about 56 × 81 km. `evcharge import-osm` (`internal/osm`) turns an
  Overpass extract into the map file embedded in the binary
  (`internal/osm/maps/luxembourg.json`, 19k nodes, 36k directed edges). It:
  * projects latitude/longitude to kilometres;
  * reads speeds from `maxspeed`, or uses a default per road type;
  * follows `oneway` rules (motorways and roundabouts are one-way by default);
  * cuts each road at junctions, keeping a shape point every 300 m;
  * keeps only the largest strongly connected component (Kosaraju), so
    every node can reach every other node.

  Stations sit on major roads and take the name of the nearest town.
  `evcharge seed -map grid` still builds the old made-up region.
* **Dijkstra, then A\*:** both use a hand-written binary heap. Edge weight is
  travel time. The A* heuristic is straight-line distance at top speed, which
  never overestimates, so A* returns the same optimum while exploring about
  35% as many nodes (see `TestAStarMatchesDijkstra`, or the *Compare* button).
* **Battery limit:** hubs are the origin, the destination and the stations,
  with one Dijkstra per hub for hub-to-hub drives. A second Dijkstra runs over
  states `(hub, state of charge in 1% steps, charged here?)`, with elapsed
  time as the cost.
  * Drive to another hub only if the energy needed keeps the reserve.
  * Charge once per visit, to the next 5% level or higher. Charging is at full
    power up to 80%, then tapers, plus 3 minutes to park and plug in.
  * The charge step asks the availability snapshot for the **earliest free
    slot at the computed arrival time** on each healthy charger, waiting up to
    20 minutes. Busy chargers are avoided, or waited for when that is faster.

## 5. How the parts connect

`internal/trip/`

* **Plan:** only chargers with `status = 'available' AND health = 'ok'`, and
  only slots free in the bookings snapshot.
* **Book:** the trip row and every stop's booking (plus each expiry job) go in
  one transaction. If any insert hits the exclusion constraint, because
  someone took the slot after the snapshot, everything rolls back and the
  planner runs again on fresh data, up to 4 times. `TestBookingIsAllOrNothing`
  shows nothing leaks.
* **Re-plan:** `Locate` places the car on its plan at the current time (not
  started, driving toward node *n* with *x*% charge, charging, or arrived).
  The re-plan keeps what's done and a charge in progress if that booking is
  still live, cancels later bookings, plans from the car's next node with its
  estimated charge, books the new stops in a savepoint, and saves the joined
  plan as the next revision. If no route works, the trip is marked failed
  with a reason.

## 6. Hardening

### Migrations up and down

Each migration is a pair, `NNNN_name.up.sql` and `NNNN_name.down.sql`, and
the runner refuses one without the other. Every step runs in its own
transaction under an advisory lock, so two instances can't migrate at once.
`migrate down -steps N` undoes the newest N. `TestMigrationsRoundTrip`
applies everything, undoes everything, checks that no table is left behind,
then applies it all again.

### Login and access

`internal/auth`

* **Passwords:** stored as bcrypt hashes (`golang.org/x/crypto`). A wrong
  email is checked against a dummy hash, so it takes as long as a wrong
  password and response time doesn't reveal which accounts exist.
* **Sessions:** a random 32-byte token in an `HttpOnly`, `SameSite=Lax`
  cookie. The `sessions` table stores only its SHA-256, so a copy of the
  table can't be used to log in. Sessions last 12 hours, and the nightly
  prune job removes expired ones.
* **CSRF:** each session has its own token, which the page reads from
  `/api/me` and sends back as `X-CSRF-Token` on every write. Another site
  can make the browser send the cookie, but it can't read the token.
* **Roles:** drivers see and change only their own trips and bookings.
  Someone else's trip answers 404, the same as a missing one. Operators can
  also inject faults, run the lab and the nightly chain, and read jobs and
  the audit log. The map, stations and live feed stay public.
* **Audit:** the actor is the signed-in user (`user:3`), or
  `webhook:payments` for changes made by a payment.

### Rate limits

`internal/ratelimit` is a token bucket per key: it holds a burst of tokens
and refills at a steady rate.

| What | Key | Limit |
|---|---|---|
| Every API call | user, or IP when signed out | 20/s, bursts of 60 |
| Login | IP | 10/min |
| Login | email | 5/min (stops one account being guessed from many IPs) |
| Planning, lab, nightly chain | user | 30/min, bursts of 10 |

Over the limit the answer is `429` with `Retry-After`. `X-Forwarded-For` is
ignored unless you pass `-trust-proxy`, since any client could set it. The
buckets live in memory, so each instance counts on its own.

### Payments and webhooks

`internal/payments`

1. **Checkout:** prices the trip's unpaid bookings (€0.45 per kWh plus €1
   per stop). It records a pending payment with the exact booking ids it
   covers, then sends the driver to the provider's checkout page.
2. **Webhook:** the provider posts a signed event to
   `/api/webhooks/payments`. The header is
   `Payment-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "t.body")>`.
   * The signature is compared in constant time.
   * The timestamp must be within 5 minutes, so a captured request can't be
     replayed later.
   * Several `v1` values are allowed, so the secret can be rotated.
3. **Store once:** the event goes into `webhook_events`, keyed by its id,
   together with a job, in one transaction. A second delivery of the same
   event changes nothing.
4. **Apply:** the job confirms the covered bookings that are still pending.
   * If the amount doesn't match, or some bookings expired before the money
     arrived, the payment is marked `refund_due` with a note. The money is
     never kept quietly.
   * The redirect back from checkout is never treated as proof of payment.

`serve` runs **MockPay**, a stand-in provider with a checkout page. It
signs its webhooks with the shared secret and delivers every event twice
on purpose. In production, run with `-mock-payments=false` and set
`PAYMENT_WEBHOOK_SECRET` and `PAYMENT_CHECKOUT_URL` to the real provider's
values.

## Layout

```
cmd/evcharge          migrate [up|down|status] | seed | serve | lab | import-osm
internal/db           pool, embedded up/down migrations, error codes
internal/auth         passwords, sessions, CSRF, roles
internal/ratelimit    token-bucket limiter and middleware
internal/payments     checkout, webhook signatures, payment events, MockPay
internal/booking      booking service, isolation lab
internal/telemetry    ring buffers, simulator, ingest, partitions, rollups
internal/jobs         queue, workers, scheduler, DAG
internal/roadgraph    graph, grid generator, Dijkstra, A*
internal/osm          OpenStreetMap import, embedded Luxembourg map
internal/seed         demo data: stations, chargers, drivers, background bookings
internal/planner      battery-aware stop planner, availability schedule
internal/trip         plan + atomic booking, locate, re-plan, overheat handling
internal/app          wiring: handlers, schedules, nightly workflow
internal/api          JSON API + SSE live feed
web/static            dashboard (plain JS + SVG, embedded in the binary)
```

## Shortcuts taken on purpose

* The payment provider is simulated (MockPay). Refunds are flagged
  (`refund_due`) but not sent anywhere.
* Rate limits are per process, not shared between instances.
* There's no sign-up or password reset; accounts come from `seed`.
* The car's position is estimated from its plan, not from GPS.
