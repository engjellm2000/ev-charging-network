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

You need Go 1.27 or newer and Docker.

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
./bin/evcharge.exe serve -mock-payments -ops-addr 127.0.0.1:9090
```

`-mock-payments` turns on the built-in test payment provider (it's off by
default, because anyone who can reach it can mark a checkout paid).
`-ops-addr` serves `/metrics` and Go's profiler on a separate, private
port.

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

### Everything in containers

```powershell
docker compose --profile app up -d --build
```

```powershell
docker compose run --rm app seed -credentials -
```

The first command builds the image and starts Postgres and the app on
http://localhost:8080. The second seeds the database and prints the demo
logins. The plain `docker compose up -d` from above still starts only
Postgres. If you already run Postgres or the app on ports 5433 or 8080,
stop those first.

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
buckets live in Postgres (`ratelimit.PGStore`, an unlogged table) so that
every instance counts against the same limit; see section 9. One upsert
statement refills and takes a token. If the database can't answer, the
limiter lets the request through and counts
`evcharge_rate_limit_store_errors_total`; a limiter shouldn't turn a
database hiccup into an outage.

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

With `-mock-payments`, `serve` runs **MockPay**, a stand-in provider with a
checkout page. It signs its webhooks with the shared secret and delivers
every event twice on purpose. It is off by default. For real use, leave it
off and set `PAYMENT_WEBHOOK_SECRET` and `PAYMENT_CHECKOUT_URL` to the real
provider's values.

## 7. Under load

`cmd/loadgen` simulates many drivers at once. Each one plans and books a
trip, then pays most of them through MockPay and waits until the webhook
has confirmed the bookings, or cancels some. 40% of trips use four shared
cross-country routes, so drivers compete for the same chargers. Telemetry
keeps streaming in the server the whole time. The tool measures latency
per operation on the client side, and reads the server's own counters from
`/api/ops/health` before and after the run, summed over every instance. It
signs in as an operator by creating a session for the seeded operator
straight in the database.

```powershell
./bin/evcharge.exe serve -addr 127.0.0.1:8090 -mock-payments -ops-addr 127.0.0.1:9091
```

```powershell
./bin/loadgen.exe -url http://127.0.0.1:8090 -drivers 200 -duration 60s
```

Point the server at a scratch database (`DATABASE_URL=.../ev_load`, seeded
first), since the run creates thousands of trips. The figures below are
from 200 drivers for 60 s on an 8-core laptop, starting from a fresh seed
each time.

| | first run | after the fixes |
|---|---|---|
| trips booked per second | 25.5 | 68.8 |
| plan and book, p50 / p95 | 2,201 / 3,947 ms | 76 / 720 ms |
| list trips, p95 | 2,783 ms | 136 ms |
| pay → bookings confirmed, p95 | 10.3 s | 1.1 s |
| job queue lag, p95 | 9.7 s | 0.8 s |
| time spent waiting for a database connection | 6,752 s | 497 s |
| server errors | 0 | 0 |

**What was slow.** The pool looked like the problem: 36,000 waits for one
of its 20 connections. But `pg_stat_activity` showed those connections
idle on the Postgres side. A CPU profile (`/debug/pprof/profile` on the ops
port) explained it: the CPU was saturated, and 85% of the time went into
the planner. Every plan ran a full Dijkstra over all 19,120 road nodes from
every station it considered, up to 22 of them per request. Goroutines
holding connections couldn't get CPU time to finish and give them back.

**Fix 1: cache station trees.** The roads don't change while the server
runs, so the shortest-path tree from each station is computed once and
shared (`Graph.CachedTree`). A plan now searches only from its own origin.
CPU use dropped from 7.2 cores to 2.2.

**Fix 2: deadlocks.** With planning fast, many transactions wrote
overlapping bookings for the same charger at the same moment. The first
re-run had 104 failed bookings with `deadlock detected`. The exclusion
constraint is checked after the new index entry goes in, so two writers
can each find the other's uncommitted row and wait for it. That happens
with two inserts, or with an insert and a confirm, which writes a new row
version. Postgres only breaks the tie after its 1 s deadlock timeout. Now
every writer of live bookings first locks the chargers involved, in id
order (`booking.LockChargers`). Writers on one charger take turns for a few
milliseconds, and the loser gets an ordinary conflict and re-plans.
`TestRacingWritersNeverDeadlock` races 51 writers per round. It fails within
two rounds with the old locking and passes 25 rounds with the new.

**Fix 3: a faster planner.** After fix 1 a profile at 4.4 cores showed the
planner at 65% of CPU: charge-curve maths 30%, graph search 18%, finding
free slots 12%.

* *Charge curve in closed form.* `ChargeMinutes` integrated the taper above
  80% in small steps. Power falls linearly there, so the time is a
  logarithm and can be written down (`TestChargeMinutesMatchesIntegral`
  checks it against the old integral).
* *Reverse trees.* The drive from each station to the destination used a
  forward search per station. One search backwards from the destination,
  over reversed edges, gives all of them; it is cached per destination
  (`Graph.CachedTreeTo`, `Tree.PathFrom`; `TestReverseTreeMatchesForward`
  checks it on a map with one-way streets).
* *A\* only when it can pay off.* The direct origin→destination drive uses
  A\*, and is skipped outright when the battery can't cover 95% of the
  straight-line distance.
* *Stop trying a failed charger.* If a charger had no free slot for some
  target charge level, it won't have one for a higher level either, so the
  search stops trying it.
* *Free slots by binary search.* Each charger's bookings are kept sorted,
  each with the latest end time so far, so the first booking that could
  overlap is found by binary search instead of a scan
  (`TestEarliestFreeMatchesScan` compares the two on random schedules).

| `go test -bench . ./internal/planner` | before | after |
|---|---|---|
| plan one Luxembourg trip | 28.7 ms | 8.7 ms |
| build the booking schedule | 5.9 ms | 0.9 ms |

Under the same load (200 drivers), plan and book went from 118 / 1,463 ms
to 38 / 562 ms (p50 / p95) and CPU from 4.4 cores to 1.1. Trips per second
stayed at 68.8, because that is how fast 200 drivers with think time ask.
With 400 drivers one instance booked 119 trips a second, and the database
connection pool became the limit (84,000 waits).

**Not cached: the booking schedule.** Each plan loads the bookings near the
route fresh. A schedule cached for a minute would save about a millisecond
of database time per plan, but every plan made from a stale copy offers
slots that are already gone, and each of those comes back as a conflict and
a re-plan. With the CPU no longer short, that trade isn't worth it.

The 422 responses in a run are real outcomes, not errors: at several
thousand trips a minute the 67 chargers fill up, and some routes have no
free slot within the 20-minute wait limit.

## 8. Running it in production

* **Metrics:** the server's metrics are in Prometheus format, from a small
  hand-written registry (`internal/metrics`). They cover:
  * requests and latency per route;
  * trip booking attempts by result (booked, conflict, gave up);
  * job queue lag, run time and results;
  * payment webhooks by result;
  * rate-limit refusals;
  * telemetry rows;
  * pool connections and waits.

  They're served on the `-ops-addr` listener, along with `/debug/pprof`.
  `/metrics` is also on the public port if `METRICS_TOKEN` is set, and then
  needs it as a bearer token. Neither trusts "the request came from
  localhost", which is what every request looks like behind a reverse
  proxy on the same machine.
* **System tab:** operators see the same numbers in the dashboard's System
  tab, as live rates and percentiles, summed over every instance, with a
  table of instances and which one is the leader.
* **Logs:** every request gets an ID. It's returned in `X-Request-ID`,
  included in its log line, and shown in the body of a 500 response, so a
  user's error report leads to the log line. Set `LOG_FORMAT=json` for log
  collectors and `LOG_LEVEL` for verbosity.
* **Health:**
  * `/healthz` answers whenever the process is serving. It deliberately
    doesn't check the database.
  * `/readyz` checks the database, and fails as soon as shutdown starts.
* **Shutdown** on SIGTERM happens in order:
  1. Readiness fails.
  2. The server waits `-drain` for the load balancer to notice.
  3. In-flight requests finish, and live streams are closed.
  4. Workers finish their current job.
  5. Telemetry flushes its last batch.
* **Image:** the `Dockerfile` builds a 29 MB distroless image that runs as
  a non-root user, with a `HEALTHCHECK` (`evcharge healthcheck`, since the
  image has no curl). MockPay is off in the image.
* **CI:** `.github/workflows/ci.yml` runs in GitHub Actions against a
  Postgres service. It checks formatting, runs `go vet` and
  `go test -race`, checks that the browser scripts parse, and builds the
  image.

## 9. Several instances

`internal/cluster`, `deploy/nginx.conf`, migration `0007_cluster`

```powershell
docker compose --profile cluster up -d --scale node=3
```

This starts three app containers behind nginx on http://127.0.0.1:8088.
Set `CLUSTER_DATABASE_URL` to point them at a database other than the
compose one. Anything that lived in one process had to move:

| State | One process | Several instances |
|---|---|---|
| Rate-limit buckets | a map in memory | unlogged table `rate_buckets`, one upsert per request |
| Charger simulator | runs in the process | runs only on the leader |
| Live readings | in-memory ring buffers, fed by the ingestor | every node publishes the readings it wrote on `NOTIFY evcharge_readings`; the others apply them |
| Overheat / cool commands | change the simulator | `NOTIFY evcharge_faults`, acted on by the leader |
| Charger status changes | refreshed the live-feed snapshot | a trigger on `chargers` sends `NOTIFY evcharge_chargers`; every node drops its snapshot |
| Process metrics | `/metrics` | each node writes its own into `instances` every 3 s; the System tab sums them |

* **Leader election** is a session advisory lock held on a dedicated
  connection (`pg_try_advisory_lock`). Whoever holds it runs the simulator.
  If that node dies, Postgres releases the lock when the connection drops,
  and the next node to try (every 2 s) takes over.
  `TestLeaderFailoverAndNotify` kills the leader and waits for the other
  node to take over.
* **Why bookings aren't notified.** Every transaction that runs `NOTIFY`
  takes one database-wide lock while it commits, so notified commits happen
  one at a time. Charger status changes are rare, so they are notified;
  bookings, at a hundred a second, would queue behind that lock. The live
  feed already reloads bookings every few seconds, which is soon enough.
* **Payloads** must stay under 8,000 bytes, so readings are packed as
  arrays (`[charger, unix ms, kW, °C, status]`) and split into chunks.
* **Jobs** needed no change: `SKIP LOCKED` already lets every node's
  workers share one queue.
* **Draining a node.** The first failover test had requests hanging for
  30 s. nginx kept reusing idle keep-alive connections to the node that was
  shutting down. Now a node turns off keep-alive as soon as it starts
  draining, so each response tells nginx to close the connection, and
  nginx retries a refused connection on another node.

Results, 400 drivers for 60 s, with the nodes and Postgres on one laptop:

| | 1 node | 3 nodes |
|---|---|---|
| trips booked per second | 91.0 | 132.6 |
| plan and book, p50 / p95 | 255 / 2,509 ms | 33 / 425 ms |
| plans that gave up after conflicts | 464 | 34 |
| time spent waiting for a database connection | 790 s | 275 s |
| server errors | 0 | 0 |

Three nodes have three connection pools, which is most of the gain; they
share the laptop's CPU with Postgres, so this is not three times the
throughput. With the leader stopped by `docker stop` in the middle of a
120-driver run, no request failed, the slowest took 2.8 s, and a new
leader was running the simulator within about 4 s.

## 10. Phone view

`web/static/drive/` at http://localhost:8080/drive/

A page for the driver, sized for a phone and installable as an app (it has
a web manifest and a service worker). It shows one thing large: the next
charging stop, as a blue road sign, with the charger's live state along
the bottom (free, in use, overheated or out of service) from the same
`/api/live` stream as the dashboard. Below it are the payment button and
the rest of the route.

* **Planning** uses place names instead of map clicks. `GET /api/places`
  lists Luxembourg's towns and villages with the road node nearest each.
* **Re-plans.** When a charger fails, the server re-plans the trip and
  raises its revision. The phone keeps the last revision the driver has
  seen. A newer one brings up a yellow detour sign naming the old and new
  stop, plus a notification if the page is in the background and the
  driver allowed them.
* **Payment** goes through MockPay and comes back to `/drive/`. Checkout
  accepts a `return` path only if it is a path on this site
  (`SafeReturnPath`), so the link can't be used to send someone elsewhere.
* **Offline.** The service worker answers from its cache when the network
  is down: the page itself, and the driver's own trips. The page says how
  old the copy is. The live stream is never cached. Signing out deletes the
  cached trips.

## Layout

```
cmd/evcharge          migrate [up|down|status] | seed | serve | lab | import-osm | healthcheck
cmd/loadgen           load generator: simulated drivers, latency and server metrics
internal/db           pool, embedded up/down migrations, error codes
internal/auth         passwords, sessions, CSRF, roles
internal/ratelimit    token-bucket limiter and middleware
internal/metrics      Prometheus-format counters, histograms and gauges
internal/logx         request IDs in log lines
internal/payments     checkout, webhook signatures, payment events, MockPay
internal/booking      booking service, isolation lab
internal/telemetry    ring buffers, simulator, ingest, partitions, rollups
internal/jobs         queue, workers, scheduler, DAG
internal/roadgraph    graph, grid generator, Dijkstra, A*
internal/osm          OpenStreetMap import, embedded Luxembourg map
internal/seed         demo data: stations, chargers, drivers, background bookings
internal/planner      battery-aware stop planner, availability schedule
internal/trip         plan + atomic booking, locate, re-plan, overheat handling
internal/cluster      leader election, NOTIFY fan-out, instance heartbeats
internal/app          wiring: handlers, schedules, nightly workflow
internal/api          JSON API + SSE live feed
web/static            dashboard (plain JS + SVG, embedded in the binary)
web/static/drive      phone view for drivers (PWA)
deploy                nginx config for the cluster profile
```

## Shortcuts taken on purpose

* The payment provider is simulated (MockPay). Refunds are flagged
  (`refund_due`) but not sent anywhere.
* Each node keeps its own live-feed snapshot and drops it when told a
  charger changed; bookings show up there within a few seconds, not
  instantly.
* A driver's direct bookings (outside a trip) are capped at 2 hours, at
  most 24 hours ahead, and 2 unpaid at once. The count is checked before
  inserting, so two simultaneous requests can both get through.
* There's no sign-up or password reset; accounts come from `seed`.
* The car's position is estimated from its plan, not from GPS.
