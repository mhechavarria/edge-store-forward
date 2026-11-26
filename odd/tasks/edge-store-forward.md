# Feature: edge store-and-forward agent

Locator: `odd/tasks/edge-store-forward.md` (repo `edge-store-forward`).
Engram mirror: topic `odd/edge-store-forward/tasks`.

## Objective

A small, well-tested Python device agent that buffers telemetry on the device and
forwards it to the cloud (AWS IoT Core over MQTT) over an unreliable, metered link.
It is the code sample for an architecture deep dive on 2026-11-30.

## Problem

Field devices lose connectivity, run on metered SIM data, and reboot without warning.
Data must not be lost, important data must not wait behind bulk data, and the
link budget must not be blown by a backlog flush after an outage.

## Why

The sample has to show device-to-cloud architecture judgement: what is guaranteed,
what is traded away, and why. The code is directed with Claude Code; the
decisions are the author's and are recorded in the README.

## Scope

- Persistent on-device queue (SQLite) that survives restarts.
- Priority classes: alerts > reports > logs.
- Bandwidth cap with a token bucket measured in bytes.
- Retry with exponential backoff and full jitter.
- At-least-once delivery with a message id for downstream dedupe.
- Transport behind a port; MQTT/IoT Core adapter; tests use a fake broker.
- README with a "Decisions & tradeoffs" section, including Greengrass stream
  manager: why not here, when yes.

Out of scope: real AWS provisioning, certificates, Greengrass deployment, a cloud
consumer beyond the fake broker.

## Constraints

- Python 3.10 (available locally). No Docker on this machine.
- Clock and randomness injectable, so tests are deterministic.
- Small work-unit commits with their tests (native review budget is per commit).
- Decisions and tradeoffs live in the README, not in a separate design doc.
- Size heuristic ~400 authored lines per task is advisory only.

## Route

ODD (chosen 2026-11-24 over SDD). Per-task route below.

## Tasks

Rewritten 2026-11-26 after the architecture conversation (D0-D10) and a Codex
review of the plan. Each task: RED -> GREEN -> REFACTOR, one work-unit commit.
Route per task decided at start (inline by default; delegated writer when it
touches 2+ non-trivial files).

- [x] T1 Scaffold: packaging, domain/ports/adapters layout, pytest, minimal README
      decision index (not full D0-D10 prose yet), typed config model with validation.
      Route: inline. Done 2026-11-26: 65cce68 (chore), c04b6e0 (test, RED: 7 passed
      11 xfailed), c52a45f (feat, GREEN: 18 passed); pushed. Mutants checked (bool
      rejection, `>` vs `>=`, stub TypeError not hidden by xfail). Codex reviewed
      twice; Mariano approved. Review assess (base 65cce68): medium, review_due false
      (under_budget), stays pending in the slice; boundary remains 65cce68.
- [x] T2 Time-boxed IoT Core QoS 1 spike (one publish); record the outcome only. (D0)
      Done 2026-11-26, well before the Sun 29 cut-off: CONNACK Success, PUBACK mid=1
      on esf/spike/hello, 89-byte payload, rtt 38 ms (eu-central-1, from Spain).
      Script: spikes/iot_core_publish.py (paho-mqtt 2.2.0, installed isolated with
      pip --target, not a project dependency). AWS side, run as IAM user esf-dev
      (not root; scoped to IoT in eu-central-1): thing esf-spike-device, one ACTIVE
      certificate, policy esf-spike-policy (Connect only as client esf-spike-device,
      Publish only on esf/spike/*). Keys and Amazon Root CA 1 live OUTSIDE the repo
      (~/.config/esf-spike, 0600). Outcome: the real adapter (T18) is viable.
- [x] T3 Revisit D6 first. SQLite queue schema (seq, class, payload, created_at,
      clock_synced, boot_id, boottime_ns), WAL + synchronous=FULL, restart
      durability, single and batch enqueue. (D6, D8)
      Route: delegated writer (4 non-trivial files). Done 2026-11-26: RED 18 passed
      28 xfailed, GREEN 46 passed. seq uses AUTOINCREMENT (never reused: it is the
      dedupe id). Pragmas verified by readback at open. 8 mutants all caught.
      Codex found that a failed COMMIT (disk full / busy) left the transaction
      open and blocked every later enqueue; reproduced RED, fixed (COMMIT inside
      the try, rollback only if still in a transaction).
- [x] T4 Queue selection and atomic batch ack, with an extension point for budget
      accounting in the same transaction. (D1, D2, D6)
      Route: delegated writer (2 non-trivial files + README). Done 2026-11-26:
      RED 8547f30 (46 passed, 29 xfailed), GREEN 1890891 (77 passed); pushed.
      Interface: select_batch(limit, classes=None) (strict priority then seq; the
      class filter lets T7 fetch the oldest log under a report backlog, Codex pass 1),
      ack(seqs) -> rows deleted (one transaction, unknown/duplicate seqs are a no-op,
      seqs consumed once), ack_hook(conn, per-class AckTotals) run after the delete
      and before COMMIT (T9 budget). 14 mutants killed, 1 equivalent (no dedupe).
      README: D1, D2 (hook only), D6, D9 (config only) expanded; Codex caught two
      overclaims (hook "no extra write", per-class batching enforced) and the parent
      caught an unsourced D9 "Rejected" line, all fixed. Codex: 4 passes; Mariano
      approved. Review assess (base 65cce68, committed-only, untracked .atl/
      excluded): medium (pyproject.toml config change), review_due false
      (under_budget), 1275 changed lines in the slice; boundary remains 65cce68.
- [ ] T5 Admission contracts: 128 KB ceiling on the serialized payload, class
      capacities, report rejection, log eviction with logs_dropped. (D3, D9)
- [ ] T6 SQLITE_FULL handling and emergency alert admission (purge oldest logs). (D4)
- [ ] T7 Scheduler: strict priority plus the every-N starvation rule. (D7)
- [ ] T8 Byte token bucket on an injectable monotonic clock. (D2, D8)
- [ ] T9 Persistent billing-period budget, alert reserve, atomic ack accounting;
      AWS billable counter optional. (D2, D9)
- [ ] T10 Publish-rate limiter, default 90/s. NOT cuttable: it is the defense
      against the undocumented PUBACK-after-discard behavior. (D9)
- [ ] T11 Backoff: exponential + full jitter, injectable RNG and monotonic clock, cap.
- [ ] T12 Transport port and fake broker: PUBACK, dedupe, link cuts. (D1)
- [ ] T13 Forwarder happy path: priority drain, in-flight window 10, delete only
      on PUBACK. (D1, D9)
- [ ] T14 Forwarder retry/reconnect behavior, stable message ids.
- [ ] T15 Disk free-space metric in the report; threshold alerts with hysteresis
      optional. (D5)
- [ ] T16 Runnable simulator / demo entrypoint with structured logs and an
      in-memory counters snapshot (no logging framework, no metrics backend).
- [ ] T17 End-to-end acceptance and failure tests.
- [ ] T18 Optional real IoT Core adapter (depends on T2 outcome). (D0)
- [ ] T18b Theory-vs-implementation walkthrough with Mariano before the demo (user
      request 2026-11-26): every decision D0-D10, the code that implements it, the
      test that proves it, and any drift between the two. Not cuttable.
- [ ] T19 README final pass (every decision with its rejected alternative) and a
      rehearsed demo script.
- [ ] T20 Optional TUI adapter over the simulator (never in domain or acceptance
      scope). Still to be discussed.

Cut order if time runs out: T20 TUI -> T18 real IoT Core adapter -> AWS billable
counter -> T15 hysteresis alerts (keep the metric) -> T9 persistent budget (last
resort; D2 is central evidence). T10 is never cut.

## Architecture conversation (2026-11-24/25)

Reviewed point by point after a Codex critique. Confirmed decisions:

- D0 IoT Core adapter built last and optional; early ~30 min spike (one QoS 1 publish);
  hard cut-off Sun 2026-11-29 12:00 (was "Fri 2026-11-28", a wrong weekday; moved
  on 2026-11-26 because Mariano works all of Sunday), else the demo runs on the fake broker.
- D1 Delivery boundary = broker acceptance (MQTT QoS 1 PUBACK), not consumer
  persistence. Delete on PUBACK. Cloud-side durability is the cloud's job (rule
  error actions, idempotent consumer deduping by message_id). No app-level ack:
  it adds complexity and spends SIM data. README states the boundary explicitly.
- D2 Two controls: token bucket (rate, protects the link, in memory) plus a
  persistent billing-period budget (volume, protects the bill). Budget limit and
  alert reserve come from config (fixed, in memory). Bytes used persist in SQLite,
  updated in the SAME transaction as the delete-on-PUBACK: atomic, no extra eMMC
  write. When the common budget is spent, only alerts may use the reserve; when the
  reserve is spent, nothing is sent until the next period. Counted bytes = payload
  + estimated protocol overhead (stated hypothesis; real billing is carrier-specific).
- D3 No-loss is a per-class contract, not global. "Accepted" (enqueue returns OK)
  is the commitment. Alerts: never dropped, reserved space. Reports: never dropped
  once accepted; if there is no room, enqueue REJECTS (backpressure to the
  producer). Logs: best-effort, capped share of the queue, oldest dropped first.
  Drops are counted (logs_dropped) and reported upstream: known loss, never silent.
  Resolves the overflow-policy open decision.
- D4 Physical disk full (other processes can fill the shared eMMC before the queue
  cap): SQLITE_FULL on enqueue = rejection, never a crash loop; emergency purge of
  oldest logs to make room for an alert (counted in logs_dropped); no VACUUM
  (deleted pages are reused; VACUUM rewrites the whole db and needs free space).
- D5 Disk monitoring: free space read with shutil.disk_usage (read-only, no eMMC
  write) and carried in the periodic report; device-side ALERT on 80/90/95%
  thresholds with hysteresis (re-arm 5 points below), inheriting the alert budget
  reserve (D2) and reserved queue space (D3). In code: metric + threshold alert.
  README only: IoT rule -> CloudWatch, silent-device alarm, fill-time projection.
- D6 Durability: WAL + synchronous=FULL (NORMAL can lose the last commits on power
  loss, breaking the "accepted" promise of D3). fsync cost is per commit, so logs and
  reports are enqueued in batches (one transaction per batch) and acks are deleted in
  batches together with the D2 counter. Alerts are written alone and immediately,
  with their own fsync. No wear-reduction claim without a measurement (fsyncs per
  1000 messages with and without batching, if time allows).
  REVISIT closed 2026-11-26: Mariano kept D6 as written.
- D7 Starvation: strict priority plus an "every N" rule (N=10, from config). Alerts
  always go first and are never part of the rule. Between reports and logs, after N
  consecutive report sends, the next send is the oldest waiting log if one exists.
  The counter lives in memory and resets on restart (losing it only delays one log).
  Logs still spend the common budget (D2) and never touch the alert reserve. Tested
  with a deterministic test (constant report stream, a log still goes out by send
  N+1). Rejected: WFQ / Deficit Round Robin (byte fairness, but D2 already bounds
  bytes, alerts would still need strict priority on top, harder to explain). README
  names it as the upgrade path if logs come to dominate volume.
- D8 Clocks: durations (token bucket, backoff, D5 hysteresis) use time.monotonic,
  never the wall clock (an NTP step would refill the bucket at once). Wall clock only
  for dates: created_at and the billing period (which only moves forward; a backward
  step never resets the budget). Ordering and dedupe by (device_id, seq), seq = SQLite
  autoincrement, never by timestamp. Messages created before the wall clock is synced
  are sent as-is with clock_synced=false, plus two raw fields with no device-side logic:
  boot_id (/proc/sys/kernel/random/boot_id) and boottime_ns
  (time.clock_gettime_ns(time.CLOCK_BOOTTIME), counts suspend, verified on Python
  3.10.12). The cloud can correct them later: the first synced message of the same
  boot is the anchor. Rejected for the sample: device-side correction at send time
  (needs a ClockSync port, D-Bus NTPSynchronized adapter, still only an estimate);
  README names it as the production upgrade. Hybrid logical clocks rejected: single
  producer per device. Production time source may be GNSS (hypothesis, ask Matt).
- D9 AWS IoT Core limits (checked against docs.aws.amazon.com/general/latest/gr/iot-core.html
  and aws.amazon.com/iot-core/pricing, 2026-11-26; none adjustable): payload <= 128 KB
  (rejected above), 100 publishes/s per connection (excess DISCARDED), 512 KB/s
  (excess delayed), 100 unacked QoS 1 in flight, keep-alive 30-1200 s. Decisions:
  max_message_bytes configurable with a hard 128 KB ceiling, validated on the final
  serialized payload at ENQUEUE (oversize rejected, like D3). In-flight window
  configurable, default 10. Publish-rate limiter, default 90/s (the quota counts
  inbound + outbound on the connection; headroom). No 512 KB/s control (SIM is far
  slower), README line only. D2 stays in estimated SIM bytes (AWS 5 KB metering is
  AWS cost, not SIM volume); optional separate counter aws_billable_messages +=
  ceil(payload/5120). Whether AWS still PUBACKs a publish it discards for rate is
  UNDOCUMENTED: staying under the quota is the defense; README states PUBACK = broker
  accepted, not processed. 5 KB envelope packing of small logs: out of scope, README
  upgrade path. Free tier (12 months, 500k messages + 2.25M connection-minutes/month)
  covers the demo.
- D10 Compression: OUT of scope. README only: compress at enqueue, per class (logs
  yes, small alerts no), and D2 budget / D9 128 KB ceiling measured on compressed bytes.

## Acceptance criteria

- `pytest` passes from a clean checkout.
- Killing the link mid-batch loses no message; resent messages carry the same id.
- Restart with a non-empty queue resumes in priority order.
- Under a byte budget, alerts go out before logs and the cap is never exceeded.
- README explains every decision with the alternative it rejected.

## Checks

- `pytest -q` per task, full suite at task close.
- TDD mode: ON (source: explicit user choice, 2026-11-26). Runner: `python3 -m pytest`
  (system pytest; no venv on this machine, `pythonpath = ["src"]`). Observed RED
  before implementation, then GREEN, then REFACTOR.
- RED in history without breaking it (2026-11-26, after Codex flagged that a failing
  commit breaks bisect): per task, a `test(...)` commit with the interface stub and
  the new tests marked `@pytest.mark.xfail(strict=True)` (suite green, RED checkable
  by checkout), then a `feat(...)` commit that implements and removes the markers.

## Open decisions

- (Resolved by D3: overflow policy.)
- (D6 REVISIT closed: kept as written.)
- How the device decides `clock_synced` (D8 defines the flag, no task built the real
  source: systemd NTPSynchronized, adjtimex, or GNSS). T3 ships only the DeviceClock
  port with a fake. Decide by T16 (simulator).
- Threading: sqlite3 connections default to check_same_thread=True; decide which
  thread owns the queue connection before the forwarder (T13).
- Demo UI / TUI (T20): not discussed yet.
- Delivery strategy: forecast now well above ~900 lines (20 tasks), above the ~400 budget.
  Default `ask-on-risk`; solo repo, PR slicing not decided.
- Commits: user rule is no auto-commit; ask before committing each work unit.
  Remote: private GitHub repo mhechavarria/edge-store-forward (created 2026-11-26,
  origin set; first push 2026-11-26 with the T1 commits). After each approved commit, push to origin (user request).
  Keep private: this doc names the interview; clean it before any visibility change.
  Pre-commit gate (user rule, 2026-11-26): before EVERY commit, a Codex review of
  the pending change AND Mariano's own review; findings resolved before committing.

## Progress

- 2026-11-24: repo created (`git init`, branch `main`, no commits). Feature doc written.

- 2026-11-24: PAUSED by the user before T1. Task list is provisional and may be
  rewritten after the architecture conversation.
- 2026-11-26: D7 (starvation), D8 (clocks) and D9 (AWS limits), D10 (compression out) decided. TDD ON. Task list rewritten
  (T1-T20, Codex-reviewed). IoT Core cut-off moved to Sun 2026-11-29 12:00.

## Next step

T1-T4 done and pushed (last 1890891). Next: T5 (admission contracts: 128 KB
ceiling, class capacities, report rejection, log eviction with logs_dropped).
Before the demo: T18b, theory vs implementation walkthrough with Mariano. Discuss
the demo UI before T20. IoT Core spike cut-off Sun 2026-11-29 12:00 (spike done).
