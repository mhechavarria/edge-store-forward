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
- [x] T5a Accounting and limits: per-class byte caps in Config (validated), the
      class_usage running total (enqueue and ack, rebuilt at open, property test),
      128 KB ceiling on the payload at enqueue, mixed-class batches rejected.
      (D9, D11, D12, D15)
      Route: delegated writer (4 non-trivial files + README). Done 2026-11-26:
      RED 09563cf (87 passed, 39 xfailed), GREEN e179134 (136 passed), doc
      amendments 03c8e0b; pushed. Codex: RED 2 passes (mixed batch in an old
      test, usage rollback on mid-batch failure, oversize-first order, duplicate
      ack, all class pairs); GREEN 3 passes + 1 targeted (T4-schema migration
      test; open-time cost noted for T5b README; pass 3 found the unconditional
      usage rewrite at open = crash loop on a full disk, fixed to verify and
      repair only if inconsistent; targeted pass showed the fix is proven only
      against an authorizer, so a genuine SQLITE_FULL test via max_page_count was
      added and D4/D12 amended: open-survives-full-disk moves to T6). Rejected
      Codex finding: xfail could hide another NotImplementedError (markers are
      removed in the GREEN commit). Mutants: ~20 by hand, all killed; the
      unconditional-rewrite mutant is caught by the authorizer/trace tests, not
      by the max_page_count test (the rewrite fits in existing pages). Mariano
      approved each commit. Review assess (base 65cce68, committed-only, .atl/
      excluded): medium (configuration_change), review_due false (under_budget),
      2129 changed lines in the slice; boundary remains 65cce68. Note: the native
      budget reports under_budget well past ~400 lines; not investigated.
- [x] T5b Overflow and identity: report batches rejected when they do not fit,
      log eviction of oldest queued logs (all or nothing per batch), logs_dropped
      and log_bytes_dropped, queue_meta with queue_epoch; README D1 fixed to
      (device_id, queue_epoch, seq), README D3/D11-D15 expanded. (D3, D13, D14, D15)
      T5 was split 2026-11-26 (Mariano): the design conversation grew it past
      ~600 lines with tests.
      README D12 must also state the open-time cost (Codex, T5a GREEN pass 2):
      every open does a read-only scan of all payloads (startup latency
      proportional to queue size); only inconsistent usage takes the write lock
      (BEGIN IMMEDIATE) and repairs. Acceptable for a single-owner device process.
      Route: delegated writer (2 non-trivial files + README; fresh writer after
      T5a). Done 2026-11-26: docs 5e87e6a (D13c clarification), RED 1c1481f
      (144 passed, 45 xfailed), GREEN de9874e (192 passed); pushed.
      Interface: QueueFullError(Exception) with message_class, requested_bytes,
      used_bytes, cap_bytes (not a ValueError: backpressure, not a bad batch);
      DropCounters(logs_dropped, log_bytes_dropped) via drop_counters();
      queue_epoch property; queue_meta(id, queue_epoch, logs_dropped,
      log_bytes_dropped) created with the db; a T5a db gets a new epoch.
      Codex RED: pass 1 caught the cap check before BEGIN (TOCTOU), moved inside
      the tx; pass 2 showed the two-connection test was sequential, replaced by a
      deterministic interleave (proxy runs A's enqueue at B's BEGIN), verified
      against a check-before-BEGIN mutant with --runxfail on a temp copy.
      Mariano chose that the forwarder (T13) stamps queue_epoch, not StoredMessage.
      Codex GREEN: pass 1 caught unbounded eviction (all victim ids + one DELETE
      per row), rewritten as a seq-ordered cursor with O(1) state + one DELETE by
      threshold (window function rejected: SQLite buffers the partition); Codex's
      claim that the >=/> mutant survived was FALSE (re-run: 10+ tests kill it),
      dedicated test added anyway; pass 2 COMMIT, no findings. Parent caught two
      README overclaims: "never deleted" (ack deletes; now "before delivery") and
      drift + full disk (repair succeeds in place; open fails only if the repair
      cannot write). 0-byte logs ahead of the threshold are evicted and counted
      (age, not size), pinned by a test. Mutants: 12 by hand, 1 equivalent
      (reject after evicting is undone by the rollback). Mariano approved each
      commit. Review assess (base 65cce68, committed-only, .atl/ excluded): medium
      (configuration_change), review_due false (under_budget), 3223 changed lines;
      boundary remains 65cce68.
- [ ] T6 SQLITE_FULL handling and emergency alert admission (purge oldest logs). (D4)
      Also decide the deferred D12 case: usage drift found at open while the disk
      is full (today: open fails with an explicit error). And make an open that
      fails because the disk is full a retryable condition (backoff plus a
      signal), never a process exit: that is where D4's "never a crash loop"
      is actually guaranteed (D4 amendment).
      [Rewritten 2026-11-27, T16 point 3, findings F81-F87:] two parts.
      (a) Bootstrap supervisor: retries the queue open and the `Forwarder`
      construction, since the open fails before a `Forwarder` exists (F81).
      (b) Runtime containment around `start()` and the loop: catch
      `Exception`, never `BaseException`; wait with `stop.wait(delay)`
      (StopSignal gains `wait`, shaped like `threading.Event`); its OWN
      backoff, not the reconnect one (D18/D19 stay untouched), with a
      positive floor, because full jitter can draw 0 and `wait(0)` repeated
      is the tight loop this exists to prevent (F82); reset after one good
      step; total and consecutive `step_failures`, last error, an unhealthy
      signal, and an escalation threshold for a persistent error such as a
      corrupt db (F83). Boundary: `start()`, clock reads, `poll`, queue reads,
      `queue_epoch`, `publish`, retry scheduling after `LinkDown`,
      `stop.is_set()`/`wait()`, and the wrapper's own logging (F84). A
      `publish` raising other than `LinkUnavailable` means acceptance unknown:
      keep the row, resend the same id, a duplicate is possible and a loss is
      not (F86).
- [ ] T7 Scheduler: strict priority plus the every-N starvation rule. (D7)
      F125: the counter advances on an actual report publish, not on selection;
      `next_batch` stays retry-stable (D17).
- [ ] T8 Byte token bucket on an injectable monotonic clock. (D2, D8)
- [ ] T9 Persistent billing-period budget, alert reserve, atomic ack accounting;
      AWS billable counter optional. (D2, D9)
- [ ] T10 Publish-rate limiter, default 90/s. NOT cuttable: it is the defense
      against the undocumented PUBACK-after-discard behavior. (D9)
- [x] T11 Backoff: exponential + full jitter, injectable RNG and monotonic clock, cap. (D18)
      Done 2026-11-27. Route: inline (2 small files). Commits: 1e2cada (RED),
      a80407e (GREEN). No clock inside: T14 turns delays into monotonic deadlines.
      6 tests; mutants killed: no exponent cap, half jitter, first_delay
      counting, empty reset, uncapped ceiling, and the old 62-clamp version.
      Codex one pass per commit: RED 2, GREEN 1.
- [x] T12 Transport port and fake broker: PUBACK, dedupe, link cuts. (D1, D16)
      Done 2026-11-27. Route: delegated writer (port, fake, 2 test files).
      Design D16 (a)-(k) decided point by point with Codex first. Commits:
      28d3075 (D16 + process), 7018c7d (RED, 51 xfail strict), 5b84e49 (GREEN).
      Evidence: 255 passed; 13 writer mutants + 5 parent mutants killed and
      reverted. Review trial, ONE Codex pass per commit: RED 15 findings,
      GREEN 3 (+2 parent). Findings F32-F57 in odd/review-findings.md;
      process changes 7-8 and the lifecycle inventory came out of this task.
- [x] T13 Forwarder happy path: priority drain, in-flight window 10, delete only
      on PUBACK. (D1, D9)
      Done 2026-11-27. Route: delegated writer. Design D17 (a)-(i), (h') with
      D2 amended to a lower bound. Commits: 7d2a69b (RED), 0bb9d69 (GREEN).
      Evidence: full suite green; 15 T13 tests (slimmed from 95 by Mariano's
      call, process change 10); mutants killed: fill while parked, one ack per
      PubAck, foreign PubAck acked, no over-fetch, LinkDown not clearing,
      ack every own PubAck. Codex one pass per commit: RED 4, GREEN 1.
      Must test that every published message carries
      message_id = (device_id, queue_epoch, seq) (D13c clarification).
- [x] T14 Forwarder retry/reconnect behavior, stable message ids. (D19)
      Done 2026-11-27. Route: delegated writer. Commits: 87916ea (RED),
      0e3ddb2 (GREEN). 7 tests; mutants killed: duplicate LinkDown resets or grows
      the backoff, deadline kept while pending, no reset on LinkUp, connect()
      raising propagates, start() connecting at once. Codex one pass per
      commit: RED 3 (D19 design included), GREEN 2 (docs only).
- [ ] T15 Disk free-space metric in the report; threshold alerts with hysteresis
      optional. (D5)
- [x] T16 Runnable simulator / demo entrypoint with structured logs and an
      in-memory counters snapshot (no logging framework, no metrics backend).
      Done 2026-11-28. Route: delegated writer (RED and GREEN), parent fixes
      inline. Commits: 7da00f9 (RED), 275ea8a (GREEN). 3 tests; trace built
      by a `RecordingTransport` over the public port plus labeled
      `scene_action` stimuli. Mutants re-run by the parent: one PUBACK clears
      both slots (priority test fails), delivery flush only at step end (cut
      test fails). Codex: pre-GREEN mutant list (process change 13, first
      use), RED 2 passes (7+4), GREEN 1 coverage pass (5, no blocker).
      RDD assess after GREEN: medium, under_budget (677 lines from d114ae7).
- [ ] T17 End-to-end acceptance and failure tests.
- [ ] T18 Optional real IoT Core adapter (depends on T2 outcome). (D0)
- [ ] T18b Theory-vs-implementation walkthrough with Mariano before the demo (user
      request 2026-11-26): every decision D0-D19, the code that implements it, the
      test that proves it, and any drift between the two. Not cuttable.
- [ ] T19 README final pass (every decision with its rejected alternative) and a
      rehearsed demo script. Includes F124: why MQTT over HTTPS, why QoS 1.
      Includes F126: why SQLite, and stream manager (D20).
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
  [Amended 2026-11-26 by D13(c): message_id = (device_id, queue_epoch, seq).
  README D1 updated in T12 GREEN.]
- D2 Two controls: token bucket (rate, protects the link, in memory) plus a
  persistent billing-period budget (volume, protects the bill). Budget limit and
  alert reserve come from config (fixed, in memory). Bytes used persist in SQLite,
  updated in the SAME transaction as the delete-on-PUBACK: atomic, no extra eMMC
  write. When the common budget is spent, only alerts may use the reserve; when the
  reserve is spent, nothing is sent until the next period. Counted bytes = payload
  + estimated protocol overhead (stated hypothesis; real billing is carrier-specific).
  [Amended 2026-11-27 by D17(h'): the budget counts bytes DELIVERED AND
  DELETED; it is a lower bound of real SIM use (resends after cuts and
  in-flight logs evicted by the producer are not counted), so the limit is
  set with margin and the README calls it a soft control.]
- D3 No-loss is a per-class contract, not global. "Accepted" (enqueue returns OK)
  is the commitment. Alerts: never dropped, reserved space. [Amended 2026-11-26 by
  D14: an accepted alert is never deleted; admission can be rejected.] Reports: never dropped
  once accepted; if there is no room, enqueue REJECTS (backpressure to the
  producer). Logs: best-effort, capped share of the queue, oldest dropped first.
  Drops are counted (logs_dropped) and reported upstream: known loss, never silent.
  Resolves the overflow-policy open decision.
- D4 Physical disk full (other processes can fill the shared eMMC before the queue
  cap): SQLITE_FULL on enqueue = rejection, never a crash loop; emergency purge of
  oldest logs to make room for an alert (counted in logs_dropped); no VACUUM
  (deleted pages are reused; VACUUM rewrites the whole db and needs free space).
  [Amended 2026-11-26, Codex targeted pass on T5a GREEN, confirmed by Mariano:
  the queue cannot guarantee that OPEN survives a full filesystem. In WAL mode,
  per the SQLite docs (not verified here), the last connection to close deletes
  -wal and -shm, so the next open must recreate them, below anything the queue
  controls. What the queue guarantees: a healthy open issues no writes of its
  own (T5a). "Never a crash loop" is guaranteed one level up, in T6: an open
  failure caused by a full disk is a retryable condition (backoff plus a
  signal), not a process exit. Tests prove the queue's part only: an authorizer
  that denies DML/DDL, and a genuine SQLITE_FULL via PRAGMA max_page_count, which
  caps the main db file but not -wal/-shm.]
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
  autoincrement, never by timestamp. [Amended 2026-11-26 by D13(c): dedupe key is
  (device_id, queue_epoch, seq).] Messages created before the wall clock is synced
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

### T5 design conversation (2026-11-26, point by point, Codex consulted on each)

Decided by Mariano before writing T5. Kept in detail so it can be re-reviewed later.

- D11 Capacity model: independent per-class caps measured in BYTES (Option A).
  Example defaults, hypotheses not measurements, set in config: alerts 1 MB,
  reports 256 MB, logs 64 MB; three separately validated positive byte limits.
  Why bytes, not rows: payloads range from a few bytes to 128 KB, so a row cap
  does not bound disk (10,000 rows = 1 MB or 1.3 GB); "how much disk can the queue
  take?" has no answer in rows; D2 already counts bytes.
  Why A, not B (one shared total with an alert floor and a log cap inside it):
  the caps sum to ~321 MB on a 64 GB eMMC, so A's wasted space is irrelevant; B
  adds interacting numbers and an open policy (evict logs to admit reports, or
  reject reports?) with no storage constraint to justify it. A's reserve for
  alerts holds by construction. Interview line: three classes, three budgets,
  three overflow behaviors (reports rejected, logs evict oldest and count, alerts
  rejected only when their own cap is exhausted; an accepted alert is never deleted).
  The sum of the caps bounds queued PAYLOAD, not the exact SQLite file size.
  Codex: recommended A independently, same reasoning.
- D12 Usage accounting: a per-class running total (table such as
  class_usage(class, bytes)), updated INSIDE the queue in the same BEGIN IMMEDIATE
  transaction as enqueue, ack and eviction: extra page writes, no extra commit or
  fsync (D6). Rebuilt once with SUM(LENGTH(payload)) at open, to self-heal drift
  from a bug or manual edit. [Amended 2026-11-26, Codex T5a GREEN pass 3, confirmed
  by Mariano: VERIFIED at open, repaired ONLY if rows are missing or differ. An
  unconditional rewrite needs WAL space, so a healthy db on a disk that filled
  later could never open again: a crash loop, against D4. Drift AND a full disk
  together (needs a bug or manual edit plus a full disk) fails open with an
  explicit error; finer handling deferred to T6. Observed under a genuine
  SQLITE_FULL (max_page_count): the repair rewrites three tiny rows in place and
  needs no new page, so it succeeded; it fails explicitly only when the repair
  itself cannot write. This removes the cause the
  queue controls; it does not make open survive a full filesystem (see the D4
  amendment).] A property test asserts total == SUM after every
  operation. Counted bytes = payload only (LENGTH(payload)): exact, stable,
  testable, same measure as the D9 128 KB ceiling; row, index, page and WAL
  overhead varies and counting it would be false precision; physical disk is D4/D5.
  Rejected: SUM per admission (scans the payloads of the class on every enqueue;
  idx_messages_class_seq does not carry the length); payload + estimated per-row
  overhead (an invented number).
  NOT via ack_hook: that single slot stays reserved for the T9 budget; usage is an
  internal invariant of the queue, updated in ack before the hook runs (parent
  caught this after first proposing the hook; Codex had not seen it).
  Not added to scope: measuring file size vs payload sum in the T16 simulator
  (offered, not confirmed).
- D13 Loss telemetry and queue identity:
  (a) Two persistent, monotonic, never-reset cumulative counters: logs_dropped
  (messages) and log_bytes_dropped (payload bytes), both updated in the same
  transaction as the eviction, and also by the D4 emergency purge for alerts.
  No extra transaction or fsync (it still adds schema and tests). The periodic
  report carries the cumulative totals; the cloud computes deltas, so a lost or
  duplicated report does not corrupt the count (a reset-on-report counter would
  lose a lost report's number). Why both: 100 small logs and one 128 KB log are
  different losses (how many vs how much). Rejected: in-memory counter (a reboot
  before the report makes the loss silent, against D3).
  (b) queue_epoch: uuid4 string generated once, when the database is created,
  in a one-row queue_meta table; reused on every open. Sent with the counters.
  When it changes (device replaced, db wiped or recreated) the cloud starts a new
  series instead of reading a negative delta or a wraparound. Not boot_id (changes
  every reboot, counters survive reboots); not device_id (survives a db
  recreation). Not SQLite application_id (32-bit db-format id) nor user_version
  (kept free for schema migrations). Cloud-side logic: README only.
  (c) AMENDS D8 and D1: dedupe key becomes (device_id, queue_epoch, seq). A
  recreated db restarts AUTOINCREMENT at 1, so dedupe on (device_id, seq) would
  make the cloud discard new messages as duplicates of old ones: silent loss.
  queue_epoch therefore travels on EVERY message, not only in the report.
  Found by the parent from Codex's boot_id/device_id argument; neither review
  stated it directly.
  Clarified 2026-11-26 (Codex T5b RED pass 1 asked for queue_epoch on
  StoredMessage; Mariano chose otherwise): "every message" means every PUBLISHED
  message. The queue exposes queue.queue_epoch (one value per database); the
  forwarder (T13) builds message_id = (device_id, queue_epoch, seq) when it
  publishes. StoredMessage stays what the row holds. Rejected: an epoch field
  on StoredMessage (the same value repeated on every row, no information).
  The risk that the forwarder forgets it is covered by a T13 test on the
  published message against the fake broker.
  Out of T5: rejected_reports / rejected_alerts counters for SQLITE_FULL (T6/T15;
  persisting them exactly while SQLite is full is itself a problem).
- D14 Alert guarantee reworded (AMENDS D3): "An accepted alert is never deleted.
  Admission of a new alert can be rejected, when its own cap (D11) is exhausted or
  the disk is still full after the D4 purge, and the rejection reaches the
  producer as an explicit error." Why: D3's "alerts never dropped" promised more
  than D4 (a shared eMMC filled by other processes) and D11 (alert cap) allow.
  The guarantee now sits on "accepted", the same boundary D3 already uses for
  reports. Proposed by Codex, confirmed by Mariano.
- D15 Batch admission is all or nothing: enqueue_batch is admitted as one atomic
  unit against its class cap (D11), in one transaction and one fsync.
  Reports: if the whole batch does not fit, it is rejected and nothing is
  written; the producer gets an explicit error and decides (retry, smaller batch,
  wait). Logs: the oldest logs ALREADY in the queue are evicted until the batch
  fits, in the same transaction, counted in the D13 counters; a log batch larger
  than the log cap on its own is rejected; messages of the incoming batch are
  never evicted to make room for the same batch. "Accepted" (D3) refers to the
  whole batch. Rejected: partial acceptance (more space used, but the producer
  must handle a mixed result and retry part of a batch; a half-written report
  batch is meaningless). Proposed by Codex, confirmed by Mariano.
  Mixed-class batches are FORBIDDEN (ValueError): every item of a batch must be
  of the same class. Found by the parent while reading enqueue_batch
  (sqlite_queue.py:88 accepts a list of (class, payload) with any mix), which the
  conversation had not covered. Why: with mixed batches D15 gets ambiguous (3
  reports that do not fit + 50 logs that would: reject the logs too?); callers
  already batch per class (D6). Rejected: allow mixed and reject the whole batch
  on any class failure (the error must name the class; fitting logs are lost
  because of the reports). Confirmed by Mariano.
- T5 design conversation CLOSED 2026-11-26: D11-D15 decided; T5 RED can start.

### T12 design conversation (2026-11-27, Codex consulted)

- D16 Transport port: non-blocking publish plus one ordered event stream.
  `publish(message)` returns at once; the forwarder calls
  `poll(timeout) -> list[PubAck | LinkDown | LinkUp]` with a bounded blocking
  wait (no busy-poll). Real adapters receive PUBACKs on their own network thread
  and only enqueue events into a thread-safe queue; they never touch SQLite.
  Proposed by the parent (option B), confirmed by Codex and Mariano. Refinements,
  all proposed by Codex (F32-F37) unless noted:
  (a) Events carry the D13(c) identity (device_id, queue_epoch, seq), never the
      MQTT packet id, which is per connection and reused. The adapter keeps a
      private packet-id -> message-id map.
  (b) PUBACKs and link changes travel in the same stream, so their relative
      order is preserved.
  (c) On LinkDown every in-flight message is uncertain, not failed: nothing is
      deleted, the same ids become eligible for resend after backoff, and
      duplicates are expected (cloud dedupe, D1, D13(c)). T14 tests ack-before-cut,
      cut-before-ack and a duplicate ack.
  (d) Every event carries a connection generation; events from an older
      generation are dropped, so a reused packet id cannot ack the wrong row.
  (e) The forwarder thread owns the queue connection (resolves the threading
      open decision). It drains the events and makes one `queue.ack(seqs)` call,
      where delete and D2 accounting share one transaction. No ack or budget
      work in a transport callback.
  (f) Correctness never depends on the MQTT persistent session: the SQLite
      queue plus the stable id is authoritative; library retransmission is only
      an optimization. Session policy: clean session (proposed by the parent),
      so the broker drops the old session on reconnect and everything is resent
      from the queue; the generation in (d) stays as cheap insurance. Library
      behaviour of clean session in paho/awscrt is from memory, NOT verified:
      check it when building the real adapter (T18).
  Rejected: (A) blocking publish that waits for its PUBACK: one message in
  flight, kills the in-flight window of 10 (D9) on a slow SIM link. (C) an
  on_puback callback that acks the queue: runs on the network thread, collides
  with sqlite3 check_same_thread and with single-writer reasoning.
  Added 2026-11-27 before T12 (found by the parent running the network
  checklist, confirmed by Mariano):
  (g) `publish()` while the link is down raises `LinkUnavailable` at once: the
      message never entered flight and stays in the queue. A drop between the
      check and the publish falls under (c). Rejected: accept silently and let
      the library buffer it (relies on the MQTT session, against (f)).
  (h) The fake broker does NOT dedupe: it records every delivery, duplicates
      included, and exposes the idempotent-consumer view of D1 (distinct
      D13(c) ids), so tests can assert both "duplicates happened" and "nothing
      lost". IoT Core not deduping QoS 1 is from memory, NOT verified.
  (i) The fake broker is fully scripted: the test decides when PUBACKs are
      delivered (it can hold them), when the link cuts and at which step.
      `poll(timeout)` on the fake never sleeps; no threads, no real clock (D8).
  Added 2026-11-27 after the T12 RED Codex pass (confirmed by Mariano):
  (j) `connect()` is on the port, non-blocking, called by the forwarder
      (proposed by Codex). Success emits `LinkUp(n+1)`; failure emits
      `LinkDown(n)` with the generation unchanged, and the forwarder treats any
      LinkDown as "back off and retry" (parent). The adapter must always end an
      attempt in one of the two events; the connect timeout is the adapter's.
      Why (parent): the exponential backoff with jitter (T11) is in scope and
      must be ours, testable with injected clock and RNG (D8); with adapter
      auto-reconnect the library's internal backoff decides instead.
      Rejected: adapter auto-reconnect (simpler, but the backoff is not ours and
      not testable); a separate ConnectFailed event (one more type, same
      forwarder reaction). Fake: a test-controlled network-available switch.
  (k) Fake semantics (writer questions, Codex recommendations, Mariano):
      no D9 quotas in the fake (forwarder owns them, T10/T13); negative poll
      timeout raises ValueError; connect() while up and cut() while down are
      no-ops with no event and no generation change (connect() is a port call
      and can race a pending LinkUp); reboot resets the generation to 0, like a
      real adapter; no max_events cap on poll (the window of 10 bounds events).

### T13 design conversation (2026-11-27, parent-defended per process change 7)

- D17 Forwarder drain before T7-T10 exist.
  (a) Scheduler seam: the forwarder asks a `Scheduler` for the next batch; T13
      ships strict priority over `select_batch`; T7 replaces it with the every-N
      rule without touching the forwarder. Proposed by the parent, confirmed by
      Mariano. Until T7 lands, logs can starve under a sustained report stream:
      the README says so. HARD dependency: the real IoT Core adapter (T18)
      must not run before the T10 rate limiter (D9: excess over 100/s is
      discarded, PUBACK-after-discard undocumented). Rejected: T7 before T13
      (delays the demo path); the forwarder calling `select_batch` directly
      (shortest now, T7 would reopen the forwarder).
  (b) In-flight exclusion in memory, inside the scheduler: the forwarder keeps
      the in-flight seqs in a set (at most the window, D9); the scheduler asks
      `select_batch(free + len(in_flight))` and drops in-flight seqs, which
      always leaves `free` new candidates when they exist. LinkDown clears the
      set (D16c); reboot loses it (correct: all pending is resent). Acks for a
      seq not in flight are ignored (queue.ack is idempotent and only counts
      deleted rows, sqlite_queue.py:431). A PubAck whose device_id or
      queue_epoch differs from the forwarder's own is counted as an anomaly and
      never acked. Proposed by the parent, confirmed by Mariano. Rejected: an
      `exclude` parameter on select_batch (changes the closed queue); an
      in-flight flag in SQLite (one extra write and fsync per publish, D6, and
      useless after reboot, D16c).
      [Amended 2026-11-27 by D17(d): exclusion is the union of in-flight and
      delete-pending, and the over-fetch counts both.]
  (c) Loop shape. `step(timeout)` is one iteration and what tests drive:
      poll; process events in stream order (PubAck collects its seq, LinkDown
      clears in-flight, LinkUp marks the link up); ONE `queue.ack(seqs)` (D6);
      then, if up, fill the free window slots through the scheduler and
      publish; LinkUnavailable stops the fill and that message is not in
      flight (D16g). `run(stop)` is a thin loop for the simulator (T16), not
      used by tests. [Amended 2026-11-27, T16 point 2: the simulator drives
      `step` directly; `run` is the production loop, its error containment is T6.] `device_id` is a constructor argument (rejected: adding it
      to the closed, validated Config for one field). T13 calls `connect()`
      once at start; reconnect with backoff after LinkDown is T14.
      [Amended 2026-11-27 by D19(b): start() schedules a jittered first attempt.]
      Failure path: if `queue.ack` raises (e.g. disk full, T6), the seqs move
      to an "acked by broker, delete pending" set, stay excluded from
      selection, and the ack is retried on the next step; a reboot loses the
      set and they are resent (duplicate, safe, D16c). Rejected: returning them
      to pending and resending (simpler, spends SIM data on delivered messages).
      Proposed by the parent, confirmed by Mariano.
      [Amended 2026-11-27 by D17(e): exact ack transitions.]
  Amendments after the Codex design check (F58-F62), confirmed by Mariano:
  (d) Selection helper in the scheduler: `select(limit, classes, exclude)`
      calls `select_batch(limit + len(exclude), classes)` and drops excluded
      seqs; `exclude = in_flight | delete_pending`. Correct for the same reason
      as (b): at most len(exclude) of the prefix are excluded. T7 uses it for
      the every-N log: `select(1, {LOG}, exclude)`, so an in-flight oldest log
      cannot hide the next one (D7). Found: the parent (union, F58) and Codex
      (T7 case, F59).
  (e) Ack transitions per step: attempt = delete_pending | valid new PubAck
      seqs. Success: remove attempt from in_flight and delete_pending.
      Failure: delete_pending |= attempt; in_flight -= attempt. (Codex, F61.)
  (f) Forwarder state lifecycle (one test per cell; Codex F60, the parent had
      not applied its own lifecycle inventory):
      | state            | LinkDown | LinkUp  | reboot            | ack failure   |
      | in_flight        | cleared  | -       | lost              | minus attempt |
      | delete_pending   | kept     | kept    | lost (resent)     | plus attempt  |
      | link_up          | false    | true    | false             | -             |
      | generation seen  | -        | updated | lost              | -             |
      | anomaly counter  | kept     | kept    | lost (in memory)  | kept          |
  (g) Bounded poll: callers of `step(timeout)` (T14, T16) pass the minimum of
      the next deadline and a tick, so backoff expiry and shutdown are not
      delayed. (Codex, F62.)
  Found by the parent's final composition pass (process change 9), before
  Codex, confirmed by Mariano:
  (h) An in-flight log can be evicted by the producer's own connection (D15
      log cap). Its PUBACK then acks nothing: the log reached the cloud but is
      counted in logs_dropped, and its SIM bytes are never charged to the D2
      budget. Accepted and documented: logs are best-effort, the drop counter
      is an upper bound, and the budget undercount is bounded by the in-flight
      logs evicted (at most the window, D9). Rejected: the forwarder charging
      the budget for vanished rows (breaks D2's atomic accounting); eviction
      skipping in-flight seqs (needs state shared across connections).
      [Corrected 2026-11-27 by D17(h'): "bounded by the window" is FALSE over
      time (Codex, F63): repeated evictions grow the undercount without limit.]
  (h') Amends D2 (Mariano, 2026-11-27): the D2 budget measures bytes delivered
      and deleted, a LOWER BOUND of real SIM use. Not counted: resends after
      cuts (found by the parent, F64: each resend spends SIM, D2 counts once)
      and in-flight logs evicted by the producer (D17h). The limit is
      configured with margin; the README calls it a soft control and names
      the upgrade path. Rejected: (A) count at publish time (faithful, but one
      write and fsync per publish, against D6, the reason D2 counts at ack;
      upgrade path with batched accounting); (B) ack takes the forwarder's
      known sizes and charges vanished rows in the same transaction (fixes
      eviction, not resends, and reopens the closed queue).
  (i) While delete_pending is non-empty the forwarder does not fill the
      window: under a persistent ack failure (disk full, D4/T6) sending more
      only grows the set and the selection over-fetch. This bounds
      delete_pending by the window.
- T13 design conversation CLOSED 2026-11-27: D17 (a)-(i). T13 RED can start.

### T11/T14 design conversation (2026-11-27)

- D18 Backoff (T11) is its own task, before T14 (confirmed by Mariano).
  (a) A pure domain object, no I/O and no clock: `Backoff(rng, base_s=1.0,
      cap_s=300.0)`. `next_delay()` returns a FULL-jitter delay, uniform in
      [0, min(cap, base * 2**attempt)], then counts the attempt; `reset()` after
      a successful connect starts over. The caller (T14) turns delays into
      deadlines on the monotonic clock (D8). Parameters are constructor
      arguments, not Config (same reason as D17c; T16 wires them). The attempt
      exponent is capped so a long outage never overflows.
  (b) Jitter on the FIRST connect after start too: `first_delay()` is uniform in
      [0, base] and does NOT count as a failed attempt (Codex, F70). Why
      (parent, from the reboot checklist item): after a power cut in the field
      several robots restart together; with an immediate first attempt they
      all reconnect at the same instant (thundering herd); jitter spreads
      them. Cost: up to `base` seconds at boot. T14 contract: `first_delay()`
      once at start, `next_delay()` after each LinkDown, `reset()` on LinkUp.
  Rejected: folding T11 into T14 (one commit less, two decisions in one diff);
  equal or decorrelated jitter (full jitter spreads a synchronized fleet the
  most and is the simplest to explain; upgrade path in the README).

- D19 Forwarder reconnect (T14), proposed by the parent with the literal
  checklist, confirmed by Mariano 2026-11-27.
  (a) New port `MonotonicClock.monotonic() -> float` (production:
      time.monotonic; tests: a fake advanced by hand). T8 will reuse it (D8).
  (b) `start()` schedules the first attempt at now + `first_delay()` (D18b)
      instead of connecting at once. LinkUp: link up, `backoff.reset()`, no
      deadline. LinkDown: in-flight cleared (D16c), deadline = now +
      `next_delay()`. Each step: if the link is down, no attempt is pending and
      the deadline has passed, call `connect()` and mark the attempt pending.
      `poll` waits at most until the next deadline (D17g).
  (c) Only a transition counts as a failure: a LinkDown grows the backoff only
      when the link was up or an attempt was pending; a duplicate LinkDown
      does not double it.
  (d) If `connect()` raises (an adapter bug), it is treated as a failed
      attempt: next_delay() is scheduled and step does not raise. Rejected:
      propagating it (with a broken adapter the loop becomes a retry burst).
  (e) Calling `connect()` CLEARS the deadline: while an attempt is pending
      there is no deadline, so `poll` waits the caller's full tick instead of
      busy-spinning with timeout 0 until the adapter answers (Codex, F75).
  Composition: AMENDS D17(c) "connect once at start" by (b). D17(f) gains two
  fields: attempt_pending (connect(): true; LinkDown: false; LinkUp: false;
  reboot: lost; ack failure: unchanged) and deadline (connect(): cleared;
  LinkDown that is a transition: set; duplicate LinkDown: kept as is; LinkUp:
  none; reboot: lost, start() re-jitters; ack failure: unchanged). [Corrected
  2026-11-27, F75/F77: the first version said "LinkDown: set" with no
  condition, contradicting (c).] D2: reconnects spend SIM (MQTT CONNECT plus
  the TLS handshake, KB not bytes) that D2 does not count; consistent with the
  lower bound of D17(h'). The cap bounds the attempt RATE on average (full jitter
  can draw 0, so the mean wait at the ceiling is about half the cap; corrected
  by the T14 GREEN writer, F78), not the total: over a long outage the
  uncounted traffic grows linearly with time (Codex, F76). README line.

## T16 design conversation (2026-11-27)

Point by point with Mariano; Codex on point 3. Process change 11 (mandatory
pre-proposal form) from point 4 on.

- Point 1, what the demo shows: two scenes. (a) a link cut mid-batch: of a
  3-message batch, message 1 reaches the broker and loses its PUBACK in the
  cut, messages 2 and 3 are lost on the wire (`hold_deliveries`,
  `release_deliveries(1)`, `cut`; no fake-broker change). The device cannot
  tell them apart, none had a PUBACK, so it resends all three with the same
  ids: the broker sees message 1 twice (it records the duplicate; the
  idempotent consumer absorbs it, D16h) and 2 and 3 once.
  That is why at-least-once needs dedupe (D1). (b) an alert overtaking logs
  with a loaded queue. More scenes may be added later. [Amended at point 4
  to "batch in flight" on a wrong premise (F90, F100): the parent said
  mid-batch was not showable; `_fill` does publish a whole batch in one
  `step`, but the fake's wire controls split it on the broker side. Reverted
  the same day.]
- Point 2, how it is driven: a deterministic scene script
  (`python -m edge_store_forward.demo cut|priority`), simulated monotonic
  clock, seeded jitter, one structured log line per event in simulated time,
  a counters snapshot at the end of each scene. Scenes call `step()` directly.
  Scenes are short and bounded, so the fake broker's history stays bounded;
  no run-forever mode. The TUI (T20) stays optional on top of the same
  scenes. Cost accepted: it looks recorded, not live; the clock is a port
  (D8), so production plugs in the real monotonic clock with the same
  forwarder code.
- Point 3, the `run()` wrapper: out of T16 (the demo never calls `run`),
  into T6, rewritten there with F81-F87. Crash claim, narrowed (F85): a
  process crash does not lose accepted, still-queued alerts or reports;
  unacked or uncertain rows resend with the same id; logs keep their
  best-effort contract; assumes committed SQLite transactions and an intact
  database and filesystem. `ack_failures` and `foreign_pubacks` are
  process-lifetime counters, labeled so in the snapshot; `step_failures`
  gets the same label once T6 builds it (F87).
- D18 improvement noted in the README, not built (PoC): a floor under the
  reconnect delay, `floor_s + uniform(0, ceiling)`, never `max(floor_s, ...)`.
- Point 4, the counters snapshot: built by the demo from existing getters, no
  new domain counters, one structured line in five groups:
  `persistent_queue` (`logs_dropped`, `log_bytes_dropped`, `queue_epoch` as
  identity, `queued_payload_bytes` and `queued_messages` per class),
  `configured_limits` (`payload_cap_bytes` per class from Config),
  `process_counters` (`ack_failures`, `foreign_pubacks`), `process_state`
  (`generation`, in-flight and delete-pending counts),
  `fake_broker_observation` (this broker instance, not device telemetry:
  deliveries, unique ids, `duplicate_deliveries`, `stale_pubacks_dropped`).
  Payload bytes are not file size nor a disk metric (T15). Not shown because
  not built: SIM budget (T9), publish rate (T10), disk metric (T15),
  `step_failures` (T6). The snapshot summarizes; the proof is in the log
  lines, which print class and the full message id (resend of the same id on
  a new generation; the alert delivered before the remaining queued logs,
  through the next free window slot, never preempting what is in flight). Determinism claim: same logical trace and
  counts every run except `queue_epoch` and anything containing it; the
  demo injects a deterministic `DeviceClock` (enqueue stamps wall time,
  `clock_synced`, boot id) and prints no temp paths or real timestamps.
  A read that raises ends the demo, accepted for a demo. Codex: F88-F93.
- Point 5, `clock_synced`: the demo's deterministic `DeviceClock` (point 4)
  is the answer for T16: `wall_time` = fixed base + simulated time,
  `clock_synced=True` always (the scenes are about delivery, not time; False
  would invite the cloud-side correction, which does not exist), fixed
  `boot_id` (a future reboot scene must change it), `boottime_ns` from the
  same simulated source. With a fake wall clock a future T9 billing period
  would not advance. The real source is NOT built: a production upgrade, as
  D8 already says for device-side correction. README names the candidates:
  the kernel (`adjtimex`), systemd `NTPSynchronized` (hypothesis, not
  verified: that it derives from the kernel's STA_UNSYNC flag), GNSS.
  Question for Matt: does the robot have GNSS as its time source?
- Whole-set pass (process change 9), then Codex (F94-F99), all accepted:
  - Scene (a) test asserts with the FULL message id
    `(device_id, queue_epoch, seq)`, not just the seq (F94): message 1
    delivered twice on two generations, messages 2 and 3 once, on the second
    generation only; the consumer view has each id once.
  - Each reconnect log line prints the drawn delay and its ceiling, read
    through a recording seeded `Uniform` that records the bounds and the
    draw; never a second draw for logging, it would change behavior (F98).
    Jitter shown honestly; the seed is not chosen to hide a near-0 draw.
  - Scene (b) choreography: window W=2, at least three logs queued, PUBACKs
    held so both slots fill with logs, then enqueue the alert, release
    exactly one PUBACK, assert the alert is delivered before the third log
    (F97). Claim only strict priority: D7 every-N is T7, not built (F95).
  - Wording: "next free slot", never "first" or "preempts" (F96).
  - D15 governs enqueue batches only; a forwarder fill may mix classes
    (`select_batch(classes=None)`) (F99).
  - Tests (TDD on, process change 10): one per scene asserting its point,
    one determinism test comparing structured traces after normalizing
    every `queue_epoch` occurrence. The demo is an entrypoint/adapter, not
    domain. One simulated object implements both clock ports.
  - Out of T16 (gold-plating for Monday): T6 containment, T7 every-N, the
    TUI, a run-forever mode, more scenes.

## T18b walkthrough (2026-11-30)

- D20 SQLite as the on-device queue store (recorded 2026-11-30, F126: it was a
  premise from the 2026-11-24 scope, never a decision with alternatives).
  Needs it serves: one atomic commit across admission, eviction, usage (D12)
  and loss counters (D13); durability through power loss (WAL +
  synchronous=FULL, D6); selection by class then seq (index on (class, seq));
  out-of-order deletes, since PUBACKs arrive in any order (D16, D17). SQLite
  gives all four out of the box, ships in the Python stdlib (no native
  dependency on the Jetson) and is one file.
  Rejected: flat files or an append-only log (fits one FIFO; priorities and
  mid-queue deletes mean re-implementing transactions, fsync ordering,
  compaction and indexes); an embedded KV store such as LevelDB, RocksDB or
  LMDB (a native dependency, and the priority index and atomic counters are
  hand-built); a broker on the device such as Mosquitto with persistence (that
  persists the MQTT session, not per-class policy).
  AWS IoT Greengrass stream manager, verified 2026-11-30 against
  docs.aws.amazon.com/greengrass/v2/developerguide/ (manage-data-streams,
  work-with-streams, stream-manager-component): overflow is per stream
  (`StrategyOnFull`: `RejectNewData` or `OverwriteOldestData`, `max_size`
  default 256 MB); streams have an export priority, but no per-message
  priority and no reserve shared across streams is documented; persistence is
  File or Memory with `flush_on_write` default false, and the pages state no
  fsync or power-loss guarantee; documented export destinations are Kinesis
  Data Streams, IoT SiteWise and S3 (IoT Analytics discontinued, HTTP for
  testing only), not MQTT to IoT Core topics; it runs as a Greengrass
  component and needs the Stream Manager SDK and about 70 MB RAM. Why not
  here: our contract is per class (alert reserve, reports rejected, logs
  evicted and counted, SIM budget) and the path is MQTT to IoT Core. When yes:
  the fleet already runs Greengrass, the data goes to Kinesis, SiteWise or S3,
  and a per-stream size plus reject-or-overwrite policy is enough.
  Costs accepted: a single writer (fine, one forwarder thread owns SQLite,
  D16); a fsync per commit (batches, D6); the file does not shrink (no VACUUM,
  D4); a disk filled by others (D4, T6).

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
- (`clock_synced` source resolved at T16 point 5: fake in the demo, real source a
  production upgrade, GNSS a question for Matt.)
- (Threading resolved by D16(e): the forwarder thread owns the queue connection.)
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
- 2026-11-27: pace decided: forwarder over the fake broker (T12-T14) and the
  simulator (T16) before T6. Review trial: one Codex pass per commit. T12 done.
- 2026-11-27: T13 done (forwarder, D17; D2 now a lower bound). Tests slimmed to
  central use cases (process change 10).

## Next step

T1-T5b, T11-T14 and T16 done and pushed (last code 275ea8a). Demo Mon
2026-11-30 15:00. Run: `PYTHONPATH=src python3 -m edge_store_forward.demo cut|priority`.
Next: T18b theory-vs-implementation walkthrough with Mariano (not cuttable).
T18 real IoT Core adapter cut-off Sun 2026-11-29 12:00 and never before T10.
T6 (rewritten with F81-F87) and the rest as time allows. Process change 13:
Codex lists mutants before each RED/GREEN.
