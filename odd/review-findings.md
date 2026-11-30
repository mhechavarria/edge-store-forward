# Review findings log

Evidence of what pre-commit reviews caught during this feature, why the
author side (writer + orchestrator) missed it, and the process change meant to
catch it earlier. Companion to `odd/tasks/edge-store-forward.md`.

Scope: session of 2026-11-26, tasks T4, T5 design, T5a, T5b. Every finding was
resolved before its commit unless marked REJECTED.

Roles: **writer** = the delegated implementation agent; **parent** = the
orchestrating agent; **Codex** = the read-only pre-commit reviewer;
**Mariano** = the author, who approves every commit.

## Catalog

Categories:
- **A** Cross-decision conflict: the change violates a decision outside the
  task's own list.
- **B** Non-discriminating test: the test passes with the right code and also
  with a plausible wrong one.
- **C** Device condition ignored: full disk, previous schema, concurrency,
  scale, power loss.
- **D** Doc or README claim not backed by code or by the decisions doc.
- **E** Spec gap: a case no decision covered.
- **F** Author-side reporting or reasoning error.
- **G** Reviewer false positive (REJECTED).

| ID | Task / pass | Finding | Cat | Found by | Fix | Commit |
|---|---|---|---|---|---|---|
| F01 | T4 RED, Codex 1 | `select_batch(limit)` cannot give T7 the oldest log under a sustained report backlog (D7) | A | Codex | `classes` filter + backlog test | 8547f30 |
| F02 | T4 RED, Codex 1 | `ack(Iterable)` only tested with lists; a double-iterating implementation passes | B | Codex | one-shot generator test | 8547f30 |
| F03 | T4 GREEN, Codex 1 | README D2: hook "costs no extra write to the disk" (it writes WAL pages) | D | Codex | "no separate transaction, no extra commit or fsync" | 1890891 |
| F04 | T4 GREEN, Codex 1 | README D6 claimed per-class batching is enforced; it was caller policy | D | Codex | reworded to what the code provides | 1890891 |
| F05 | T4 GREEN, parent | README D9 "Rejected" alternative invented, not in the decisions doc | D | parent | replaced with the doc's real one (no 512 KB/s control) | 1890891 |
| F06 | T4 GREEN, Codex 2 | mutant `except BaseException` -> `except Exception` survived | B | Codex | hook raising a direct BaseException subclass | 1890891 |
| F07 | T4 GREEN, Codex 2 | mutant "empty ack opens an empty transaction" survived | B | Codex | trace test: no BEGIN/COMMIT | 1890891 |
| F08 | T4 close, parent | odd doc "Next step" stale since before T1 | D | parent | rewritten | 1b53226 |
| F09 | T5 design, Codex | D3 "alerts never dropped" promises more than D4 (shared disk) allows | A | Codex | D14: an accepted alert is never deleted; admission can be rejected | ecf8ae5 |
| F10 | T5 design, parent | dedupe on `(device_id, seq)` silently drops new messages after a db recreation (AUTOINCREMENT restarts) | A | parent | D13(c): `(device_id, queue_epoch, seq)` | ecf8ae5 |
| F11 | T5 design, parent | `enqueue_batch` accepts mixed classes; D15 ambiguous for them | E | parent (reading code) | mixed batches forbidden | ecf8ae5 |
| F12 | T5 design, parent | parent proposed updating usage through `ack_hook` (would take T9's only slot) | F | parent (self) | usage updated inside `ack`, hook left for T9 | ecf8ae5 |
| F13 | T5a RED, Codex 1 | an existing test used a mixed batch, contradicting the new D15 | A | Codex | single-class batch | 09563cf |
| F14 | T5a RED, Codex 1 | no test that usage rolls back on a mid-batch enqueue failure | B | Codex | test added | 09563cf |
| F15 | T5a RED, Codex 2 | oversize payload only tested in last position | B | Codex | parametrized first/last | 09563cf |
| F16 | T5a RED, Codex 2 | duplicate seq in ack could decrement usage twice | B | Codex | `ack([s, s])` test | 09563cf |
| F17 | T5a RED, Codex 2 | mixed-class rejection only tested for ALERT/LOG | B | Codex | all 6 ordered pairs | 09563cf |
| F18 | T5a RED, Codex 2 | xfail could hide another NotImplementedError | G | Codex | REJECTED: markers are removed in the GREEN commit; only `usage()` was a stub | - |
| F19 | T5a GREEN, writer | mutants "usage after COMMIT" and "mixed check on first two items" survived | B | writer (own mutation run) | three tests | e179134 |
| F20 | T5a GREEN, Codex 2 | upgrade from a T4-schema db (no `class_usage`) untested | C | Codex | migration test | e179134 |
| F21 | T5a GREEN, Codex 2 | open-time rebuild cost (scan, write lock) undocumented | D | Codex | noted, then in README D12 | de9874e |
| F22 | T5a GREEN, Codex 3 | unconditional usage rewrite at open: a healthy db on a later-full disk can never open, a crash loop against D4. **Passes 1 and 2 had not seen it** | C+A | Codex | verify at open, repair only if inconsistent | e179134 |
| F23 | T5a GREEN, Codex targeted | the F22 fix was proven only against an authorizer, not a real SQLITE_FULL; WAL/SHM writes sit below the queue | C | Codex | `max_page_count` test; D4 amended (open on a full filesystem moves to T6) | e179134, 03c8e0b |
| F24 | T5a GREEN, Codex targeted | T5b note in the odd doc stale after F22 | D | Codex | reworded | 03c8e0b |
| F25 | T5b RED, Codex 1 | cap check read usage before BEGIN IMMEDIATE (TOCTOU) | C | Codex (parent suspected it) | check inside the transaction | 1c1481f |
| F26 | T5b RED, Codex 1 | `queue_epoch` not on `StoredMessage` | - | Codex | design decision by Mariano: the forwarder stamps it (T13) | 5e87e6a |
| F27 | T5b RED, Codex 2 | the two-connection regression test ran sequentially, so it did not prove F25 | B | Codex | deterministic interleave proxy, verified against the mutant | 1c1481f |
| F28 | T5b GREEN, Codex 1 | eviction kept every victim id and ran one DELETE per row: unbounded memory and transaction | C | Codex | seq-ordered cursor, O(1) state, one DELETE by threshold | de9874e |
| F29 | T5b GREEN, Codex 1 | claimed the `>=` / `>` mutant survives | G+F | Codex | REJECTED: re-run killed it in 10+ tests. The writer's report had also cited the wrong catching test | de9874e |
| F30 | T5b GREEN, parent | README: accepted alert/report "never deleted" (ack deletes it on PUBACK) | D | parent | "never deleted before delivery (D1)" | de9874e |
| F31 | T5b GREEN, parent | README: drift + full disk "fails open"; observed: the repair succeeds in place | D | parent | reworded to the observed behavior | de9874e |
| F32 | T12 design, Codex 1 | transport port would report the MQTT packet id (per connection, reused) instead of the D13(c) identity | A | Codex | port carries `(device_id, queue_epoch, seq)`; adapter keeps a private packet-id map | pending D16 |
| F33 | T12 design, Codex 1 | `poll_acks()` alone loses the relative order of PUBACKs and link cuts; busy-poll implied | C | Codex | one ordered event stream `poll(timeout) -> [PubAck, LinkDown, LinkUp]`, bounded wait | pending D16 |
| F34 | T12 design, Codex 1 | in-flight messages on a link cut had no defined state | C | Codex | uncertain, not failed: nothing deleted, same ids eligible for resend; T14 tests ack-before-cut, cut-before-ack, duplicate ack | pending D16 |
| F35 | T12 design, Codex 1 | a late PUBACK from a previous connection could ack the wrong row through packet-id reuse | C | Codex | connection generation on every event; stale events dropped | pending D16 |
| F36 | T12 design, Codex 1 | where ack accounting runs was unstated; a transport callback would touch SQLite and D2 off the owner thread | A | Codex | drain events on the forwarder thread, one `queue.ack(seqs)` (D2 in the same transaction) | pending D16 |
| F37 | T12 design, Codex 1 | correctness could silently depend on the MQTT persistent session | C | Codex | SQLite queue plus stable id is authoritative; session policy chosen and tested | pending D16 |
| F38 | T12 RED, Codex 1 | `StoredMessage` docstring still called `seq` the dedupe id (stale since T5b) | A | Codex | docstring points to `MessageId` (D13c) | 7018c7d |
| F39 | T12 RED, Codex 1 | release_deliveries test never asserted the PUBACK after delivery | B | Codex | asserts PubAck events | 7018c7d |
| F40 | T12 RED, Codex 1 | release_deliveries count boundaries 0 / exact / over untested | B | Codex | parametrized 0-4 over 3 | 7018c7d |
| F41 | T12 RED, Codex 1 | mutant: stale held PUBACKs do not consume the release count | B | Codex | dedicated test | 7018c7d |
| F42 | T12 RED, Codex 1 | mutant: reboot keeps traffic held on the wire | B | Codex | dedicated test | 7018c7d |
| F43 | T12 RED, Codex 1 | no-sleep poll test blind to Condition.wait / Event.wait | B | Codex | patches sleep, waits, Thread.start, Queue.get, select | 7018c7d |
| F44 | T12 RED, Codex 1 | 28 of 34 RED tests failed in the shared connect() fixture, not the targeted step | B | Codex | helper called in the test body | 7018c7d |
| F45 | T12 RED, Codex 1 | no scriptable out-of-order PUBACKs | C | Codex | `release_puback(message_id)` | 7018c7d |
| F46 | T12 RED, Codex 1 | no partial mid-batch delivery then cut | C | Codex | dedicated test | 7018c7d |
| F47 | T12 RED, Codex 1 | no cut after the ack is polled but before queue.ack | C | Codex | port-level test; T14 resends | 7018c7d |
| F48 | T12 RED, Codex 1 | connect() missing from the port; reconnect owner undecided | E | Codex | D16(j), connect-failure tests | 7018c7d |
| F49 | T12 RED, Codex 1 | poll docstring: stale-PubAck rule imprecise | D | Codex | "never after a newer LinkUp" | 7018c7d |
| F50 | T12 RED, Codex 1 | port docstring invented topic derivation from device_id | D | Codex | marked undecided, T18 | 7018c7d |
| F51 | T12 RED, Codex 1 | fake docstring: generation kept on reboot vs real adapter reset | D | Codex | D16(k): reset to 0 | 7018c7d |
| F52 | T12 RED, Codex 1 | volume test claimed to prove non-quadratic behavior | D | Codex | "not a performance claim" | 7018c7d |
| F53 | T12 GREEN, Codex 1 | `reboot()` kept the hold flags with no way to turn them off: a hold before a reboot holds every later publish (distorts T14) | C | Codex | flags kept on purpose (environment, not device) + `resume_deliveries` / `resume_pubacks`, tests | 5b84e49 |
| F54 | T12 GREEN, Codex 1 | 3 lifecycle mutants survived: reboot resets hold flags / network switch / stale counter | B | Codex | one test per field (lifecycle inventory), each mutant re-run and killed | 5b84e49 |
| F55 | T12 GREEN, Codex 1 | README said the forwarder "talks" / "calls" `connect()`; no forwarder exists | D | Codex | future tense | 5b84e49 |
| F56 | T12 GREEN, parent | the parent SAW the hold flags survive reboot while reading the diff, judged it fine, and did not raise it or ask for a test | F | parent (self) | process change 8 | 5b84e49 |
| F57 | T12 GREEN, parent | README cited line numbers of the private, moving decisions doc; no other section does | D | parent | references removed | 5b84e49 |
| F58 | T13 design, parent | D17(c) added a delete-pending set after (b) was closed; (b)'s over-fetch did not count it. Seen by the parent while writing the Codex prompt, after presenting | A | parent | D17(d) union exclusion | 7d2a69b |
| F59 | T13 design, Codex | T7's `select_batch(1, {LOG})` under exclusion returns no log when the oldest is in flight: breaks D7 | A | Codex | D17(d) `select(1, {LOG}, exclude)` | 7d2a69b |
| F60 | T13 design, Codex | no lifecycle table for the forwarder's own state; the parent had not applied the inventory it wrote an hour earlier | C+F | Codex | D17(f) table | 7d2a69b |
| F61 | T13 design, Codex | ack-failure merge and removal order unspecified | E | Codex | D17(e) | 7d2a69b |
| F62 | T13 design, Codex | poll must be bounded by the next deadline for T14 backoff and T16 shutdown | E | Codex | D17(g) | 7d2a69b |
| F63 | T13 RED, Codex 1 | D17(h) "undercount bounded by the window" is false over time: repeated evictions grow it without limit, against D2 | A | Codex | D17(h') amends D2: lower bound, soft control | 7d2a69b |
| F64 | T13 RED, parent | resends after cuts are never counted by D2 either (counted once at delete) | A | parent | D17(h') | 7d2a69b |
| F65 | T13 RED, Codex 1 | 5 tests pass with a do-nothing GREEN (`[]` / `None`) | B | Codex | removed in the slimming | 7d2a69b |
| F66 | T13 RED, Codex 1 | duplicated adjacent docstring in test_forwarder.py | D | Codex | removed | 7d2a69b |
| F67 | T13 RED, Mariano | test suite inflated to 78 tests / ~1300 lines: the process asked for one test per checklist cell; "tests are not the goal" | F | Mariano | slimmed to the central use cases plus decision-telling edge cases; process change 10 | 7d2a69b |
| F68 | T13 GREEN, Codex 1 | `[LinkDown, PubAck]` half of the event-order rule unpinned: "ack every own PubAck" passed all 14 tests | B | Codex | one test; the mutant now dies only on it | 0bb9d69 |
| F69 | T13 GREEN, parent | `_ack` swallowed every Exception with no signal (D4 asks for one) | C | parent (process change 8) | `ack_failures` counter, asserted in the existing ack-failure test | 0bb9d69 |
| F70 | T11 RED, Codex 1 | whether `first_delay()` counts as an attempt was undecided; "first_delay calls next_delay" passed all 5 tests | E+B | Codex | D18b: it does not count; folded into the existing first-delay test | 1e2cada |
| F71 | T11 RED, Codex 1 | docstring and test said the fleet "does not reconnect at the same instant"; jitter only spreads it | D | Codex | reworded | 1e2cada |
| F72 | T11 RED, parent | the parent wrote T11 inline and skipped its own absolute-word grep (process change 5) before Codex | F | parent | grep runs before every Codex pass, inline work included | 1e2cada |
| F73 | T11 GREEN, Codex 1 | exponent clamp at 62 freezes the ceiling below the cap for a tiny base (1e-300); README claimed "stays at cap" | B+D | Codex | ceiling kept and doubled, capped (no magic number); base validated; test extended, old implementation now fails it | a80407e |
| F74 | T11 GREEN, parent | the parent had flagged the 62 as a magic number (process change 8) but kept it with a "sane base" justification instead of removing it | F | parent | same fix | a80407e |
| F75 | T14 RED, Codex 1 | D19 never said connect() clears the expired deadline: a pending attempt would make poll busy-spin at timeout 0 | E+C | Codex | D19(e) + one test with an unanswered connect | 87916ea |
| F76 | T14 RED, Codex 1 | D19's D2 note said reconnect SIM spend is "bounded by the cap"; the cap bounds the rate, not the total | D | Codex | reworded: grows linearly over a long outage | 87916ea |
| F77 | T14 RED, parent | the parent's own lifecycle table said "LinkDown: set" unconditionally, contradicting its rule (c) two lines up; process change 9 run, composition missed inside one decision | A+F | Codex (parent's miss) | table conditioned | 87916ea |
| F78 | T14 GREEN, writer | the parent's F76 fix claimed "at most one attempt per cap seconds"; full jitter can draw 0, so only the average is bounded | D | writer | reworded in D19 and the README | 0e3ddb2 |
| F79 | T14 GREEN, Codex 1 | README "paced retry, not a burst": full jitter can draw 0 | D | Codex | reworded | 0e3ddb2 |
| F80 | T14 GREEN, Codex 1 | README "each reconnect is CONNECT plus TLS, kilobytes": not backed, a failed attempt may send nothing | D | Codex | reworded: cost depends on the adapter, not modeled | 0e3ddb2 |
| F81 | T16 design point 3, Codex 1 | the parent's `run()` wrapper cannot cover D4's real case: the queue open fails before the `Forwarder` exists (it receives a built queue); T6 needs a bootstrap supervisor plus runtime containment | A+C | Codex | T6 rewritten in two parts (pending) | - |
| F82 | T16 design point 3, Codex 1 | the parent proposed a full-jitter step-error backoff: `stop.wait(0)` can repeat, the tight loop the wrapper exists to prevent; the worst-draw question had been applied to the README an hour earlier, not to the parent's own proposal | E+F | Codex (parent's miss) | positive floor on the step-error backoff only (pending, T6) | - |
| F83 | T16 design point 3, Codex 1 | step-error backoff had no reset and catching forever hides a persistent error (corrupt db): no consecutive count, no unhealthy signal, no escalation | E | Codex | reset after a good step, total and consecutive counts, unhealthy signal, escalation threshold (pending, T6) | - |
| F84 | T16 design point 3, Codex 1 | the parent's table of uncaught paths in `step` was selective: missed `start()`, clock reads, `stop.is_set()`/`wait()`, `_schedule_retry` after `LinkDown`, and the wrapper's own logging; process change 9 (literal checklist) not run | F | Codex (parent's miss) | full boundary listed for T6 | - |
| F85 | T16 design point 3, Codex 1 | the parent said in chat "nothing is lost" on a crash: logs are best-effort and process counters reset; no lifecycle inventory was done (process change 8 / root cause 8) | D+F | Codex (parent's miss) | narrowed: accepted alerts and reports survive, unacked rows resend with the same id, logs keep their best-effort contract | - |
| F86 | T16 design point 3, Codex 1 | `publish` raising something other than `LinkUnavailable` has unknown acceptance: a duplicate is possible, never a loss | E | Codex | note for T6; optional fake-broker mode "accept then raise" | - |
| F87 | T16 design point 3, Codex 1 | `ack_failures`, `foreign_pubacks`, `step_failures` are process-lifetime counters and must be labeled so | D | Codex | label them in the T16 counters snapshot | - |
| F88 | T16 design point 4, Codex 1 | the parent's three lifetime labels mixed identity (`queue_epoch`), gauges (usage, in_flight), config (caps) and counters | F | Codex | five groups | - |
| F89 | T16 design point 4, Codex 1 | `usage()` is payload bytes; unlabeled next to a cap it reads as a disk metric (T15, not built) | D | Codex | `queued_payload_bytes` / `payload_cap_bytes` | - |
| F90 | T16 design point 4, Codex 1 | point 1 promised a cut "mid-batch": `_fill` publishes a whole batch in one `step`, a cut lands only between steps; point 1 was decided before process change 11 | A+F | Codex | scene renamed "cut with a batch in flight", then REVERTED: the premise was wrong (F100) | - |
| F91 | T16 design point 4, Codex 1 | aggregate counts do not prove either scene (which ids resent, alert order) | E | Codex | log lines carry class and seq | - |
| F92 | T16 design point 4, Codex 1 | the fake broker's numbers survive its `reboot()` but not a new instance | D | Codex | label as this broker instance | - |
| F93 | T16 design point 4, Codex 1 | determinism: enqueue stamps from a separate `DeviceClock` (wall time, clock_synced, boot id), not covered by the simulated monotonic clock; the form caught the epoch but not this | C+F | Codex | inject a deterministic DeviceClock | - |
| F94 | T16 whole set, Codex 1 | scene (a) test planned on the same `seq`; the identity is the full `(device_id, queue_epoch, seq)` | B | Codex | assert the full id on two generations | - |
| F95 | T16 whole set, Codex 1 | README decision table: D7 "logs are never starved" stated as built; T7 pending, logs starve today | D | Codex | row marked "Not built yet (T7)" | - |
| F96 | T16 whole set, Codex 1 | point 4 wording "delivery order with the alert first": in-flight logs are not preempted | D | Codex | "before the remaining queued logs, next free slot" | - |
| F97 | T16 whole set, Codex 1 | scene (b) underspecified, could pass trivially | B+E | Codex | W=2, 3+ logs, held PUBACKs, release one, alert before the third log | - |
| F98 | T16 whole set, Codex 1 | the parent's "log the drawn delay and ceiling" had no seam: `Backoff` hides the ceiling | E | Codex | recording seeded `Uniform`; no second draw | - |
| F99 | T16 whole set, Codex 1 | the parent's prompt implied D15 makes forwarder batches single-class; it governs enqueue only | F | Codex | wording | - |
| F100 | T16 docs commit, parent | at point 4 the parent marked Codex's F90 "verified" after reading only the half that confirmed it (`_fill` publishes a whole batch per step); the negative half ("the fake cannot cut after N") was false: `hold_deliveries` + `release_deliveries(1)` + `cut` split a batch on the broker side; the fake's API and docstring were already in the session; Mariano decided the rename on that premise | F | parent (self), found by checking the acceptance criterion Codex flagged | scene (a) back to mid-batch with both cases; process change 12 | - |
| F101 | T16 docs commit, Codex 1 | README D18 note: "average spacing is fixed" (the ceiling grows) and "at most 3600/floor_s attempts an hour" (plus the first) overstated | D | Codex | expected delay per ceiling; rate bound stated as attempts after the first | - |
| F102 | T16 docs commit, Codex 1 | README D18 note: `max(floor_s, ...)` "synchronizes the fleet again": only the robots that drew low | D | Codex | softened | - |
| F103 | T16 docs commit, Codex 1 | acceptance criterion said mid-batch while point 1 said in flight | A | Codex | consistent again after the revert | - |
| F104 | T16 docs commit, Codex 1 | point 3 said `step_failures` is in the snapshot; point 4 said not shown | A | Codex | labeled once T6 builds it | - |
| F105 | T16 docs commit, Codex 1 | F82 categorized C; a zero draw is a missing design case | F | Codex | E+F | - |
| F106 | T16 RED, Codex 1 (parent saw it first) | cut test observes only broker deliveries: a scene that publishes only message 1 before the cut still passes, so "the device resends all three" is unproven | B | parent + Codex | device-side `publish` event; all 3 full ids published on both generations | - |
| F107 | T16 RED, Codex 1 | priority test does not assert its own setup: a scene that enqueues the third log after the alert, with FIFO, passes | B | Codex | assert 3 log enqueues before the first fill and exactly 2 deliveries before the alert enqueue | - |
| F108 | T16 RED, Codex 1 | priority test counts PUBACK releases (stimulus), not freed slots (effect): a forwarder that clears both in-flight rows on one PUBACK passes; parent had judged the test fine on two mutants of its own | B+F | Codex | a second release between the alert and the third log; one `puback_released` per id | - |
| F109 | T16 RED, Codex 1 | determinism test compares only `trace`; its docstring claims it catches a real boot id, which is constant across runs and so invisible to an A == B comparison | B+D | Codex | compare trace, consumer view and counters; pin the boot id and wall-time base directly | - |
| F110 | T16 RED, Codex 1 | `assert draws` (existence) instead of the exact count: a scene logging one of two draws, or drawing again to log, passes | B | Codex | exact counts, priority 1 and cut 2 (`first_delay` + `next_delay` on `LinkDown`) | - |
| F111 | T16 RED, Codex 1 | stub and test say "the broker's dedupe absorbs"; the fake does not dedupe (D16h), the idempotent consumer view does | A+D | Codex | "the broker records the duplicate; the consumer absorbs it" | - |
| F113 | T16 RED, Codex 2 (coverage) | second `puback_released` id unchecked; the parent had advised against pinning it as "the forwarder's business", but `release_pubacks` is FIFO in publish order, so it is deterministic (log 2) | B+F | Codex | assert the release between alert and third log names log 2 | - |
| F114 | T16 RED, Codex 2 (coverage) | priority scene could omit device-side `publish` events and pass | B | Codex | assert the alert is published before the third log | - |
| F115 | T16 RED, Codex 2 (coverage) | `boottime_ns` not tied to the simulated source (T16 point 5) | B | Codex | assert it advances by exactly the simulated seconds | - |
| F116 | T16 RED, Codex 2 (coverage) | design doc point 1 still said "dedupe absorbs it" (D16h) | D | Codex | consumer named as the absorber | - |
| F117 | T16 GREEN, parent diff read | trace order was step-granular: deliveries caused by a publish were appended after all publishes of the step (Codex pre-GREEN mutant 4, present) | B | parent | transport flushes observers after each delegated call; Codex then asked for a regression assertion (F119) | - |
| F118 | T16 GREEN, parent diff read | wire controls (hold, release, cut) were invisible in the trace, so a reader could not see why messages 2 and 3 never arrived | E | parent | `scene_action` events, labeled as operator stimulus | - |
| F119 | T16 GREEN, Codex 1 (coverage) | F117's fix had no test: flushing only at the end of `step()` still passed | B | Codex | cut test asserts publish/delivery alternation on generation 2; mutant re-run by the parent: fails as expected | - |
| F120 | T16 GREEN, Codex 1 (coverage) | injected `broker` accepted a used one: trace and counters/consumer view would disagree | E | Codex | `run_scene` refuses a used broker (public getters); Codex's "mutant 14" framing rejected: the injection port was a decided design, not a domain hook | - |
| F121 | T16 GREEN, Codex 1 (coverage) | "queue_epoch is the only value that differs" false with a reused workdir (DB reopened, seqs advance) | D+E | Codex | `run_scene` refuses a workdir that already holds the DB; claim reworded | - |
| F122 | T16 GREEN, Codex 1 (coverage) | determinism docstring claimed it catches a wrong clock injection; it pins only the class | D | Codex | docstring narrowed: injection is checked by reading | - |
| F123 | T16 GREEN, Codex 1 (coverage) | five docstring nits: "built from observation" (stimuli too), "every delegated call" (not when it raises), "one slot free" (freed on the next step), `scene_action` missing from the event list, seed "not chosen" (not provable) | D | Codex | all reworded | - |
| F124 | T18b walkthrough, Mariano question | MQTT was a premise, never a recorded decision: no D says why MQTT and not HTTPS, and D1 does not say why QoS 1 and not 0 or 2 | D+E | Mariano | T19 adds both to the README: MQTT (one persistent TLS connection, small per-message header, cloud-to-device channel for commands/Jobs, keepalive and Last Will) vs HTTPS (fits rare large uploads); QoS 1 because QoS 0 gives no PUBACK to delete on and AWS IoT Core does not support QoS 2 (docs.aws.amazon.com/iot/latest/developerguide/mqtt.html) | - |
| F125 | T18b walkthrough, parent | D7's every-N counter is state, but the `Scheduler` contract (D17) says `next_batch` is stateless so a retry returns the same messages; if the counter advanced on selection, a retried selection would count twice | A+E | parent | T7 advances the counter on an actual report publish, not on selection, and keeps `next_batch` retry-stable; a test retries a selection and checks the count | - |
| F126 | T18b walkthrough, Mariano question | SQLite was a premise from the initial scope, never a recorded decision: no D says why SQLite and not files, an embedded KV store, a device broker or the Greengrass stream manager | D+E | Mariano | D20 records the needs, the alternatives and their rejection; the stream manager facts were checked against the AWS Greengrass v2 docs the same day (per-stream `StrategyOnFull`, exports to Kinesis/SiteWise/S3, not MQTT to IoT Core); T19 adds it to the README | - |
| F112 | T16 RED, Codex 1 | parent claimed the "within a year of now" check constrains the simulated wall-clock base; it only sees numbers that reach the trace | F | Codex | kept as a leak guard; base pinned directly | - |

Totals (31 findings; F22 counts in A and C, F29 in F and G, F26 was a design
choice with no category): A 5, B 9, C 5, D 8, E 1, F 2, G 2.
By finder: Codex 23 (2 of them rejected), parent 7, writer 1.

T12 design (F32-F37, 6 findings): A 2, C 4, all by Codex on one pass. The
parent had written every one of these questions into the Codex prompt and had
not answered them in its own proposal before presenting it (root cause 7).

T12 RED (F38-F52, 15 findings, one Codex pass, first task under process
changes 1-7): A 1, B 6, C 3, D 4, E 1. The writer had answered the sweep,
the checklist and mutant naming all PASS; Codex still found 15. The fix
round was not re-reviewed by Codex (one-pass trial); the parent re-ran the
suite and read two of the new tests.

T12 GREEN (F53-F57, one Codex pass): Codex B 1, C 1, D 1; parent D 1, F 1.
The parent's own diff read had seen F53 and let it pass (F56). The first
Codex launch failed: `-m pytest` in the prompt text was parsed by the Codex
runtime as a model flag; keep command lines with `-m` out of Codex prompts.

## Root causes

1. **The brief carries only the task's decisions.** The writer got "D1, D2, D6"
   and never checked D4 or D7. Codex had the whole doc and crossed everything
   (F01, F09, F13, F22).
2. **Tests are designed to pass, not to discriminate.** Mutants were tried only
   after GREEN, and only the ones the writer thought of, which are its own blind
   spots (F02, F06, F07, F14-F17, F19, F27).
3. **Device reality is not in the functional spec.** Full disk, previous
   schema, a second connection and volume appear in the doc's Problem section,
   not in task text (F20, F22, F23, F25, F28).
4. **Docs are written from intent, not from code.** Absolute words (never,
   no, zero, always) and invented "Rejected" lines (F03-F05, F30, F31).
5. **The orchestrator relayed instead of reviewing.** The parent rarely read
   the code diff before Codex and accepted writer mutant tables unchecked (F29).
6. **Findings follow the questions.** T5a GREEN pass 1 said COMMIT; pass 3
   found the crash loop because it was asked about device conditions
   explicitly. The questions that found it were asked at review time, not at
   writing time.

7. **The checks applied to code, not to design proposals, and only to disk.**
   The parent presented a design option (T12 transport port) without running
   the constraint sweep or the device checklist on it, and the checklist had no
   network items because it grew out of queue tasks (F32-F37).
8. **State was checked by what changes, never by inventory.** The reboot item
   asked "what is lost", so the writer listed what dies and never classified
   the remaining fields; the mutant categories had no lifecycle entry, so no
   mutant targeted what must survive. The parent saw one such field and judged
   it silently (F53, F54, F56).
9. **Point-by-point design checks each point alone, and the checklist was run
   from memory, selectively.** A later point added state that invalidated a
   closed one, and nobody re-checked the composition; the parent ran only the
   checklist items that seemed relevant, to keep each presentation short,
   and those it skipped were the ones that failed (F58-F60).
10. **Known rules, applied from memory, lost to brevity.** By T16 every check
   that would have caught F82, F84 and F85 already existed (worst draw,
   literal checklist, lifecycle inventory, absolute words), but they lived as
   prose the parent recalled case by case. Under pressure to keep a reply
   short the parent filtered them, applied the worst-draw question to a README
   paragraph and not to its own proposal ten minutes later, and made an
   absolute claim in chat, where no grep runs. Knowing a rule is not a
   mechanism (F81-F85).

Reviewers are also wrong sometimes (F18, F29): a finding is a claim to verify,
not a verdict.

## Process changes (from 2026-11-27)

1. **Constraint sweep in every brief.** For every write or I/O path, the writer
   lists which decisions D0-D15 it touches and why it does not violate them.
2. **Device-conditions checklist**, answered per task: reboot and power loss,
   disk full, database from the previous schema, a second connection writing,
   large volume (memory and transaction length), failure at each step of a
   transaction. Network block (added 2026-11-27, F32-F37): link cut at each
   step (before publish, in flight, after PUBACK, before the ack commit);
   duplicate, late and out-of-order events; reconnect with state from the
   previous connection; which thread touches which resource. Lifecycle
   inventory (added 2026-11-27, F53-F56): for every stateful object, list
   EVERY field and classify it per event (reboot, reconnect, cut): dies with
   the process, or lives outside it. One test per field and event, both
   directions.
3. **Mutant-first RED.** Each new test names the wrong implementation it kills.
   Mandatory categories: position (first, middle, last), duplicates, one-shot
   iterables, boundaries (equal and +/-1), deterministic concurrent
   interleave, schema upgrade, lifecycle (each field reset when it must
   survive, or kept when it must die, on reboot / reconnect / cut).
4. **Writer self-review before handoff**, with the same questions Codex will
   get, each answered PASS or finding.
5. **Backed claims in docs.** Every README sentence cites code or a test; every
   "Rejected" cites its line in the decisions doc; the parent greps for
   absolute words before review.
6. **Parent reads the diff before Codex** and re-runs one reported mutant at
   random.

7. **Design points pass the same checks** (from 2026-11-27, F32-F37). Before
   presenting a design option to Mariano, the parent answers the constraint
   sweep and the device checklist for it and shows the option already
   defended. Codex is asked afterwards, for what neither saw.
8. **Nothing noticed is judged silently** (from 2026-11-27, F56). Whatever the
   parent notices while reading a diff goes on the findings list with a
   position, even when the position is "this is fine"; Mariano sees it.
9. **Composition and literal checklist** (from 2026-11-27, F58-F60). When a
   design point adds state or a rule, the parent asks "does this change a
   closed point?" and says so. The written checklist runs whole and literal,
   every item PASS / finding / N/A, shown to Mariano as a compact table.
   Before a design conversation closes: one pass over the whole set (state
   table + sweep D0-Dn), then Codex.
10. **The checklist feeds the reasoning, not the test count** (Mariano,
   2026-11-27, F67). Tests cover the central use cases plus the edge cases
   that tell a decision (a reader learns the why from them). The rest of the
   checklist stays as written reasoning in the decisions doc. Tests are a
   means, not the goal.
11. **Mandatory pre-proposal form** (Mariano, 2026-11-27, F81-F85). Every
   design point the parent presents opens with a filled form, never filtered
   for length: (a) sweep D0-Dn; (b) the whole device and network checklist,
   every item PASS / finding / N/A; (c) lifecycle inventory when the point
   adds or touches state; (d) composition against every closed point;
   (e) worst draw and absolute words on every sentence of the proposal, chat
   included. Then the option, already defended. Codex comes after.
12. **Reviewer findings are verified part by part** (2026-11-27, F100). Form
   item (f): a reviewer finding the parent presents as correct is split into
   its claims and each one is checked; a negative claim ("there is no X",
   "it cannot Y") is checked against the whole surface (the full API, every
   caller), never against the lines that support it. "Verified" is said only
   of the parts actually read.
13. **The adversary lists the mutants first** (Mariano, 2026-11-28, F106-F112).
   Category B recurred in T16 RED with its checklist item already in place:
   the author (writer or parent) draws mutants from what it built, so it
   misses the ones outside its own picture, including mutants of a scene
   script, which is code under test too. Adding checklist items does not fix
   an author bias. From T16 GREEN on: before a RED (or before GREEN when the
   RED is fixed), one read-only Codex pass gets only the closed design and the
   interface and answers "which wrong implementations, of the system AND of
   any scenario script, pass the obvious tests?". The writer kills that list;
   each test cites the mutants it kills. The post-write Codex pass then checks
   coverage of the list instead of discovering it. The parent's diff read is
   a written table, one row per test, one cell per mutant category (including
   "scenario does not build its precondition" and "stimulus asserted instead
   of effect"), each cell a concrete mutant or N-A with a reason.

Codex stays (2 passes by default). The goal is to move it from finding to
confirming. Trial from T12 on (Mariano, 2026-11-27): one Codex pass per
commit, relying on the shift-left changes above; revert to two if pass-1
findings in A, B or C do not drop.

## How we will measure it

Per task from T6 on, record: findings per pass, by category, and by finder.
Success = fewer A, B, C findings on Codex pass 1, and no category recurring
after its checklist item exists. If a category keeps appearing, the checklist
item is wrong or not applied: fix the item, not just the instance.

Codex findings per pass, RED and GREEN added together (rejected ones in
brackets):

| Task | Pass 1 | Pass 2 | Extra passes | Categories | Notes |
|---|---|---|---|---|---|
| T4 (baseline) | 4 | 2 | - | A, B, D | |
| T5a (baseline) | 2 | 5 [+1] | 3 | A, B, C, D | GREEN pass 1 said COMMIT; pass 3 found F22 |
| T5b (baseline) | 3 [+1] | 1 | - | B, C | one pass-1 item (F26) was a design choice |
| T12 design | 6 | - | - | A, C | design proposal, before process change 7; parent had the questions unanswered |
| T12 RED | 15 | - | - | A, B, C, D, E | one-pass trial; writer self-review said PASS on every item |
| T12 GREEN | 3 | - | - | B, C, D | parent missed 2 more (F56 seen and not raised, F57) |
| T13 design | 4 | - | - | A, C, E | the parent caught F58 itself, late; F60 is the inventory it had just written |
| T13 RED | 4 | - | - | A, B, D | before the slimming; F64 and F67 by parent and Mariano |
| T13 GREEN | 1 | - | - | B | F69 found by the parent before Codex (process change 8 working) |
| T11 RED | 2 | - | - | B, D, E | written inline by the parent; F72 = its own skipped grep |
| T11 GREEN | 1 | - | - | B, D | the parent saw it (F74) and argued it away |
| T14 RED | 3 | - | - | A, C, D, E | D19 design reviewed in the same pass |
| T14 GREEN | 2 | - | - | D | both README overclaims; implementation PASS; F78 caught by the writer |
| T16 design point 3 | 7 | - | - | A, C, D, E, F | before process change 11; three of the seven (F82, F84, F85) were existing rules not applied |
| T16 design point 4 | 6 | - | - | A, C, D, E, F | first point with the form: no blocker (point 3 had one); the form caught the epoch, missed the second clock (F93); F90 is point 1, decided before the form |
| T16 whole set | 6 | - | - | B, D, E, F | no blocker; the parent's pass found the near-0 draw and next-free-slot itself, Codex sharpened both; F95 is a pre-T16 README line |
| T16 docs commit | 5 | - | - | A, D, F | FIX-FIRST; checking one of them exposed F100, a parent error from point 4 |
| T16 RED | 7 | 4 | - | A, B, D, F | COMMIT after fixes; 2 blockers; B five times with its item in place, led to process change 13; parent saw F106 before Codex. Pass 2 = first coverage pass (process change 13): all 6 fixes confirmed, 4 should-fix, no blocker |
| T16 GREEN | 5 (+2 parent) | - | - | B, D, E | first GREEN after a pre-GREEN mutant list (process change 13): no blocker; of Codex's 14 mutants, 13 avoided, 1 (injection hook) reframed; the parent found F117/F118 before Codex, Codex added a test for F117 |
