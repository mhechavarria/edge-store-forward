# edge-store-forward

A store-and-forward telemetry agent for field devices that talk to AWS IoT Core
over MQTT on a metered, unreliable link (SIM data). The goal: buffer on the
device, survive reboots, keep urgent data ahead of bulk data, and never blow the
data budget on a backlog flush after an outage.

Status: work in progress. The goal above is the target; each capability lands
with its tests.

## Run the tests

Needs Python 3.10+ and pytest. No install step: pytest puts `src/` on the path.

```sh
python3 -m pytest
```

## Decisions & tradeoffs

Each decision is expanded here, with the alternative it rejected, as the code
that implements it lands. Index:

| # | Decision |
|---|---|
| D0 | The fake broker is the primary test target; the real IoT Core adapter is optional. |
| D1 | Delivery boundary is the MQTT QoS 1 PUBACK: a message is deleted when the broker accepts it. |
| D2 | Two controls: a token bucket for rate, and a persistent billing-period budget for volume, with a reserve for alerts. |
| D3 | No-loss is a per-class contract, and "accepted" (enqueue returned) is the commitment: an accepted alert or report is never deleted before delivery (the PUBACK, D1); admission can be rejected; logs are best-effort and every drop is counted. |
| D4 | A full disk is a rejection, never a crash loop; old logs are purged to admit an alert. Not built yet: today only the part the queue controls is in place (see the D4 note below). |
| D5 | Free disk space travels in the periodic report, with a threshold alert on the device. |
| D6 | SQLite in WAL mode with `synchronous=FULL`; writes are batched to bound fsyncs. |
| D7 | Strict priority with an every-N rule so logs are never starved. |
| D8 | Durations use the monotonic clock; the wall clock is only for dates; order comes from a sequence number. |
| D9 | AWS IoT Core quotas bound the configuration: 128 KB payload, publish rate, in-flight window. The payload ceiling is enforced at enqueue; rate and in-flight limits land in later tasks. |
| D10 | Compression is out of scope. |
| D11 | Capacity is an independent byte cap per class (alerts, reports, logs). |
| D12 | Queued bytes per class are a maintained running total, verified at open. |
| D13 | Two persistent, never-reset log-loss counters, plus a `queue_epoch` that identifies the queue. |
| D14 | An accepted alert is never deleted before delivery (the PUBACK, D1); admission of a new alert can be rejected. |
| D15 | A batch is admitted all or nothing, and a batch holds a single class. |
| D16 | The transport is a port: non-blocking `publish`, `connect`, and one ordered event stream of PUBACKs and link changes, each stamped with a connection generation. |

### D1: the delivery boundary is the PUBACK

A message is deleted from the queue only after the broker acknowledges it
(MQTT QoS 1 PUBACK). Delivery is at-least-once: if the link drops after the
broker accepted a message but before the PUBACK arrives, the message is sent
again. Duplicates are possible, so a resend must carry the same id. The dedupe id is
`MessageId(device_id, queue_epoch, seq)` (`domain/message.py`); see D13 for why
`queue_epoch` is part of it. The queue provides `seq` and `queue_epoch` today.
The forwarder, a later task, will build the `MessageId` at publish time; no
forwarder code exists yet. The transport port that carries it is described under
D16.

PUBACK means the broker accepted the message, not that the cloud processed it.
Durability after that point is the cloud's job (rule error actions and an
idempotent consumer).

Rejected: an end-to-end acknowledgement from the consumer. It adds a protocol,
more state on the device, and spends SIM data on every message.

Code: `SqliteQueue.ack` deletes only the seqs it is given, so the forwarder
(later task) decides when. `seq` is `AUTOINCREMENT` and never reused. Tests:
`test_ack_removes_exactly_the_given_seqs`,
`test_ack_of_unknown_and_already_deleted_seqs_is_a_no_op` (a replayed PUBACK is
harmless), `test_seq_is_never_reused_after_the_highest_row_is_deleted`.

### D2: the ack hook (the part that has landed)

Only one piece of D2 exists today: `SqliteQueue.ack` accepts an `ack_hook`
that runs inside the same transaction as the delete, after the rows are gone
and before COMMIT. It receives the same connection and the bytes and count
acked per class. Whatever it writes commits or rolls back together with the
delete, so a persistent byte counter cannot drift from what was actually
removed, and it needs no separate transaction and no extra commit or fsync.

Not built yet: the token bucket, the billing-period budget, the alert reserve
and the counter itself. The hook is the extension point they will use.

Rejected: updating the counter in a separate transaction. A crash between the
two would double count or lose bytes.

Tests: `test_hook_runs_inside_the_transaction_after_the_delete`,
`test_hook_writes_commit_together_with_the_delete`,
`test_a_failing_hook_rolls_back_the_delete_and_its_own_writes`.

### D6: WAL, `synchronous=FULL`, and batching

The queue opens SQLite in WAL mode with `synchronous=FULL`, and checks both by
reading the pragmas back. With `NORMAL`, the last commits can be lost on power
loss, which would break the promise that an accepted message is not lost.

The price is one fsync per commit, so the plan is to bound it by batching.
What the code provides today: `enqueue_batch` writes a batch in one
transaction, and `ack` deletes a batch in one transaction. The policy that
uses them (logs and reports enqueued in batches, an alert written alone and
immediately with its own fsync) belongs to the callers and lands in later
tasks; `enqueue_batch` enforces that a batch holds a single class (a mixed
batch raises `ValueError` and writes nothing) and admits it against its class
cap (D11, D15). No claim about disk wear
is made without a measurement.

Rejected: `synchronous=NORMAL`, for the durability reason above.

Code: `SqliteQueue._configure`, `enqueue_batch`, `ack`. Tests:
`test_opening_the_queue_enables_wal_journal_mode`,
`test_queue_connection_uses_synchronous_full`,
`test_batch_commits_once_for_all_items`,
`test_ack_survives_close_and_reopen`,
`test_a_failed_commit_during_ack_deletes_nothing_and_leaves_no_open_transaction`.

### D9: IoT Core quotas in the configuration (the part that has landed)

`Config` (`src/edge_store_forward/config.py`) validates its values when it is
built and raises `ConfigError` otherwise. What is enforced:

- `max_message_bytes`: 1 to 128 KB (the IoT Core payload limit).
- `inflight_window`: 1 to 100 (the QoS 1 unacknowledged limit); default 10.
- `publish_rate_per_s`: 1 to 100 (the per-connection publish limit); default
  90, below the quota because it counts inbound and outbound together.
- `starvation_every_n`: at least 1; no upper bound.
- `alert_cap_bytes`, `report_cap_bytes`, `log_cap_bytes`: positive, and not
  below `max_message_bytes` (a smaller cap could never admit a maximum-size
  message). They are enforced at enqueue (D11).
- All values must be integers; booleans are rejected.

At runtime, the payload ceiling is enforced at enqueue: `SqliteQueue` raises
`PayloadTooLargeError` for a payload above `max_message_bytes` and rejects the
whole batch, writing nothing (`test_a_payload_over_the_ceiling_is_rejected_and_nothing_is_written`,
`test_one_oversize_item_rejects_the_whole_batch`). Nothing limits the publish
rate or caps the in-flight window yet (rate limiter and forwarder tasks). Whether the broker
still sends a PUBACK for a publish it discards for rate is undocumented, so
staying under the quota is the defense.

Not controlled on purpose: the 512 KB/s per-connection throughput quota. A SIM
link is far slower than that, so a limiter for it would never engage.

Tests: `tests/test_config.py` (`test_out_of_range_values_are_rejected`,
`test_boundary_values_are_accepted`, `test_non_integer_values_are_rejected`,
`test_a_cap_below_max_message_bytes_is_rejected`).

### D3 and D14: what "accepted" guarantees

No-loss is a contract per class, and the commitment starts when `enqueue` or
`enqueue_batch` returns ("accepted"). After that:

- Alerts: an accepted alert is never deleted by the queue before it is
  delivered (the PUBACK, D1, is what `ack` acts on). Admitting a *new*
  alert can be rejected, when the alert cap (D11) is exhausted, and the
  rejection reaches the producer as an explicit `QueueFullError`. The first
  wording, "alerts are never dropped", promised more than the alert cap and a
  shared disk allow, so the guarantee sits on "accepted", the same boundary
  reports use.
- Reports: never deleted before delivery (D1) once accepted. If there is no room, enqueue rejects
  the batch (backpressure to the producer).
- Logs: best-effort. They have a capped share of the queue, the oldest are
  dropped first, and every drop is counted (D13), so loss is known, never
  silent.

Not built yet: the emergency purge of old logs to admit an alert when the disk
itself is full (D4), and the periodic report that carries the counters to the
cloud.

Rejected: "alerts are never dropped" as an unconditional promise (see above).

Code: `SqliteQueue.enqueue_batch`, `QueueFullError`. `QueueFullError` is not a
`ValueError` on purpose: `PayloadTooLargeError` and the mixed-class `ValueError`
mean the caller built an invalid batch that can never work, while a full queue
is backpressure that can clear once the forwarder drains it. Tests:
`test_queue_full_is_not_a_value_error`,
`test_a_batch_one_byte_over_the_cap_is_rejected`,
`test_a_rejected_alert_or_report_never_evicts_or_deletes_anything`.

### D11: independent byte caps per class

Each class has its own cap in bytes of payload: `alert_cap_bytes`,
`report_cap_bytes`, `log_cap_bytes` (defaults 1 MB, 256 MB, 64 MB). The defaults
are hypotheses, not measurements. Bytes, not rows, because payloads range from
a few bytes to 128 KB, so a row cap does not bound disk (10,000 rows can be
1 MB or 1.3 GB), and D2 already counts bytes. The sum of the caps bounds queued
payload, not the exact size of the SQLite file.

Rejected: one shared total with an alert floor and a log cap inside it. The
caps sum to about 321 MB on a 64 GB eMMC, so the space a separate cap wastes is
irrelevant, while a shared pool adds interacting numbers and an open policy
(evict logs to admit reports, or reject reports) that no storage constraint
justifies. Separate caps also give alerts a reserve by construction.

Code: `Config` and `SqliteQueue._cap_for`. Tests:
`test_caps_are_independent_per_class`,
`test_a_batch_that_fits_the_cap_is_accepted` (a batch reaching the cap exactly
is accepted).

### D12: usage accounting

The queue keeps a running total of payload bytes per class in the
`class_usage` table. It is updated inside the same transaction as enqueue, ack
and eviction, so it costs extra page writes but no extra commit or fsync (D6).
It counts payload bytes only (`LENGTH(payload)`): exact and stable, the same
measure as the 128 KB ceiling (D9). Row, index, page and WAL overhead varies,
and counting it would be false precision; the physical disk is D4 and D5.
`usage()` reads it. It does not use `ack_hook`, which stays reserved for the
budget (D2); the usage total is an internal invariant of the queue.

At open, the total is verified against `SUM(LENGTH(payload))` and repaired only
if rows are missing or differ (a bug or a manual edit). Open-time cost: every
open does a read-only scan of all payloads, so startup latency grows with queue
size. Only inconsistent usage takes the write lock (`BEGIN IMMEDIATE`) and
repairs. That is acceptable for a device process that owns its queue. The
repair is conditional on purpose: an unconditional rewrite needs WAL space, so
a healthy database on a disk that filled later could never open again, which is
a crash loop (D4).

Rejected: `SUM` per admission (it scans the payloads of the class on every
enqueue, and `idx_messages_class_seq` does not carry the length), and payload
plus an estimated per-row overhead (an invented number).

Code: `SqliteQueue._verify_usage`, `usage`. Tests:
`test_usage_always_equals_the_sum_of_the_stored_payloads`,
`test_corrupted_usage_is_rebuilt_when_the_queue_is_opened`,
`test_reopening_a_healthy_database_issues_no_write_statement`,
`test_rows_usage_and_counters_agree_with_a_model_after_every_operation`.

### D15: batches are admitted all or nothing

`enqueue_batch` admits a batch as one unit against its class cap, in one
transaction and one fsync, and the cap check runs inside that transaction
(`BEGIN IMMEDIATE`), so another connection cannot fill the class between the
check and the write.

- Alerts and reports: if the whole batch does not fit, it is rejected with
  `QueueFullError`, nothing is written and no seq is consumed. The producer
  decides: retry, send a smaller batch, or wait.
- Logs: the oldest logs already in the queue are evicted, by seq, until the
  batch fits, in the same transaction, and counted (D13). A log batch larger
  than the log cap on its own is rejected, with nothing evicted. Messages of
  the incoming batch are never evicted to make room for the same batch.
- Mixed-class batches are forbidden (`ValueError`). With a mixed batch the rule
  is ambiguous (reports that do not fit next to logs that would), and callers
  already batch per class (D6).

Rejected: partial acceptance. It uses more space, but the producer would have to
handle a mixed result and retry part of a batch, and a half-written report batch
is meaningless. Also rejected: allowing mixed batches and rejecting all on any
class failure (the error must name the class, and fitting logs would be lost
because of the reports).

Tests: `test_a_rejected_batch_writes_nothing_and_consumes_no_seq`,
`test_one_byte_over_the_log_cap_evicts_the_oldest_log`,
`test_eviction_removes_exactly_as_many_logs_as_needed`,
`test_eviction_goes_by_seq_not_by_size`,
`test_the_incoming_log_batch_is_never_evicted_to_make_room_for_itself`,
`test_a_log_batch_larger_than_the_log_cap_is_rejected_and_evicts_nothing`,
`test_a_failed_commit_of_an_evicting_batch_restores_rows_usage_and_counters`,
`test_a_commit_between_the_cap_check_and_the_write_lock_cannot_overflow`,
`test_a_mixed_class_batch_is_rejected_and_nothing_is_written`.

### D13: loss counters and the queue identity

Two counters live in the `queue_meta` table: `logs_dropped` (messages) and
`log_bytes_dropped` (payload bytes). They are persistent, only grow, and are
never reset. They are updated in the same transaction as the eviction, so no
extra commit or fsync is needed, and `ack` never touches them: an ack is a
delivery, not a loss. `drop_counters()` reads them. Both exist because 100
small logs and one 128 KB log are different losses (how many versus how much).
The plan is for the periodic report to carry the cumulative totals and for the
cloud to compute deltas, so a lost or duplicated report does not corrupt the
count. That report is not built yet, and the cloud-side logic is described here
only.

`queue_epoch` is a uuid4 string generated once, when the database is created,
and stored in the one row of `queue_meta`. Every open reuses it (`queue_epoch`
property). A database created before `queue_meta` existed is upgraded when
opened and gets a new epoch with counters at zero: to the cloud it is a new
series. When the epoch changes (device replaced, database wiped or recreated)
the cloud starts a new series instead of reading a negative delta.

The epoch is also part of the dedupe id, because of a hazard. A recreated
database restarts `AUTOINCREMENT` at 1, so deduping on `(device_id, seq)` would
make the cloud discard new messages as duplicates of old ones: silent loss. The
dedupe id is therefore `(device_id, queue_epoch, seq)`. The forwarder (later
task) will stamp the epoch on every message it publishes, not only in the report.

Rejected: an in-memory counter (a reboot before the report would make the loss
silent); a counter reset on each report (a lost report would lose its number);
`boot_id` as identity (it changes every reboot, while the counters survive
reboots); `device_id` (it survives a database recreation); SQLite
`application_id` (a 32-bit database-format id) and `user_version` (kept free for
schema migrations), hence a `queue_meta` table.

Not built yet: counters for rejected alerts and reports under a full disk
(persisting them exactly while SQLite is full is itself a problem), and the
emergency purge of logs for an alert (D4), which will also use the drop counters.

Code: `SqliteQueue._evict_oldest_logs`, `_load_or_create_epoch`,
`drop_counters`, `queue_epoch`. Tests:
`test_drop_counters_and_usage_survive_close_and_reopen`,
`test_ack_does_not_touch_the_drop_counters`,
`test_a_failed_counter_update_leaves_the_evicted_logs_in_place`,
`test_the_epoch_is_a_uuid4_string`, `test_the_epoch_is_stable_across_reopens`,
`test_a_new_database_gets_a_different_epoch`,
`test_a_database_from_before_queue_meta_is_upgraded_with_a_new_epoch`,
`test_the_epoch_is_created_with_the_database_not_on_first_read`.

### D4 note: what the queue guarantees about a full disk

The queue cannot guarantee that *open* survives a full filesystem. In WAL mode,
per the SQLite docs (not verified here), the last connection to close deletes
the `-wal` and `-shm` files, so the next open must recreate them, which is below
anything the queue controls. What the queue does guarantee: a healthy open
issues no writes of its own (the usage check reads only, and the epoch and
counters rows already exist). "Never a crash loop" has to be guaranteed one
level up, in a later task: an open that fails because the disk is full becomes
a retryable condition (backoff plus a signal), not a process exit. Also not
built yet: the `SQLITE_FULL` handling on enqueue and the emergency purge.

The tests prove only the queue's part: an authorizer that denies every write
(`test_a_healthy_open_that_reads_the_epoch_and_counters_issues_no_write`,
`test_a_healthy_database_opens_and_is_readable_when_every_write_fails`) and a
genuine `SQLITE_FULL` raised through `PRAGMA max_page_count`
(`test_a_healthy_database_opens_under_a_real_sqlite_full`). That pragma caps the
main database file but not `-wal` and `-shm`, so it does not prove open survives
a full filesystem. Under a genuine `SQLITE_FULL` the usage repair rewrites three
small rows in place and succeeds (`test_usage_repair_under_a_real_sqlite_full_rewrites_in_place`);
open fails with an explicit error only if the repair itself cannot write. Finer
handling of drift together with a full disk is deferred to the same later task.

### D16: the transport port and the fake broker

The forwarder (T13, not built yet) will talk to the link through `Transport` (`ports/transport.py`):

- `publish(message_id, payload)` returns at once. While the link is down it
  raises `LinkUnavailable` and nothing enters flight
  (`test_publish_before_any_connect_raises_and_records_nothing`,
  `test_publish_after_cut_raises_and_nothing_is_buffered_for_reconnect`).
- `connect()` returns at once and the attempt ends in `LinkUp(n+1)`, or in
  `LinkDown(n)` with the generation unchanged
  (`test_connect_when_network_is_unavailable_emits_link_down_with_same_generation`,
  `test_failed_reconnect_keeps_the_generation_of_the_last_connection`). The
  forwarder will call it, so the backoff (T11) is ours and testable with an
  injected clock and RNG (D8).
- `poll(timeout)` returns PUBACKs and link changes in one list, in the order
  they happened (`test_events_come_out_in_the_order_they_happened`).
- A PUBACK names the message by `MessageId`, not by an MQTT packet id, and
  carries the connection generation. The fake drops a PUBACK from an older
  generation, or one released while the link is down, before it reaches the
  stream, and counts it (`test_stale_puback_from_previous_generation_is_dropped_after_reconnect`,
  `test_stale_puback_two_generations_back_is_dropped`,
  `test_packet_id_reuse_across_generations_acks_the_new_publish_once`).

What a cut means. After `LinkDown` every message still in flight is uncertain,
not failed: the broker may or may not have received it, and the port reports
neither. The fake can script both cases, the message lost on the wire
(`test_cut_before_broker_receipt_loses_the_message`) and the message received
with its PUBACK never delivered
(`test_held_puback_then_cut_gives_link_down_and_no_puback`). A PUBACK the
forwarder has already polled is not emitted again
(`test_ack_already_polled_is_not_re_emitted_after_a_cut`). When the
forwarder deletes the row is future work (T13/T14): `SqliteQueue.ack` deletes
only the seqs it is given. A resend of the same id is
recorded as a duplicate by the fake while the consumer view counts it once
(`test_resend_after_cut_records_a_duplicate_and_consumer_counts_it_once`).

The fake (`adapters/fake_broker.py`) is single-threaded and fully scripted: the
test connects, cuts, holds and releases deliveries and PUBACKs (also out of
order, `test_pubacks_can_be_released_out_of_publish_order`), and reboots the
device (`test_reboot_loses_traffic_still_on_the_wire`). `poll` never waits
(`test_poll_with_a_long_timeout_never_waits_or_starts_threads`). It does not
deduplicate deliveries, so a test can assert that duplicates happened and that
no id is missing (`FakeBroker.deliveries`, `FakeBroker.consumer_ids`). It keeps
every delivery in memory, so it is meant for tests and short simulator runs.

Not built yet: the forwarder, the real MQTT adapter, and the rate and in-flight
limits (D9), which the fake does not enforce. Two behaviors are from memory and
unverified: that IoT Core does not deduplicate QoS 1 deliveries, and what a
clean MQTT session does on reconnect.

Rejected: a blocking `publish` that waits for its PUBACK, because it allows one
message in flight and defeats the in-flight window (D9). Rejected: accepting a publish
while the link is down and letting the library buffer it, because that relies on
the MQTT session. Rejected: adapter auto-reconnect, because the
backoff would not be ours or testable.
