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
| D3 | No-loss is a per-class contract: alerts and accepted reports are never dropped; logs are best-effort and every drop is counted. |
| D4 | A full disk is a rejection, never a crash loop; old logs are purged to admit an alert. |
| D5 | Free disk space travels in the periodic report, with a threshold alert on the device. |
| D6 | SQLite in WAL mode with `synchronous=FULL`; writes are batched to bound fsyncs. |
| D7 | Strict priority with an every-N rule so logs are never starved. |
| D8 | Durations use the monotonic clock; the wall clock is only for dates; order comes from a sequence number. |
| D9 | AWS IoT Core quotas bound the configuration: 128 KB payload, publish rate, in-flight window. The payload ceiling is enforced at enqueue; rate and in-flight limits land in later tasks. |
| D10 | Compression is out of scope. |

### D1: the delivery boundary is the PUBACK

A message is deleted from the queue only after the broker acknowledges it
(MQTT QoS 1 PUBACK). Delivery is at-least-once: if the link drops after the
broker accepted a message but before the PUBACK arrives, the message is sent
again. Duplicates are possible, so every message keeps its `seq`, which is the
dedupe id for the consumer (`(device_id, seq)`).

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
tasks; `enqueue_batch` only enforces that a batch holds a single class (a
mixed batch raises `ValueError` and writes nothing). No claim about disk wear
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
  message). These are validated but not enforced yet.
- All values must be integers; booleans are rejected.

At runtime, the payload ceiling is enforced at enqueue: `SqliteQueue` raises
`PayloadTooLargeError` for a payload above `max_message_bytes` and rejects the
whole batch, writing nothing (`test_a_payload_over_the_ceiling_is_rejected_and_nothing_is_written`,
`test_one_oversize_item_rejects_the_whole_batch`). Nothing limits the publish
rate or caps the in-flight window yet (rate limiter and forwarder tasks), and
the per-class byte caps are not enforced yet (overflow task). Whether the broker
still sends a PUBACK for a publish it discards for rate is undocumented, so
staying under the quota is the defense.

Not controlled on purpose: the 512 KB/s per-connection throughput quota. A SIM
link is far slower than that, so a limiter for it would never engage.

Tests: `tests/test_config.py` (`test_out_of_range_values_are_rejected`,
`test_boundary_values_are_accepted`, `test_non_integer_values_are_rejected`,
`test_a_cap_below_max_message_bytes_is_rejected`).
