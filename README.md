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
| D9 | AWS IoT Core quotas are enforced on the device: 128 KB payload, publish rate, in-flight window. |
| D10 | Compression is out of scope. |
