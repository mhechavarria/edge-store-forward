"""T2 spike: one MQTT QoS 1 publish to AWS IoT Core, waiting for the PUBACK.

Kept as reproducible evidence for D0 and D1, and as the starting point for the
real IoT Core adapter (T18). It is not part of the package and has no tests.
Install its dependency with: pip install ".[spike]"

Usage:
    python3 spikes/iot_core_publish.py --endpoint <prefix>-ats.iot.<region>.amazonaws.com \
        --cert-dir <dir with AmazonRootCA1.pem, device.pem.crt, private.pem.key>
"""

from __future__ import annotations

import argparse
import json
import pathlib
import threading
import time
import uuid

import paho.mqtt.client as mqtt

CLIENT_ID = "esf-spike-device"
TOPIC = "esf/spike/hello"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--cert-dir", required=True, type=pathlib.Path)
    parser.add_argument("--timeout", type=float, default=15.0)
    args = parser.parse_args()

    connected = threading.Event()
    acked = threading.Event()
    result: dict[str, object] = {}

    def on_connect(client, userdata, flags, reason_code, properties):
        result["connect"] = reason_code
        connected.set()

    def on_publish(client, userdata, mid, reason_code, properties):
        # For QoS 1 this fires when the broker's PUBACK arrives (D1 boundary).
        result["puback_mid"] = mid
        acked.set()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID)
    client.tls_set(
        ca_certs=str(args.cert_dir / "AmazonRootCA1.pem"),
        certfile=str(args.cert_dir / "device.pem.crt"),
        keyfile=str(args.cert_dir / "private.pem.key"),
    )
    client.on_connect = on_connect
    client.on_publish = on_publish

    client.connect(args.endpoint, port=8883, keepalive=60)
    client.loop_start()
    try:
        if not connected.wait(args.timeout):
            print("FAIL: no CONNACK within timeout")
            return 1
        connack = result["connect"]
        print(f"CONNACK: {connack}")
        if connack.is_failure:
            return 1

        payload = json.dumps(
            {"message_id": str(uuid.uuid4()), "class": "alert", "body": "spike"}
        )
        started = time.monotonic()
        info = client.publish(TOPIC, payload, qos=1)
        if info.rc != mqtt.MQTTErrorCode.MQTT_ERR_SUCCESS:
            print(f"FAIL: publish not queued locally: {info.rc}")
            return 1
        if not acked.wait(args.timeout):
            print(f"FAIL: no PUBACK for mid={info.mid} within timeout")
            return 1
        elapsed_ms = (time.monotonic() - started) * 1000
        print(
            f"PUBACK: mid={result['puback_mid']} topic={TOPIC} "
            f"payload_bytes={len(payload)} rtt_ms={elapsed_ms:.0f}"
        )
        return 0
    finally:
        # Disconnect first so the running network loop sends a clean DISCONNECT.
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    raise SystemExit(main())
