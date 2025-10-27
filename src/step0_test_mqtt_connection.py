#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════════════
STEP 0: Test MQTT Connection to Local Broker
═══════════════════════════════════════════════════════════════════════════════

Purpose:
    Verify that the local Mosquitto MQTT broker is running and accessible.
    Tests connection, publish, and subscribe functionality.

Prerequisites:
    - Mosquitto broker must be running (./mqtt_config/start_broker.sh)
    - paho-mqtt library installed (pip install paho-mqtt)

Usage:
    python src/step0_test_mqtt_connection.py [--host HOST] [--port PORT]

Expected Output:
    ✓ Connection: PASSED
    ✓ Publish: PASSED
    ✓ Subscribe: PASSED
    ✓ ALL TESTS PASSED

Next Step:
    → Step 1: Retrieve data from OpenElectricity API
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

try:
    import paho.mqtt.client as mqtt
    from paho.mqtt import client as mqtt_client
except ModuleNotFoundError:
    print("Error: paho-mqtt not installed. Installing...")
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "paho-mqtt"])
    import paho.mqtt.client as mqtt
    from paho.mqtt import client as mqtt_client


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Test MQTT broker connection.")
    parser.add_argument(
        "--host",
        default=os.getenv("MQTT_HOST", "localhost"),
        help="MQTT broker hostname (default: localhost)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("MQTT_PORT", "1883")),
        help="MQTT broker port (default: 1883)",
    )
    parser.add_argument(
        "--username",
        default=os.getenv("MQTT_USERNAME"),
        help="MQTT username (optional)",
    )
    parser.add_argument(
        "--password",
        default=os.getenv("MQTT_PASSWORD"),
        help="MQTT password (optional)",
    )
    return parser.parse_args()


def test_connection(host: str, port: int, username: str | None, password: str | None) -> bool:
    """Test connection to MQTT broker.

    Args:
        host: MQTT broker hostname
        port: MQTT broker port
        username: Optional username
        password: Optional password

    Returns:
        True if test passed, False otherwise
    """
    print("=" * 60)
    print("MQTT Connection Test")
    print("=" * 60)
    print(f"Broker: {host}:{port}")
    print(f"Authentication: {'Yes' if username else 'No'}")
    print()

    # Test variables
    test_topic = "test/connection"
    test_message = {
        "test": "MQTT connection test",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "test_mqtt_connection.py",
    }
    received_messages = []
    connection_success = False
    publish_success = False

    # Create client (use CallbackAPIVersion to avoid deprecation warning)
    try:
        # Try paho-mqtt 2.x API
        client = mqtt.Client(
            callback_api_version=mqtt_client.CallbackAPIVersion.VERSION2,
            client_id="mqtt-connection-tester",
            clean_session=True
        )
    except (AttributeError, TypeError):
        # Fall back to paho-mqtt 1.x API
        client = mqtt.Client(client_id="mqtt-connection-tester", clean_session=True)

    if username:
        client.username_pw_set(username, password)

    # Callbacks
    def on_connect(cli, userdata, flags, reason_code, properties=None):
        nonlocal connection_success
        if reason_code == 0:
            print("✓ Successfully connected to broker")
            connection_success = True
            # Subscribe to test topic
            cli.subscribe(test_topic)
            print(f"✓ Subscribed to topic: {test_topic}")
        else:
            print(f"✗ Connection failed (code={reason_code})")

    def on_message(cli, userdata, msg):
        print(f"✓ Received message on topic: {msg.topic}")
        try:
            payload = json.loads(msg.payload.decode())
            print(f"  Payload: {json.dumps(payload, indent=2)}")
            received_messages.append(payload)
        except Exception as e:
            print(f"  Raw payload: {msg.payload.decode()}")
            print(f"  Error parsing JSON: {e}")

    def on_publish(cli, userdata, mid, reason_code=None, properties=None):
        nonlocal publish_success
        print(f"✓ Message published successfully (mid={mid})")
        publish_success = True

    def on_subscribe(cli, userdata, mid, reason_code_list, properties=None):
        print(f"✓ Subscription confirmed (mid={mid})")

    def on_disconnect(cli, userdata, disconnect_flags, reason_code=None, properties=None):
        # Handle both API version 1 and version 2
        if reason_code is None:
            # API v1: flags is actually the reason_code
            reason_code = disconnect_flags

        if reason_code == 0:
            print("✓ Cleanly disconnected from broker")
        else:
            print(f"✗ Unexpected disconnection (code={reason_code})")

    client.on_connect = on_connect
    client.on_message = on_message
    client.on_publish = on_publish
    client.on_subscribe = on_subscribe
    client.on_disconnect = on_disconnect

    try:
        # Connect
        print("Connecting to broker...")
        client.connect(host, port, keepalive=60)
        client.loop_start()

        # Wait for connection
        time.sleep(2)

        if not connection_success:
            print("\n✗ Failed to connect to broker")
            return False

        # Publish test message
        print("\nPublishing test message...")
        payload = json.dumps(test_message, ensure_ascii=False)
        result = client.publish(test_topic, payload=payload, qos=1)
        result.wait_for_publish()

        # Wait to receive the message back
        print("Waiting for message to be received...")
        time.sleep(2)

        # Check results
        print("\n" + "=" * 60)
        print("Test Results")
        print("=" * 60)

        if connection_success:
            print("✓ Connection: PASSED")
        else:
            print("✗ Connection: FAILED")

        if publish_success:
            print("✓ Publish: PASSED")
        else:
            print("✗ Publish: FAILED")

        if received_messages:
            print(f"✓ Subscribe: PASSED (received {len(received_messages)} message(s))")
        else:
            print("✗ Subscribe: FAILED (no messages received)")

        overall_success = connection_success and publish_success and len(received_messages) > 0

        print("=" * 60)
        if overall_success:
            print("✓ ALL TESTS PASSED")
            print("\nYour MQTT broker is configured correctly and ready to use!")
        else:
            print("✗ SOME TESTS FAILED")
            print("\nPlease check:")
            print("  1. Broker is running: ./mqtt_config/status_broker.sh")
            print("  2. Broker configuration: mqtt_config/mosquitto.conf")
            print("  3. Firewall settings if connecting remotely")

        print("=" * 60)

        return overall_success

    except Exception as e:
        print(f"\n✗ Error during test: {e}")
        return False

    finally:
        client.loop_stop()
        client.disconnect()
        time.sleep(1)


def main() -> None:
    """Main entry point."""
    args = parse_args()

    success = test_connection(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
    )

    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
