#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════════════
STEP 3: Publish NEM Data to MQTT Broker
═══════════════════════════════════════════════════════════════════════════════

Purpose:
    Publish facility-level power and CO₂ emissions records from cached CSV
    datasets to a local MQTT broker. Implements Task 3 requirements by emitting
    combined power+emissions messages in event-time order with ≥0.1 second delay.

Task Coverage:
    - Task 3: MQTT Publishing (streaming cached data to broker)

Prerequisites:
    - Step 1 completed (data files exist in data/ directory)
    - Mosquitto broker running (./mqtt_config/start_broker.sh)
    - paho-mqtt and pandas installed (pip install paho-mqtt pandas)

Data Sources:
    - data/processed/nem_facility_power_emissions_5min.csv (timeseries data)
    - data/raw/nem_facilities_metadata.csv (facility metadata)

MQTT Configuration:
    - Broker: localhost:1883 (default)
    - Topic pattern: nem/facility/{network_region}/{facility_code}
    - QoS: 1 (at least once delivery)
    - Message delay: ≥0.1 seconds between publishes

Usage:
    # Publish test batch (200 messages)
    python src/step3_mqtt_publisher.py --max-messages 200

    # Publish all messages
    python src/step3_mqtt_publisher.py

    # Custom configuration
    python src/step3_mqtt_publisher.py --host localhost --port 1883 --qos 1

Expected Output:
    ✓ Connected to MQTT broker successfully
    Publishing messages (QoS=1, delay=0.1s) ...
    Published 100 messages (10.0 msg/s) ...
    ✓ Published 200 messages in 20.5 seconds

Next Step:
    → Step 4: Implement continuous execution loop (Task 5)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Dict, Any

import pandas as pd
import paho.mqtt.client as mqtt
from paho.mqtt import client as mqtt_client


# Default configuration
DEFAULT_MQTT_CONFIG = {
    "host": "localhost",
    "port": 1883,
    "username": None,
    "password": None,
    "client_id": "nem-publisher",
    "topic_template": "nem/facility/{network_region}/{facility_code}",
}

DEFAULT_FACILITY_TIMESERIES = "data/processed/nem_facility_power_emissions_5min.csv"
DEFAULT_FACILITY_METADATA = "data/raw/nem_facilities_metadata.csv"
NEM_REGIONS = {"NSW1", "QLD1", "VIC1", "SA1", "TAS1"}


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Publish NEM facility power/emissions data to MQTT broker."
    )
    parser.add_argument(
        "--host",
        default=os.getenv("MQTT_HOST", DEFAULT_MQTT_CONFIG["host"]),
        help=f"MQTT broker hostname (default: {DEFAULT_MQTT_CONFIG['host']})",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("MQTT_PORT", str(DEFAULT_MQTT_CONFIG["port"]))),
        help=f"MQTT broker port (default: {DEFAULT_MQTT_CONFIG['port']})",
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
    parser.add_argument(
        "--client-id",
        default=os.getenv("MQTT_CLIENT_ID", DEFAULT_MQTT_CONFIG["client_id"]),
        help=f"MQTT client identifier (default: {DEFAULT_MQTT_CONFIG['client_id']})",
    )
    parser.add_argument(
        "--topic-template",
        default=os.getenv("MQTT_TOPIC_TEMPLATE", DEFAULT_MQTT_CONFIG["topic_template"]),
        help=f"MQTT topic template (default: {DEFAULT_MQTT_CONFIG['topic_template']})",
    )
    parser.add_argument(
        "--timeseries-path",
        default=DEFAULT_FACILITY_TIMESERIES,
        help=f"Path to facility timeseries CSV (default: {DEFAULT_FACILITY_TIMESERIES})",
    )
    parser.add_argument(
        "--metadata-path",
        default=DEFAULT_FACILITY_METADATA,
        help=f"Path to facility metadata CSV (default: {DEFAULT_FACILITY_METADATA})",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        help="Maximum number of messages to publish (default: all)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.1,
        help="Delay in seconds between messages (default: 0.1, minimum: 0.1)",
    )
    parser.add_argument(
        "--qos",
        type=int,
        choices=[0, 1, 2],
        default=1,
        help="MQTT QoS level (default: 1)",
    )
    parser.add_argument(
        "--retain",
        action="store_true",
        help="Retain messages on broker (default: False)",
    )
    return parser.parse_args()


def load_datasets(timeseries_path: Path, metadata_path: Path) -> pd.DataFrame:
    """Load and merge facility timeseries and metadata datasets.

    Args:
        timeseries_path: Path to facility power/emissions timeseries CSV
        metadata_path: Path to facility metadata CSV

    Returns:
        Merged DataFrame sorted by timestamp and facility_code
    """
    print(f"Loading timeseries from {timeseries_path} ...", flush=True)
    facility_df = pd.read_csv(timeseries_path)

    print(f"Loading metadata from {metadata_path} ...", flush=True)
    metadata_df = pd.read_csv(metadata_path)

    # Filter to NEM regions only
    facility_df = facility_df[facility_df["network_region"].isin(NEM_REGIONS)].copy()

    # Ensure timestamps are timezone-aware datetimes for proper ordering
    facility_df["timestamp"] = pd.to_datetime(facility_df["timestamp"], utc=True)

    # Select relevant metadata columns
    metadata_trimmed = metadata_df[[
        "facility_code",
        "latitude",
        "longitude",
        "unit_codes",
    ]].copy()

    # Merge and sort
    merged_df = (
        facility_df.merge(metadata_trimmed, on="facility_code", how="left")
        .sort_values(["timestamp", "facility_code"])
        .reset_index(drop=True)
    )

    print(f"Loaded {len(merged_df)} records across {facility_df['facility_code'].nunique()} facilities.")
    return merged_df


def build_payload(row: pd.Series) -> Dict[str, Any]:
    """Compose the JSON payload for a single facility reading.

    Args:
        row: DataFrame row containing facility data

    Returns:
        Dictionary representing the JSON payload
    """
    timestamp_iso = row["timestamp"].isoformat()
    payload = {
        "timestamp": timestamp_iso,
        "facility": {
            "code": row["facility_code"],
            "name": row["facility_name"],
            "network_region": row["network_region"],
            "latitude": (None if pd.isna(row.get("latitude")) else float(row.get("latitude"))),
            "longitude": (None if pd.isna(row.get("longitude")) else float(row.get("longitude"))),
        },
        "power": {
            "megawatts": float(row["power_MW"]),
        },
        "emissions": {
            "tonnes": float(row["emissions_tonnes"]),
        },
    }
    if isinstance(row.get("unit_codes"), str):
        payload["facility"]["unit_codes"] = row["unit_codes"].split()
    return payload


def resolve_topic(row: pd.Series, template: str) -> str:
    """Resolve the MQTT topic for a given facility record.

    Args:
        row: DataFrame row containing facility data
        template: Topic template string with placeholders

    Returns:
        Resolved topic string
    """
    return template.format(
        facility_code=row["facility_code"].lower(),
        network_region=row["network_region"].lower(),
    )


def connect_mqtt_client(host: str, port: int, username: str | None,
                        password: str | None, client_id: str) -> mqtt.Client:
    """Connect to MQTT broker and return the client.

    Args:
        host: MQTT broker hostname
        port: MQTT broker port
        username: Optional username for authentication
        password: Optional password for authentication
        client_id: MQTT client identifier

    Returns:
        Connected MQTT client with loop started
    """
    print(f"Connecting to MQTT broker at {host}:{port} ...", flush=True)

    # Create client with API version compatibility
    try:
        # Try paho-mqtt 2.x API
        client = mqtt.Client(
            callback_api_version=mqtt_client.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            clean_session=True
        )
    except (AttributeError, TypeError):
        # Fall back to paho-mqtt 1.x API
        client = mqtt.Client(client_id=client_id, clean_session=True)

    if username:
        client.username_pw_set(username, password)

    def on_connect(cli, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            print("✓ Connected to MQTT broker successfully.", flush=True)
        else:
            print(f"✗ MQTT connection failed (code={reason_code}).", file=sys.stderr, flush=True)

    client.on_connect = on_connect
    client.connect(host, port, keepalive=60)
    client.loop_start()

    # Give connection time to establish
    time.sleep(1)
    return client


def publish_stream(client: mqtt.Client, dataframe: pd.DataFrame,
                   topic_template: str, qos: int = 1, retain: bool = False,
                   delay_seconds: float = 0.1, max_messages: int | None = None) -> int:
    """Publish facility records to MQTT broker in event-time order.

    Args:
        client: Connected MQTT client
        dataframe: DataFrame containing facility records sorted by timestamp
        topic_template: MQTT topic template
        qos: MQTT Quality of Service level (0, 1, or 2)
        retain: Whether to retain messages on broker
        delay_seconds: Delay between messages (minimum 0.1 seconds)
        max_messages: Maximum number of messages to publish (None for all)

    Returns:
        Number of messages successfully published
    """
    sent = 0
    delay = max(delay_seconds, 0.1)  # Enforce minimum delay

    print(f"Publishing messages (QoS={qos}, delay={delay}s) ...", flush=True)
    start_time = time.time()

    for idx, row in dataframe.iterrows():
        if max_messages is not None and sent >= max_messages:
            break

        payload = json.dumps(build_payload(row), ensure_ascii=False)
        topic = resolve_topic(row, topic_template)

        result = client.publish(topic, payload=payload, qos=qos, retain=retain)
        result.wait_for_publish()

        sent += 1

        # Progress indicator every 100 messages
        if sent % 100 == 0:
            elapsed = time.time() - start_time
            rate = sent / elapsed if elapsed > 0 else 0
            print(f"  Published {sent} messages ({rate:.1f} msg/s) ...", flush=True)

        time.sleep(delay)

    elapsed = time.time() - start_time
    print(f"✓ Published {sent} messages in {elapsed:.1f} seconds.", flush=True)
    return sent


def main() -> None:
    """Main entry point for the MQTT publisher."""
    args = parse_args()

    # Convert paths to Path objects
    timeseries_path = Path(args.timeseries_path)
    metadata_path = Path(args.metadata_path)

    # Validate paths
    if not timeseries_path.exists():
        raise SystemExit(f"Error: Timeseries file not found: {timeseries_path}")
    if not metadata_path.exists():
        raise SystemExit(f"Error: Metadata file not found: {metadata_path}")

    # Load datasets
    merged_df = load_datasets(timeseries_path, metadata_path)

    # Preview configuration
    print(f"\nMQTT Configuration:")
    print(f"  Broker: {args.host}:{args.port}")
    print(f"  Client ID: {args.client_id}")
    print(f"  Topic template: {args.topic_template}")
    print(f"  Authentication: {'Yes' if args.username else 'No'}")
    print(f"  Max messages: {args.max_messages or 'All'}")
    print(f"  QoS: {args.qos}")
    print(f"  Retain: {args.retain}")
    print(f"  Delay: {args.delay}s\n")

    # Connect to MQTT broker
    client = connect_mqtt_client(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
        client_id=args.client_id,
    )

    try:
        # Publish messages
        published = publish_stream(
            client=client,
            dataframe=merged_df,
            topic_template=args.topic_template,
            qos=args.qos,
            retain=args.retain,
            delay_seconds=args.delay,
            max_messages=args.max_messages,
        )
        print(f"\n✓ Publishing complete. {published} messages sent.")

    except KeyboardInterrupt:
        print("\n✗ Publishing interrupted by user.", file=sys.stderr)
        sys.exit(130)

    finally:
        # Clean disconnect
        client.loop_stop()
        client.disconnect()
        print("✓ Disconnected from MQTT broker.")


if __name__ == "__main__":
    main()
