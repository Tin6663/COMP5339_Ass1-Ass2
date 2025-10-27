#!/bin/bash
# Stop Mosquitto MQTT Broker
#
# This script stops the Mosquitto broker that was started using start_broker.sh
#
# Usage:
#   ./mqtt_config/stop_broker.sh

set -e  # Exit on error

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PID_FILE="$SCRIPT_DIR/mosquitto.pid"

echo "==================================="
echo "Stopping Mosquitto MQTT Broker"
echo "==================================="

# Check if PID file exists
if [ ! -f "$PID_FILE" ]; then
    echo "✗ No PID file found. Broker may not be running."
    echo "  PID file expected at: $PID_FILE"
    exit 1
fi

# Read PID
PID=$(cat "$PID_FILE")

# Check if process is running
if ! ps -p "$PID" > /dev/null 2>&1; then
    echo "✗ Broker process (PID: $PID) is not running."
    echo "  Removing stale PID file..."
    rm -f "$PID_FILE"
    exit 0
fi

# Stop the broker
echo "Stopping broker (PID: $PID) ..."
kill "$PID"

# Wait for process to terminate
for i in {1..10}; do
    if ! ps -p "$PID" > /dev/null 2>&1; then
        echo "✓ Mosquitto broker stopped successfully."
        rm -f "$PID_FILE"
        exit 0
    fi
    sleep 0.5
done

# If still running, force kill
if ps -p "$PID" > /dev/null 2>&1; then
    echo "⚠ Broker did not stop gracefully. Force killing..."
    kill -9 "$PID"
    rm -f "$PID_FILE"
    echo "✓ Mosquitto broker force stopped."
else
    rm -f "$PID_FILE"
    echo "✓ Mosquitto broker stopped."
fi
