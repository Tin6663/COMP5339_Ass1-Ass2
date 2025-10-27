#!/bin/bash
# Check Mosquitto MQTT Broker Status
#
# This script checks if the Mosquitto broker is running and displays status information
#
# Usage:
#   ./mqtt_config/status_broker.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PID_FILE="$SCRIPT_DIR/mosquitto.pid"
LOG_FILE="$SCRIPT_DIR/mosquitto.log"

echo "==================================="
echo "Mosquitto MQTT Broker Status"
echo "==================================="

# Check if PID file exists
if [ ! -f "$PID_FILE" ]; then
    echo "Status: ✗ Not running (no PID file)"
    echo ""
    echo "To start the broker:"
    echo "  ./mqtt_config/start_broker.sh"
    exit 1
fi

# Read PID
PID=$(cat "$PID_FILE")

# Check if process is running
if ps -p "$PID" > /dev/null 2>&1; then
    echo "Status: ✓ Running"
    echo "PID: $PID"
    echo "Config: $SCRIPT_DIR/mosquitto.conf"
    echo "Logs: $LOG_FILE"
    echo ""
    echo "Connection details:"
    echo "  Host: localhost"
    echo "  Port: 1883"
    echo ""

    # Show last few log lines if log file exists
    if [ -f "$LOG_FILE" ]; then
        echo "Recent log entries:"
        echo "-----------------------------------"
        tail -n 5 "$LOG_FILE"
        echo "-----------------------------------"
        echo ""
        echo "To view logs in real-time:"
        echo "  tail -f $LOG_FILE"
    fi

    echo ""
    echo "To stop the broker:"
    echo "  ./mqtt_config/stop_broker.sh"
else
    echo "Status: ✗ Not running (stale PID file)"
    echo "Stale PID: $PID"
    echo ""
    echo "Removing stale PID file..."
    rm -f "$PID_FILE"
    echo ""
    echo "To start the broker:"
    echo "  ./mqtt_config/start_broker.sh"
    exit 1
fi
