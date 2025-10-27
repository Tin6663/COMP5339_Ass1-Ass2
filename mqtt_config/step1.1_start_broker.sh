#!/bin/bash
# Start Mosquitto MQTT Broker with Project Configuration
#
# This script starts the Mosquitto broker using the configuration file
# located in this project directory.
#
# Usage:
#   ./mqtt_config/start_broker.sh
#
# To stop the broker:
#   ./mqtt_config/stop_broker.sh

set -e  # Exit on error

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
CONFIG_FILE="$SCRIPT_DIR/step1_mosquitto.conf"
PID_FILE="$SCRIPT_DIR/mosquitto.pid"
LOG_FILE="$SCRIPT_DIR/mosquitto.log"

echo "==================================="
echo "Starting Mosquitto MQTT Broker"
echo "==================================="
echo "Project: COMP5339 Assignment 2"
echo "Config: $CONFIG_FILE"
echo "Logs: $LOG_FILE"
echo ""

# Check if Mosquitto is installed
if ! command -v mosquitto &> /dev/null; then
    echo "Error: Mosquitto is not installed."
    echo "Install it using: brew install mosquitto"
    exit 1
fi

# Check if broker is already running
if [ -f "$PID_FILE" ]; then
    PID=$(cat "$PID_FILE")
    if ps -p "$PID" > /dev/null 2>&1; then
        echo "✗ Mosquitto broker is already running (PID: $PID)"
        echo "  Stop it first using: ./mqtt_config/stop_broker.sh"
        exit 1
    else
        echo "⚠ Stale PID file found. Removing..."
        rm -f "$PID_FILE"
    fi
fi

# Ensure persistence directory exists
mkdir -p "$SCRIPT_DIR/persistence"

# Start Mosquitto in the background
echo "Starting broker on localhost:1883 ..."
mosquitto -c "$CONFIG_FILE" -d

# Wait a moment for broker to start
sleep 2

# Find the PID and save it
MOSQUITTO_PID=$(pgrep -f "mosquitto -c $CONFIG_FILE")
if [ -n "$MOSQUITTO_PID" ]; then
    echo "$MOSQUITTO_PID" > "$PID_FILE"
    PID=$MOSQUITTO_PID
    if ps -p "$PID" > /dev/null 2>&1; then
        echo "✓ Mosquitto broker started successfully (PID: $PID)"
        echo ""
        echo "Connection details:"
        echo "  Host: localhost"
        echo "  Port: 1883"
        echo "  Authentication: None (allow_anonymous=true)"
        echo ""
        echo "To view logs in real-time:"
        echo "  tail -f $LOG_FILE"
        echo ""
        echo "To stop the broker:"
        echo "  ./mqtt_config/step1.3_stop_broker.sh"
    else
        echo "✗ Failed to start Mosquitto broker"
        echo "Check logs at: $LOG_FILE"
        exit 1
    fi
else
    echo "✗ Failed to start Mosquitto broker (no PID file created)"
    echo "Check logs at: $LOG_FILE"
    exit 1
fi
