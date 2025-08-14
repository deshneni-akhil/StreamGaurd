#!/bin/bash

# This script starts all the services required for the event processing platform

# Exit on error
set -e

# Check if binaries exist
if [ ! -f "./bin/gateway" ] || [ ! -f "./bin/processor" ]; then
  echo "Error: Gateway or processor binary not found."
  echo "Please run 'make build' first."
  exit 1
 fi

# Create log directory
mkdir -p logs

# Start Gateway in background
echo "Starting Gateway..."
./bin/gateway --config configs/gateway.yaml > logs/gateway.log 2>&1 &
GATEWAY_PID=$!
echo "Gateway started with PID: $GATEWAY_PID"

# Start Processor in background
echo "Starting Processor..."
./bin/processor --config configs/processor.yaml > logs/processor.log 2>&1 &
PROCESSOR_PID=$!
echo "Processor started with PID: $PROCESSOR_PID"

# Save PIDs to file for later shutdown
echo "$GATEWAY_PID" > logs/gateway.pid
echo "$PROCESSOR_PID" > logs/processor.pid

echo "All services started. Use ./scripts/stop_services.sh to stop them."
echo "Check logs in the logs/ directory for output."
