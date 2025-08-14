#!/bin/bash

# This script stops all services

# Check if PID files exist
if [ -f "logs/gateway.pid" ]; then
  GATEWAY_PID=$(cat logs/gateway.pid)
  echo "Stopping Gateway (PID: $GATEWAY_PID)..."
  kill -TERM $GATEWAY_PID 2>/dev/null || true
  rm -f logs/gateway.pid
fi

if [ -f "logs/processor.pid" ]; then
  PROCESSOR_PID=$(cat logs/processor.pid)
  echo "Stopping Processor (PID: $PROCESSOR_PID)..."
  kill -TERM $PROCESSOR_PID 2>/dev/null || true
  rm -f logs/processor.pid
fi

echo "All services stopped."
