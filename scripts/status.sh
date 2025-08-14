#!/bin/bash

# This script checks the status of all services

echo "Checking service status..."
echo ""

# Check Gateway
if [ -f "logs/gateway.pid" ]; then
  GATEWAY_PID=$(cat logs/gateway.pid)
  if ps -p $GATEWAY_PID > /dev/null; then
    echo "Gateway: Running (PID: $GATEWAY_PID)"
  else
    echo "Gateway: Not running (PID file exists but process is dead)"
  fi
else
  echo "Gateway: Not running (No PID file)"
fi

# Check Processor
if [ -f "logs/processor.pid" ]; then
  PROCESSOR_PID=$(cat logs/processor.pid)
  if ps -p $PROCESSOR_PID > /dev/null; then
    echo "Processor: Running (PID: $PROCESSOR_PID)"
  else
    echo "Processor: Not running (PID file exists but process is dead)"
  fi
else
  echo "Processor: Not running (No PID file)"
fi

echo ""
echo "Checking infrastructure status..."
echo ""

# Check Docker containers
docker-compose -f deployments/docker/docker-compose.yml ps

echo ""
echo "Service health checks:"

# Check Gateway health
echo -n "Gateway: "
curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/health || echo "Not reachable"

# Check Processor health
echo -n "\nProcessor: "
curl -s -o /dev/null -w "%{http_code}" http://localhost:9091/health || echo "Not reachable"

echo -e "\n"
