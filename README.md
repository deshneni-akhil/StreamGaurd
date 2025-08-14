# Cloud-Agnostic Event Processing Platform

A high-performance platform to ingest and analyze up to 100M events/day with a p99 write latency under 350ms, while ensuring strict PII protection and auditability.

## Architecture Overview

![Architecture Diagram](docs/architecture.png)

This platform consists of the following components:

1. **Ingestion Gateway (Go)**: Provides a REST/gRPC API for event ingestion with adaptive batching and rate limiting
2. **Kafka**: Message broker for event streaming and buffering
3. **Event Processor**: Processes events, handles PII redaction, and distributes to storage
4. **Cassandra Cluster**: Primary storage for raw events (PII protected)
5. **Elasticsearch**: Indexed storage for analytics and searching redacted events
6. **Monitoring Stack**: Prometheus and Grafana for observability

## Local Development Setup

### Prerequisites

- Go 1.20+
- Docker and Docker Compose
- Make

### Getting Started
1. Start the local infrastructure

```bash
make local-infra-up
```

This will start Docker containers for:
- Zookeeper
- Kafka
- Cassandra
- Elasticsearch
- Prometheus
- Grafana

2. Build and start the services

```bash
make build
make run
```

3. Verify the setup

```bash
make test
```

4. Generate sample load

```bash
make generate-load
```

### Using the API

The ingestion gateway exposes an API at `http://localhost:8080/api/v1/events`

Example event submission:

```bash
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"source":"test","timestamp":"2025-08-13T12:00:00Z","type":"user_action","data":{"user_id":"user123","email":"user@example.com","action":"login","ip":"192.168.1.1"}}'
```

### Dashboards

- Grafana: http://localhost:3000 (admin/admin)
- Elasticsearch Kibana: http://localhost:5601

## Project Structure

```
├── cmd/                  # Command-line applications
│   ├── gateway/         # Ingestion Gateway
│   ├── processor/       # Event Processor
│   └── tools/           # CLI tools for testing/admin
├── pkg/                 # Shared packages
│   ├── models/          # Data models
│   ├── storage/         # Storage adapters
│   ├── pii/             # PII detection and redaction
│   ├── metrics/         # Metrics collection
│   └── kafka/           # Kafka client utilities
├── internal/            # Private application code
├── deployments/         # Deployment configurations
│   ├── docker/          # Docker Compose files
│   └── kubernetes/      # Kubernetes manifests
├── configs/             # Configuration files
├── docs/                # Documentation
└── scripts/             # Utility scripts
```

## Expected Outcomes

- Successfully ingest events at rates up to 100M events/day (~1,150 events/second)
- Write latency under 350ms for p99
- Complete PII protection with field-level encryption and redaction
- Full audit trail of all operations
- Real-time analytics dashboards
- Horizontal scalability for all components

## Monitoring and Performance

The platform includes comprehensive monitoring:

- Prometheus metrics for all services
- Grafana dashboards for:
  - Ingestion rates and latencies
  - Processing throughput
  - Storage metrics
  - System resources

## Security Considerations

- All PII data is encrypted at rest
- Field-level encryption for sensitive data
- Access control through API tokens
- Audit logging for all operations

