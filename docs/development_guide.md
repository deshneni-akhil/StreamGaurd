# Event Processing Platform Development Guide

This guide provides detailed information for developers working on the event processing platform.

## Development Environment Setup

### Prerequisites

- Go 1.20+
- Docker and Docker Compose
- Make
- Git

### Initial Setup

1. Clone the repository

```bash
git clone <repository-url>
cd event-processing-platform
```

2. Start the local infrastructure

```bash
make local-infra-up
```

3. Build the services

```bash
make build
```

## Development Workflow

### Code Structure

The project follows a standard Go project layout:

- `/cmd`: Entry points for applications
- `/pkg`: Shared libraries and components
- `/internal`: Private application code
- `/configs`: Configuration files
- `/deployments`: Deployment configurations
- `/scripts`: Utility scripts
- `/docs`: Documentation

### Adding a New Feature

1. Create a new branch for your feature

```bash
git checkout -b feature/your-feature-name
```

2. Implement your changes
3. Add tests
4. Run tests locally

```bash
make test
```

5. Submit a pull request

### Running Tests

```bash
# Run all tests
make test

# Run tests with coverage
go test -v ./... -coverprofile=coverage.out
go tool cover -html=coverage.out
```

### Debugging

1. Enable debug logging in the configuration files:

```yaml
log_level: "debug"
```

2. Run services with profiling enabled:

```bash
make run-profile
```

3. Access pprof endpoints:
   - Gateway: http://localhost:8080/debug/pprof/
   - Processor: http://localhost:9091/debug/pprof/

## API Reference

### Event Ingestion API

#### POST /api/v1/events

Submits a single event for processing.

**Request:**

```json
{
  "source": "web",
  "timestamp": "2025-08-13T12:00:00Z",
  "type": "user_login",
  "data": {
    "user_id": "user123",
    "email": "user@example.com",
    "action": "login",
    "ip": "192.168.1.1"
  }
}
```

**Response:**

```json
{
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "message": "Event accepted for processing"
}
```

#### POST /api/v1/events/batch

Submits multiple events for processing.

**Request:**

```json
[
  {
    "source": "web",
    "timestamp": "2025-08-13T12:00:00Z",
    "type": "user_login",
    "data": {
      "user_id": "user123",
      "email": "user@example.com",
      "action": "login",
      "ip": "192.168.1.1"
    }
  },
  {
    "source": "mobile",
    "timestamp": "2025-08-13T12:01:00Z",
    "type": "page_view",
    "data": {
      "user_id": "user456",
      "page": "/home",
      "referrer": "/login"
    }
  }
]
```

**Response:**

```json
{
  "message": "Event batch accepted for processing",
  "count": 2,
  "ids": ["f47ac10b-58cc-4372-a567-0e02b2c3d479", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"]
}
```

## Performance Tuning

### Kafka Tuning

- Adjust the number of partitions based on expected throughput
- Consider increasing replication factor in production
- Set appropriate retention policies

### Cassandra Tuning

- Set appropriate consistency levels (QUORUM for writes, LOCAL_ONE for reads)
- Size clusters appropriately for the expected workload
- Configure compaction strategies

### Elasticsearch Tuning

- Use time-based indices with appropriate rotation
- Configure shards and replicas based on cluster size
- Use ILM (Index Lifecycle Management) for index rotation

### Gateway Tuning

- Adjust batch sizes for optimal throughput
- Configure rate limiting based on capacity
- Tune worker counts for parallel processing

## Monitoring Guidelines

### Key Metrics

1. **Ingestion Rate**
   - Events received per second (total and by source/type)
   - Batch sizes

2. **Latency**
   - Ingestion latency (p50, p95, p99)
   - Storage write latency (p50, p95, p99)
   - End-to-end processing latency

3. **Error Rates**
   - Failed writes
   - Throttled requests
   - Processing failures

### Alerting

Set up alerts for:

- P99 latency exceeding 350ms
- Error rates exceeding 0.1%
- Throughput dropping below expected levels
- Storage space issues
