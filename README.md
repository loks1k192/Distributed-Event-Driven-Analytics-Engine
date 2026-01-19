# Distributed Event-Driven Analytics Engine

A production-ready, high-performance distributed analytics system built with FastAPI, Kafka, Redis, and ClickHouse. This system demonstrates clean architecture principles, modern Python async patterns, and enterprise-grade observability.

## Architecture Overview

This system follows **Clean Architecture** principles with clear separation of concerns:

```
┌─────────────────────────────────────────────────────────────┐
│                     API Layer (FastAPI)                      │
│  ┌──────────────┐              ┌──────────────┐            │
│  │   Ingestor   │              │   Processor  │            │
│  │   Service    │              │   Service    │            │
│  └──────┬───────┘              └──────┬───────┘            │
└─────────┼──────────────────────────────┼────────────────────┘
          │                              │
┌─────────┼──────────────────────────────┼────────────────────┐
│         │  Application Layer           │                    │
│         │  ┌────────────────────────┐  │                    │
│         │  │  IngestService         │  │                    │
│         │  │  ProcessService        │  │                    │
│         │  └────────────────────────┘  │                    │
└─────────┼──────────────────────────────┼────────────────────┘
          │                              │
┌─────────┼──────────────────────────────┼────────────────────┐
│         │  Domain Layer                │                    │
│         │  ┌────────────────────────┐  │                    │
│         │  │  TelemetryEvent        │  │                    │
│         │  │  ProcessedEvent        │  │                    │
│         │  │  Interfaces (Ports)    │  │                    │
│         │  └────────────────────────┘  │                    │
└─────────┼──────────────────────────────┼────────────────────┘
          │                              │
┌─────────┼──────────────────────────────┼────────────────────┐
│         │  Infrastructure Layer        │                    │
│         ▼                              ▼                    │
│  ┌──────────┐  ┌──────────┐  ┌──────────────┐            │
│  │  Kafka   │  │  Redis   │  │  ClickHouse  │            │
│  │          │  │          │  │              │            │
│  └──────────┘  └──────────┘  └──────────────┘            │
└─────────────────────────────────────────────────────────────┘
```

## Key Features

### 1. **Service 1: Ingestor**
- **High-performance FastAPI endpoint** for receiving telemetry data
- **Pydantic v2 validation** for type-safe data processing
- **Kafka producer** with retry logic and error handling
- **Rate limiting** (configurable, default 10,000 req/min)
- **Request logging** middleware
- **Batch ingestion** support for high-throughput scenarios
- **Prometheus metrics** for monitoring

### 2. **Service 2: Processor**
- **Async Kafka consumer** with batch processing
- **Hot metrics aggregation** in Redis (5-minute sliding windows)
- **OLAP storage** in ClickHouse for long-term analytics
- **Dead Letter Queue (DLQ)** for failed event handling
- **Retry logic** with exponential backoff
- **Graceful shutdown** with Python 3.12 TaskGroups
- **Prometheus metrics** for processing stats

### 3. **Reliability**
- **Retry mechanisms** for Kafka, Redis, and ClickHouse operations
- **Dead Letter Queue** for events that fail processing after max retries
- **Connection pooling** and proper resource cleanup
- **Graceful shutdown** handling

### 4. **Observability**
- **Prometheus metrics** endpoints (`/metrics`)
- **Structured logging** with configurable levels
- **Health check** endpoints (`/health`)
- **Latency tracking** for ingestion and processing

## Tech Stack

- **Framework**: FastAPI (Async)
- **Message Broker**: Apache Kafka (via aiokafka)
- **Cache**: Redis (for real-time aggregations)
- **Analytics DB**: ClickHouse (for OLAP)
- **Validation**: Pydantic v2
- **Monitoring**: Prometheus
- **Containerization**: Docker & Docker Compose
- **Python**: 3.12+ (using TaskGroups and modern async patterns)

## Project Structure

```
distributed-event-driven-analytics-engine/
├── core/                          # Core domain and business logic
│   ├── domain/                    # Domain layer
│   │   ├── models.py              # Domain models (TelemetryEvent, etc.)
│   │   └── interfaces.py          # Port interfaces (dependency inversion)
│   ├── application/               # Application layer
│   │   └── services.py            # Use cases (IngestService, ProcessService)
│   └── infrastructure/            # Infrastructure layer
│       ├── kafka_producer.py      # Kafka producer implementation
│       ├── kafka_consumer.py      # Kafka consumer implementation
│       ├── redis_repository.py    # Redis cache implementation
│       ├── clickhouse_repository.py # ClickHouse storage implementation
│       └── dlq.py                 # Dead Letter Queue implementation
├── services/                      # Service implementations
│   ├── ingestor/                  # Ingestor service
│   │   └── main.py                # FastAPI app with rate limiting, logging
│   └── processor/                 # Processor service
│       └── main.py                # Kafka consumer + processing logic
├── infra/                         # Infrastructure configuration
│   ├── clickhouse/
│   │   └── init.sql               # ClickHouse schema initialization
│   └── prometheus/
│       └── prometheus.yml         # Prometheus configuration
├── docker-compose.yml             # All services orchestration
├── Dockerfile.ingestor            # Ingestor service container
├── Dockerfile.processor           # Processor service container
├── requirements.txt               # Python dependencies
└── README.md                      # This file
```

## Quick Start

### Prerequisites

- Docker and Docker Compose
- (Optional) Python 3.12+ for local development

### Running the System

1. **Clone and navigate to the project:**
   ```bash
   cd distributed-event-driven-analytics-engine
   ```

2. **Start all services:**
   ```bash
   docker-compose up -d
   ```

   This will start:
   - Zookeeper (port 2181)
   - Kafka (ports 9092, 9093)
   - Redis (port 6379)
   - ClickHouse (ports 8123, 9000)
   - Ingestor service (port 8000)
   - Processor service (port 8001)
   - Prometheus (port 9090)

3. **Verify services are running:**
   ```bash
   docker-compose ps
   ```

4. **Check service health:**
   ```bash
   curl http://localhost:8000/health  # Ingestor
   curl http://localhost:8001/health  # Processor
   ```

### Sending Test Events

**Single Event:**
```bash
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "metric",
    "source": "test-service",
    "payload": {"cpu_usage": 75.5, "memory_usage": 60.2},
    "metadata": {"environment": "production"}
  }'
```

**Batch Events:**
```bash
curl -X POST http://localhost:8000/events/batch \
  -H "Content-Type: application/json" \
  -d '[
    {
      "event_type": "metric",
      "source": "service-a",
      "payload": {"metric": "requests_per_second", "value": 100}
    },
    {
      "event_type": "log",
      "source": "service-b",
      "payload": {"level": "info", "message": "Application started"}
    }
  ]'
```

### Monitoring

**Prometheus Metrics:**
- Ingestor: http://localhost:8000/metrics
- Processor: http://localhost:8001/metrics
- Prometheus UI: http://localhost:9090

**Key Metrics:**
- `events_ingested_total` - Total events ingested (by event_type)
- `ingestion_latency_seconds` - Ingestion latency histogram
- `events_processed_total` - Total events processed (by event_type)
- `processing_latency_seconds` - Processing latency histogram
- `batch_size_current` - Current batch size being processed

## Scaling Strategy

### Horizontal Scaling

1. **Ingestor Service:**
   - **Stateless**: Can run multiple instances behind a load balancer
   - **Kafka Partitioning**: Events are distributed across Kafka partitions
   - Scale: `docker-compose up -d --scale ingestor=3`

2. **Processor Service:**
   - **Consumer Groups**: Multiple instances form a consumer group
   - **Kafka Partition Assignment**: Kafka automatically distributes partitions
   - Scale: `docker-compose up -d --scale processor=5`

3. **Kafka:**
   - Increase partition count for the topic
   - Add more Kafka brokers for higher throughput

4. **Redis:**
   - Use Redis Cluster for distributed caching
   - Configure replication for high availability

5. **ClickHouse:**
   - Use ClickHouse Cluster for distributed storage
   - Partition tables by time for better query performance

### Vertical Scaling

- Increase container resources (CPU/memory) in `docker-compose.yml`
- Tune Kafka batch sizes and consumer group settings
- Adjust Redis and ClickHouse memory limits

### Performance Tuning

**Environment Variables:**
```bash
# Ingestor
RATE_LIMIT_PER_MINUTE=20000  # Increase rate limit
KAFKA_TOPIC=telemetry-events

# Processor
BATCH_SIZE=500               # Larger batches
BATCH_TIMEOUT_SECONDS=10     # Longer timeout
METRICS_WINDOW_MINUTES=5     # Aggregation window
MAX_RETRIES=5                # Retry attempts
```

## Development

### Local Development (without Docker)

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Start infrastructure manually:**
   - Kafka (port 9092)
   - Redis (port 6379)
   - ClickHouse (port 9000)

3. **Run services:**
   ```bash
   # Terminal 1: Ingestor
   export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   python -m uvicorn services.ingestor.main:app --port 8000

   # Terminal 2: Processor
   export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   export REDIS_HOST=localhost
   export CLICKHOUSE_HOST=localhost
   python -m uvicorn services.processor.main:app --port 8001
   ```

### Running Tests

```bash
pytest tests/ -v --cov=core --cov=services
```

## Configuration

### Environment Variables

**Ingestor Service:**
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka brokers (default: `kafka:29092`)
- `KAFKA_TOPIC` - Kafka topic name (default: `telemetry-events`)
- `REDIS_HOST` - Redis host (default: `redis`)
- `REDIS_PORT` - Redis port (default: `6379`)
- `RATE_LIMIT_PER_MINUTE` - Rate limit (default: `10000`)
- `LOG_LEVEL` - Logging level (default: `INFO`)
- `PORT` - Service port (default: `8000`)

**Processor Service:**
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka brokers (default: `kafka:29092`)
- `KAFKA_TOPIC` - Kafka topic name (default: `telemetry-events`)
- `KAFKA_GROUP_ID` - Consumer group ID (default: `analytics-processor`)
- `REDIS_HOST` - Redis host (default: `redis`)
- `REDIS_PORT` - Redis port (default: `6379`)
- `CLICKHOUSE_HOST` - ClickHouse host (default: `clickhouse`)
- `CLICKHOUSE_PORT` - ClickHouse native port (default: `9000`)
- `CLICKHOUSE_DB` - ClickHouse database (default: `analytics`)
- `BATCH_SIZE` - Batch processing size (default: `100`)
- `BATCH_TIMEOUT_SECONDS` - Batch timeout (default: `5.0`)
- `METRICS_WINDOW_MINUTES` - Metrics aggregation window (default: `5`)
- `MAX_RETRIES` - Max retry attempts (default: `3`)
- `LOG_LEVEL` - Logging level (default: `INFO`)
- `PORT` - Service port (default: `8001`)

## Data Flow

1. **Ingestion:**
   - Client sends telemetry event → Ingestor validates with Pydantic → Produces to Kafka topic

2. **Processing:**
   - Processor consumes batch from Kafka → Updates Redis metrics → Saves to ClickHouse → Commits offset

3. **Failure Handling:**
   - Failed events (after max retries) → Sent to Dead Letter Queue (ClickHouse `dlq_events` table)

4. **Metrics:**
   - Hot metrics stored in Redis (TTL-based, 5-minute windows)
   - Historical data in ClickHouse (partitioned by month, 1-year retention)

## Querying Data

### Redis (Hot Metrics)
```bash
redis-cli
> KEYS metrics:*
> GET metrics:total:2024-01-01T12:00:00
```

### ClickHouse (Historical Analytics)
```bash
# Connect to ClickHouse
clickhouse-client --host localhost

# Query processed events
SELECT 
    event_type,
    source,
    count() as event_count,
    toStartOfHour(timestamp) as hour
FROM processed_events
WHERE timestamp >= now() - INTERVAL 1 DAY
GROUP BY event_type, source, hour
ORDER BY hour DESC;

# Query DLQ events
SELECT * FROM dlq_events 
WHERE failed_at >= now() - INTERVAL 7 DAY
ORDER BY failed_at DESC;
```

## Clean Architecture Benefits

- **Dependency Inversion**: Core business logic depends on interfaces, not implementations
- **Testability**: Easy to mock infrastructure dependencies
- **Flexibility**: Swap Kafka for RabbitMQ, Redis for Memcached, etc.
- **Maintainability**: Clear boundaries and single responsibility
- **Scalability**: Services can be independently scaled and deployed

## Production Considerations

1. **Security:**
   - Add authentication/authorization to API endpoints
   - Use SSL/TLS for Kafka and database connections
   - Implement secrets management (e.g., HashiCorp Vault)

2. **Monitoring:**
   - Add distributed tracing (e.g., OpenTelemetry)
   - Set up Grafana dashboards for Prometheus metrics
   - Configure alerting rules

3. **High Availability:**
   - Use Kafka replication (multiple brokers)
   - Redis Sentinel or Cluster
   - ClickHouse replication/clustering

4. **Resource Limits:**
   - Set appropriate CPU/memory limits in docker-compose
   - Configure Kafka retention policies
   - Monitor disk usage for ClickHouse

## License

This project is provided as-is for demonstration purposes.

## Contributing

This is an architectural reference implementation. Contributions should maintain clean architecture principles and include:
- Type hints
- Docstrings
- Tests
- Documentation updates
