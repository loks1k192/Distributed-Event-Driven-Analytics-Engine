"""Main application entry point for the Processor service."""

import asyncio
import logging
import os
import signal
from contextlib import asynccontextmanager

from fastapi import FastAPI, status
from fastapi.responses import Response
from prometheus_client import Counter, Histogram, Gauge, generate_latest, REGISTRY

from core.domain.interfaces import (
    ICacheRepository,
    IAnalyticsRepository,
    IEventConsumer,
)
from core.infrastructure.kafka_consumer import KafkaConsumer
from core.infrastructure.redis_repository import RedisRepository
from core.infrastructure.clickhouse_repository import ClickHouseRepository
from core.infrastructure.dlq import DeadLetterQueue
from core.application.services import ProcessService

# Configure logging
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Prometheus metrics
events_processed = Counter(
    "events_processed_total", "Total number of events processed", ["event_type"]
)
processing_latency = Histogram(
    "processing_latency_seconds", "Event processing latency in seconds"
)
processing_errors = Counter(
    "processing_errors_total", "Total number of processing errors", ["error_type"]
)
batch_size_gauge = Gauge(
    "batch_size_current", "Current batch size being processed"
)
redis_errors = Counter(
    "redis_errors_total", "Total number of Redis errors"
)
clickhouse_errors = Counter(
    "clickhouse_errors_total", "Total number of ClickHouse errors"
)

# Global service instances
process_service: ProcessService | None = None
consumer: IEventConsumer | None = None
cache_repository: ICacheRepository | None = None
analytics_repository: IAnalyticsRepository | None = None

# Processing task
processing_task: asyncio.Task | None = None
shutdown_event = asyncio.Event()


async def process_events_loop():
    """Main event processing loop."""
    global process_service

    if process_service is None:
        logger.error("Process service not initialized")
        return

    kafka_topic = os.getenv("KAFKA_TOPIC", "telemetry-events")
    batch_size = int(os.getenv("BATCH_SIZE", "100"))
    batch_timeout = float(os.getenv("BATCH_TIMEOUT_SECONDS", "5.0"))

    logger.info(
        f"Starting event processing loop (topic={kafka_topic}, "
        f"batch_size={batch_size}, timeout={batch_timeout}s)"
    )

    consecutive_errors = 0
    max_consecutive_errors = 10

    while not shutdown_event.is_set():
        try:
            with processing_latency.time():
                count = await process_service.process_batch(
                    kafka_topic, batch_size, batch_timeout
                )

                if count > 0:
                    batch_size_gauge.set(count)
                    logger.debug(f"Processed batch of {count} events")
                    consecutive_errors = 0
                else:
                    # No events, small delay before next batch
                    await asyncio.sleep(0.1)

        except Exception as e:
            consecutive_errors += 1
            processing_errors.labels(error_type=type(e).__name__).inc()
            logger.error(f"Error processing batch (attempt {consecutive_errors}): {e}")

            if consecutive_errors >= max_consecutive_errors:
                logger.critical(
                    f"Too many consecutive errors ({consecutive_errors}), shutting down"
                )
                shutdown_event.set()
                break

            # Exponential backoff
            await asyncio.sleep(min(2**consecutive_errors, 60))

    logger.info("Event processing loop stopped")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown."""
    global process_service, consumer, cache_repository, analytics_repository, processing_task

    # Startup
    logger.info("Starting Processor service...")
    global process_service, consumer, cache_repository, analytics_repository, processing_task

    logger.info("Starting Processor service...")

    # Initialize Kafka consumer
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_group_id = os.getenv("KAFKA_GROUP_ID", "analytics-processor")
    consumer = KafkaConsumer(
        bootstrap_servers=kafka_bootstrap, group_id=kafka_group_id
    )
    await consumer.start()

    # Initialize Redis repository
    redis_host = os.getenv("REDIS_HOST", "localhost")
    redis_port = int(os.getenv("REDIS_PORT", "6379"))
    cache_repository = RedisRepository(host=redis_host, port=redis_port)
    await cache_repository.start()

    # Initialize ClickHouse repository
    clickhouse_host = os.getenv("CLICKHOUSE_HOST", "localhost")
    clickhouse_port = int(os.getenv("CLICKHOUSE_PORT", "9000"))
    clickhouse_db = os.getenv("CLICKHOUSE_DB", "analytics")
    analytics_repository = ClickHouseRepository(
        host=clickhouse_host, port=clickhouse_port, database=clickhouse_db
    )
    await analytics_repository.start()

    # Initialize DLQ
    dlq = DeadLetterQueue(clickhouse_repo=analytics_repository)

    # Initialize process service
    window_minutes = int(os.getenv("METRICS_WINDOW_MINUTES", "5"))
    max_retries = int(os.getenv("MAX_RETRIES", "3"))
    process_service = ProcessService(
        event_consumer=consumer,
        cache_repository=cache_repository,
        analytics_repository=analytics_repository,
        dlq=dlq,
        window_minutes=window_minutes,
        max_retries=max_retries,
    )

    # Start processing task
    processing_task = asyncio.create_task(process_events_loop())
    logger.info("Processor service started successfully")

@app.on_event("shutdown")
async def shutdown():
    global consumer, cache_repository, analytics_repository, processing_task

    logger.info("Shutting down Processor service...")
    shutdown_event.set()

    # Wait for processing task to complete (with timeout)
    if processing_task:
        try:
            await asyncio.wait_for(processing_task, timeout=30.0)
        except asyncio.TimeoutError:
            logger.warning("Processing task did not stop in time, cancelling...")
            processing_task.cancel()
            try:
                await processing_task
            except asyncio.CancelledError:
                pass

    # Close connections
    if consumer:
        await consumer.close()
    if cache_repository:
        await cache_repository.close()
    if analytics_repository:
        await analytics_repository.close()

    logger.info("Processor service shut down")


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    is_healthy = (
        consumer is not None
        and cache_repository is not None
        and analytics_repository is not None
        and processing_task is not None
        and not processing_task.done()
    )

    status_code = status.HTTP_200_OK if is_healthy else status.HTTP_503_SERVICE_UNAVAILABLE

    return {
        "status": "healthy" if is_healthy else "unhealthy",
        "service": "processor",
        "processing_active": processing_task is not None and not processing_task.done(),
    }


@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint."""
    return Response(content=generate_latest(REGISTRY), media_type="text/plain")


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8001"))
    uvicorn.run(app, host="0.0.0.0", port=port)
