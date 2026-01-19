"""Main application entry point for the Ingestor service."""

import asyncio
import logging
import os
import signal
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, generate_latest, REGISTRY
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from core.domain.models import TelemetryEvent
from core.infrastructure.kafka_producer import KafkaProducer
from core.application.services import IngestService

# Configure logging
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Prometheus metrics
events_ingested = Counter(
    "events_ingested_total", "Total number of events ingested", ["event_type"]
)
ingestion_latency = Histogram(
    "ingestion_latency_seconds", "Event ingestion latency in seconds"
)
ingestion_errors = Counter(
    "ingestion_errors_total", "Total number of ingestion errors", ["error_type"]
)

# Global service instance
ingest_service: IngestService | None = None
producer: KafkaProducer | None = None


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Middleware for rate limiting using sliding window."""

    def __init__(self, app, requests_per_minute: int = 10000):
        super().__init__(app)
        self.requests_per_minute = requests_per_minute
        self.request_timestamps = []

    async def dispatch(self, request: Request, call_next):
        """Check rate limit before processing request."""
        if request.url.path == "/metrics" or request.url.path == "/health":
            return await call_next(request)

        loop = asyncio.get_running_loop()
        now = loop.time()
        minute_ago = now - 60

        # Clean old timestamps
        self.request_timestamps = [
            ts for ts in self.request_timestamps if ts > minute_ago
        ]

        if len(self.request_timestamps) >= self.requests_per_minute:
            ingestion_errors.labels(error_type="rate_limit_exceeded").inc()
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={"error": "Rate limit exceeded"},
            )

        self.request_timestamps.append(now)
        return await call_next(request)


class LoggingMiddleware(BaseHTTPMiddleware):
    """Middleware for request logging."""

    async def dispatch(self, request: Request, call_next):
        """Log request details."""
        loop = asyncio.get_running_loop()
        start_time = loop.time()
        response = await call_next(request)
        process_time = loop.time() - start_time

        logger.info(
            f"{request.method} {request.url.path} - "
            f"Status: {response.status_code} - "
            f"Time: {process_time:.3f}s"
        )
        return response


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown."""
    global ingest_service, producer

    # Startup
    logger.info("Starting Ingestor service...")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "telemetry-events")

    producer = KafkaProducer(bootstrap_servers=kafka_bootstrap)
    await producer.start()

    ingest_service = IngestService(event_producer=producer, topic=topic)
    logger.info("Ingestor service started successfully")

    yield

    # Shutdown
    logger.info("Shutting down Ingestor service...")
    if producer:
        await producer.close()
    logger.info("Ingestor service shut down")


app = FastAPI(
    title="Telemetry Ingestor Service",
    description="High-performance service for ingesting telemetry events",
    version="1.0.0",
    lifespan=lifespan,
)

# Add middlewares
rate_limit_per_minute = int(os.getenv("RATE_LIMIT_PER_MINUTE", "10000"))
app.add_middleware(RateLimitMiddleware, requests_per_minute=rate_limit_per_minute)
app.add_middleware(LoggingMiddleware)


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {"status": "healthy", "service": "ingestor"}


@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint."""
    return Response(content=generate_latest(REGISTRY), media_type="text/plain")


@app.post("/events", status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(event: TelemetryEvent):
    """Ingest a telemetry event.

    Args:
        event: Telemetry event data

    Returns:
        Confirmation response with event ID
    """
    if ingest_service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not ready",
        )

    with ingestion_latency.time():
        try:
            await ingest_service.ingest_event(event)
            events_ingested.labels(event_type=event.event_type).inc()
            return {
                "status": "accepted",
                "event_id": str(event.event_id),
                "message": "Event queued for processing",
            }
        except Exception as e:
            ingestion_errors.labels(error_type=type(e).__name__).inc()
            logger.error(f"Failed to ingest event {event.event_id}: {e}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Failed to ingest event: {str(e)}",
            ) from e


@app.post("/events/batch", status_code=status.HTTP_202_ACCEPTED)
async def ingest_events_batch(events: list[TelemetryEvent]):
    """Ingest multiple telemetry events in batch.

    Args:
        events: List of telemetry events

    Returns:
        Confirmation response with event IDs
    """
    if ingest_service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not ready",
        )

    if len(events) > 1000:  # Limit batch size
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Batch size exceeds maximum of 1000 events",
        )

    processed = []
    failed = []

    async def process_event(event: TelemetryEvent):
        try:
            with ingestion_latency.time():
                await ingest_service.ingest_event(event)
                events_ingested.labels(event_type=event.event_type).inc()
                processed.append(str(event.event_id))
        except Exception as e:
            ingestion_errors.labels(error_type=type(e).__name__).inc()
            logger.error(f"Failed to ingest event {event.event_id}: {e}")
            failed.append({"event_id": str(event.event_id), "error": str(e)})

    # Process events concurrently using TaskGroup (Python 3.11+)
    async with asyncio.TaskGroup() as tg:
        for event in events:
            tg.create_task(process_event(event))

    return {
        "status": "accepted",
        "processed": len(processed),
        "failed": len(failed),
        "event_ids": processed,
        "failures": failed,
    }


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
