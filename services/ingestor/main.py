"""Main application entry point for the Ingestor service."""

import logging
import os

from fastapi import FastAPI, HTTPException, status
from fastapi.responses import Response
from prometheus_client import Counter, Histogram, generate_latest, REGISTRY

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

app = FastAPI(
    title="Telemetry Ingestor Service",
    description="High-performance service for ingesting telemetry events",
    version="1.0.0",
)

# Initialize on startup
@app.on_event("startup")
async def startup():
    global ingest_service, producer
    logger.info("Starting Ingestor service...")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "telemetry-events")

    producer = KafkaProducer(bootstrap_servers=kafka_bootstrap)
    await producer.start()

    ingest_service = IngestService(event_producer=producer, topic=topic)
    logger.info("Ingestor service started successfully")

@app.on_event("shutdown")
async def shutdown():
    global producer
    logger.info("Shutting down Ingestor service...")
    if producer:
        await producer.close()
    logger.info("Ingestor service shut down")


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


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
