"""Application services implementing use cases."""

import logging

from core.domain.interfaces import IEventProducer
from core.domain.models import TelemetryEvent

logger = logging.getLogger(__name__)


class IngestService:
    """Application service for ingesting telemetry events."""

    def __init__(self, event_producer: IEventProducer, topic: str):
        """Initialize the ingest service.

        Args:
            event_producer: Event producer implementation
            topic: Kafka topic for events
        """
        self._producer = event_producer
        self._topic = topic

    async def ingest_event(self, event: TelemetryEvent) -> None:
        """Ingest a telemetry event.

        Args:
            event: The telemetry event to ingest

        Raises:
            ProducerError: If producing to Kafka fails
        """
        logger.debug(f"Ingesting event {event.event_id} of type {event.event_type}")
        await self._producer.produce(event, self._topic)
        logger.info(f"Successfully ingested event {event.event_id}")
