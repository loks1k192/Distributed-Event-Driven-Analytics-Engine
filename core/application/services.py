"""Application services implementing use cases."""

import logging
from datetime import datetime, timedelta
from typing import List

from core.domain.interfaces import (
    IAnalyticsRepository,
    ICacheRepository,
    IEventConsumer,
    IEventProducer,
)
from core.domain.models import ProcessedEvent, TelemetryEvent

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


class ProcessService:
    """Application service for processing telemetry events."""

    def __init__(
        self,
        event_consumer: IEventConsumer,
        cache_repository: ICacheRepository,
        analytics_repository: IAnalyticsRepository,
        window_minutes: int = 5,
    ):
        """Initialize the process service.

        Args:
            event_consumer: Event consumer implementation
            cache_repository: Cache repository for hot metrics
            analytics_repository: Analytics repository for OLAP storage
            window_minutes: Time window in minutes for hot metrics aggregation
        """
        self._consumer = event_consumer
        self._cache = cache_repository
        self._analytics = analytics_repository
        self._window_minutes = window_minutes

    async def process_batch(
        self, topic: str, batch_size: int, timeout_seconds: float
    ) -> int:
        """Process a batch of events.

        Args:
            topic: Kafka topic to consume from
            batch_size: Maximum batch size
            timeout_seconds: Timeout for batch collection

        Returns:
            Number of events processed
        """
        events = await self._consumer.consume_batch(topic, batch_size, timeout_seconds)

        if not events:
            return 0

        logger.info(f"Processing batch of {len(events)} events")

        # Convert to processed events
        processed_events = []
        for event in events:
            try:
                processed_event = ProcessedEvent(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    timestamp=event.timestamp,
                    source=event.source,
                    metadata=event.metadata,
                    payload=event.payload,
                )
                processed_events.append(processed_event)
            except Exception as e:
                logger.error(f"Failed to convert event {event.event_id}: {e}")
                continue

        # Update hot metrics in Redis
        if processed_events:
            await self._update_hot_metrics(processed_events)

        # Save to ClickHouse
        if processed_events:
            try:
                await self._analytics.save_events(processed_events)
                await self._consumer.commit()
                logger.info(f"Processed {len(processed_events)} events successfully")
            except Exception as e:
                logger.error(f"Failed to save events: {e}")

        return len(processed_events)

    async def _update_hot_metrics(self, events: List[ProcessedEvent]) -> None:
        """Update hot metrics in Redis.

        Args:
            events: List of processed events
        """
        now = datetime.utcnow()
        window_start = now - timedelta(minutes=self._window_minutes)

        # Aggregate by source and event type
        for event in events:
            # Metric key: source:event_type:window
            metric_key = f"metrics:{event.source}:{event.event_type}:{window_start.isoformat()}"

            # Increment counter with TTL
            ttl = int(timedelta(minutes=self._window_minutes * 2).total_seconds())
            await self._cache.increment_counter(metric_key, ttl_seconds=ttl)

            # Overall event count
            total_key = f"metrics:total:{window_start.isoformat()}"
            await self._cache.increment_counter(total_key, ttl_seconds=ttl)
