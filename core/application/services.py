"""Application services implementing use cases."""

import logging
from datetime import datetime, timedelta
from typing import List

from core.domain.interfaces import (
    IAnalyticsRepository,
    ICacheRepository,
    IEventProducer,
    IEventConsumer,
)
from core.domain.models import ProcessedEvent, TelemetryEvent
from core.infrastructure.dlq import DeadLetterQueue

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
        dlq: DeadLetterQueue | None = None,
        window_minutes: int = 5,
        max_retries: int = 3,
    ):
        """Initialize the process service.

        Args:
            event_consumer: Event consumer implementation
            cache_repository: Cache repository for hot metrics
            analytics_repository: Analytics repository for OLAP storage
            dlq: Optional Dead Letter Queue for failed events
            window_minutes: Time window in minutes for hot metrics aggregation
            max_retries: Maximum number of retries for failed operations
        """
        self._consumer = event_consumer
        self._cache = cache_repository
        self._analytics = analytics_repository
        self._dlq = dlq
        self._window_minutes = window_minutes
        self._max_retries = max_retries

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
        failed_events = []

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
                failed_events.append((event, str(e), "validation_error"))

        # Update hot metrics in Redis (with retries)
        if processed_events:
            await self._update_hot_metrics_with_retry(processed_events)

        # Save to ClickHouse (with retries)
        successful_events = []
        failed_storage_events = []

        for processed_event in processed_events:
            retry_count = 0
            success = False

            while retry_count < self._max_retries:
                try:
                    await self._analytics.save_events([processed_event])
                    successful_events.append(processed_event)
                    success = True
                    break
                except Exception as e:
                    retry_count += 1
                    logger.warning(
                        f"Failed to save event {processed_event.event_id} "
                        f"(attempt {retry_count}/{self._max_retries}): {e}"
                    )
                    if retry_count >= self._max_retries:
                        # Find original event for DLQ
                        original_event = next(
                            (e for e in events if e.event_id == processed_event.event_id),
                            None
                        )
                        if original_event:
                            failed_storage_events.append((original_event, str(e), "storage_error"))

            if not success and not failed_storage_events:
                # Fallback: try to find original event
                original_event = next(
                    (e for e in events if e.event_id == processed_event.event_id),
                    None
                )
                if original_event:
                    failed_storage_events.append((original_event, "Max retries exceeded", "storage_error"))

        # Send failed events to DLQ
        for event, error_msg, error_type in failed_events + failed_storage_events:
            if self._dlq:
                await self._dlq.send_to_dlq(event, error_msg, error_type)
            else:
                logger.error(f"Event {event.event_id} failed but DLQ not configured: {error_msg}")

        # Commit offset only if we have successful events or if we've sent failures to DLQ
        if successful_events or (self._dlq and failed_storage_events):
            await self._consumer.commit()

        logger.info(
            f"Processed {len(successful_events)} events successfully, "
            f"{len(failed_events + failed_storage_events)} failed"
        )
        return len(successful_events)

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

    async def _update_hot_metrics_with_retry(self, events: List[ProcessedEvent]) -> None:
        """Update hot metrics in Redis with retry logic.

        Args:
            events: List of processed events
        """
        retry_count = 0
        while retry_count < self._max_retries:
            try:
                await self._update_hot_metrics(events)
                return
            except Exception as e:
                retry_count += 1
                logger.warning(
                    f"Failed to update hot metrics (attempt {retry_count}/{self._max_retries}): {e}"
                )
                if retry_count >= self._max_retries:
                    logger.error("Failed to update hot metrics after max retries")
                    # Don't raise - metrics update failure shouldn't stop processing
