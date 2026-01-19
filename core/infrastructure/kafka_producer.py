"""Kafka producer implementation."""

import json
import logging
from typing import Optional

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from core.domain.interfaces import IEventProducer
from core.domain.models import TelemetryEvent

logger = logging.getLogger(__name__)


class KafkaProducer(IEventProducer):
    """Kafka producer implementation using aiokafka."""

    def __init__(self, bootstrap_servers: str, retry_attempts: int = 3):
        """Initialize Kafka producer.

        Args:
            bootstrap_servers: Kafka bootstrap servers (comma-separated)
            retry_attempts: Number of retry attempts for failed operations
        """
        self._bootstrap_servers = bootstrap_servers
        self._retry_attempts = retry_attempts
        self._producer: Optional[AIOKafkaProducer] = None

    async def start(self) -> None:
        """Start the producer."""
        if self._producer is None:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retry_backoff_ms=1000,
                max_block_ms=5000,
            )
            await self._producer.start()
            logger.info("Kafka producer started")

    async def produce(self, event: TelemetryEvent, topic: str) -> None:
        """Produce an event to Kafka with retries.

        Args:
            event: The telemetry event to produce
            topic: The Kafka topic name

        Raises:
            ProducerError: If producing fails after retries
        """
        if self._producer is None:
            await self.start()

        event_dict = event.model_dump(mode="json")
        event_dict["timestamp"] = event.timestamp.isoformat()
        event_dict["event_id"] = str(event.event_id)

        last_error = None
        for attempt in range(self._retry_attempts):
            try:
                await self._producer.send_and_wait(topic, event_dict)
                logger.debug(f"Event {event.event_id} produced to topic {topic}")
                return
            except KafkaError as e:
                last_error = e
                logger.warning(
                    f"Failed to produce event {event.event_id} (attempt {attempt + 1}/{self._retry_attempts}): {e}"
                )
                if attempt == self._retry_attempts - 1:
                    raise ProducerError(f"Failed to produce event after {self._retry_attempts} attempts") from e

    async def close(self) -> None:
        """Close the producer."""
        if self._producer:
            await self._producer.stop()
            self._producer = None
            logger.info("Kafka producer closed")


class ProducerError(Exception):
    """Error raised when producing events fails."""

    pass
