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

    def __init__(self, bootstrap_servers: str):
        """Initialize Kafka producer.

        Args:
            bootstrap_servers: Kafka bootstrap servers (comma-separated)
        """
        self._bootstrap_servers = bootstrap_servers
        self._producer: Optional[AIOKafkaProducer] = None

    async def start(self) -> None:
        """Start the producer."""
        if self._producer is None:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            await self._producer.start()
            logger.info("Kafka producer started")

    async def produce(self, event: TelemetryEvent, topic: str) -> None:
        """Produce an event to Kafka.

        Args:
            event: The telemetry event to produce
            topic: The Kafka topic name

        Raises:
            ProducerError: If producing fails
        """
        if self._producer is None:
            await self.start()

        event_dict = event.model_dump(mode="json")
        event_dict["timestamp"] = event.timestamp.isoformat()
        event_dict["event_id"] = str(event.event_id)

        try:
            await self._producer.send_and_wait(topic, event_dict)
            logger.debug(f"Event {event.event_id} produced to topic {topic}")
        except KafkaError as e:
            logger.error(f"Failed to produce event {event.event_id}: {e}")
            raise ProducerError(f"Failed to produce event: {e}") from e

    async def close(self) -> None:
        """Close the producer."""
        if self._producer:
            await self._producer.stop()
            self._producer = None
            logger.info("Kafka producer closed")


class ProducerError(Exception):
    """Error raised when producing events fails."""

    pass
