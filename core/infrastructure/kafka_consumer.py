"""Kafka consumer implementation."""

import json
import logging
from typing import List, Optional

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

from core.domain.interfaces import IEventConsumer
from core.domain.models import TelemetryEvent

logger = logging.getLogger(__name__)


class KafkaConsumer(IEventConsumer):
    """Kafka consumer implementation using aiokafka."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        auto_offset_reset: str = "earliest",
    ):
        """Initialize Kafka consumer.

        Args:
            bootstrap_servers: Kafka bootstrap servers (comma-separated)
            group_id: Consumer group ID
            auto_offset_reset: Offset reset policy ('earliest' or 'latest')
        """
        self._bootstrap_servers = bootstrap_servers
        self._group_id = group_id
        self._auto_offset_reset = auto_offset_reset
        self._consumer: Optional[AIOKafkaConsumer] = None

    async def start(self) -> None:
        """Start the consumer."""
        if self._consumer is None:
            self._consumer = AIOKafkaConsumer(
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset=self._auto_offset_reset,
                enable_auto_commit=False,  # Manual commit for reliability
            )
            await self._consumer.start()
            logger.info(f"Kafka consumer started (group_id={self._group_id})")

    async def consume_batch(
        self, topic: str, batch_size: int, timeout_seconds: float
    ) -> List[TelemetryEvent]:
        """Consume a batch of events.

        Args:
            topic: Kafka topic to consume from
            batch_size: Maximum batch size
            timeout_seconds: Maximum time to wait for events

        Returns:
            List of telemetry events

        Raises:
            ConsumerError: If consuming fails
        """
        if self._consumer is None:
            await self.start()

        # Subscribe to topic if not already subscribed
        if topic not in self._consumer.subscription():
            self._consumer.subscribe([topic])

        events = []
        import asyncio

        loop = asyncio.get_running_loop()
        end_time = loop.time() + timeout_seconds

        try:
            while len(events) < batch_size:
                remaining_time = end_time - loop.time()
                if remaining_time <= 0:
                    break

                msg_pack = await asyncio.wait_for(
                    self._consumer.getmany(timeout_ms=int(remaining_time * 1000), max_records=batch_size - len(events)),
                    timeout=remaining_time,
                )

                if not msg_pack:
                    break

                for tp, messages in msg_pack.items():
                    for msg in messages:
                        try:
                            event_data = msg.value
                            event = TelemetryEvent(**event_data)
                            events.append(event)
                        except Exception as e:
                            logger.error(f"Failed to deserialize event: {e}")
                            # In production, send to DLQ
                            continue

        except asyncio.TimeoutError:
            pass
        except KafkaError as e:
            raise ConsumerError(f"Failed to consume events: {e}") from e

        return events

    async def commit(self) -> None:
        """Commit the current offset."""
        if self._consumer:
            try:
                await self._consumer.commit()
                logger.debug("Offset committed")
            except KafkaError as e:
                logger.error(f"Failed to commit offset: {e}")
                raise ConsumerError("Failed to commit offset") from e

    async def close(self) -> None:
        """Close the consumer."""
        if self._consumer:
            await self._consumer.stop()
            self._consumer = None
            logger.info("Kafka consumer closed")


class ConsumerError(Exception):
    """Error raised when consuming events fails."""

    pass
