"""Domain interfaces (ports) for dependency inversion."""

from abc import ABC, abstractmethod
from typing import List

from core.domain.models import TelemetryEvent


class IEventProducer(ABC):
    """Interface for event producers (Kafka)."""

    @abstractmethod
    async def produce(self, event: TelemetryEvent, topic: str) -> None:
        """Produce an event to a Kafka topic.

        Args:
            event: The telemetry event to produce
            topic: The Kafka topic name

        Raises:
            ProducerError: If producing fails
        """
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close the producer and release resources."""
        pass


class IEventConsumer(ABC):
    """Interface for event consumers (Kafka)."""

    @abstractmethod
    async def consume_batch(
        self, topic: str, batch_size: int, timeout_seconds: float
    ) -> List[TelemetryEvent]:
        """Consume a batch of events from a Kafka topic.

        Args:
            topic: The Kafka topic name
            batch_size: Maximum number of events to consume
            timeout_seconds: Maximum time to wait for events

        Returns:
            List of telemetry events

        Raises:
            ConsumerError: If consuming fails
        """
        pass

    @abstractmethod
    async def commit(self) -> None:
        """Commit the current offset."""
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close the consumer and release resources."""
        pass
