"""Domain interfaces (ports) for dependency inversion."""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional

from core.domain.models import ProcessedEvent, TelemetryEvent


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


class ICacheRepository(ABC):
    """Interface for cache operations (Redis)."""

    @abstractmethod
    async def increment_counter(
        self, key: str, ttl_seconds: Optional[int] = None
    ) -> int:
        """Increment a counter in cache.

        Args:
            key: Cache key
            ttl_seconds: Optional TTL for the key

        Returns:
            New counter value
        """
        pass

    @abstractmethod
    async def get_counter(self, key: str) -> int:
        """Get counter value from cache.

        Args:
            key: Cache key

        Returns:
            Counter value (0 if key doesn't exist)
        """
        pass

    @abstractmethod
    async def set_aggregation(
        self, key: str, value: dict, ttl_seconds: int
    ) -> None:
        """Set an aggregation value in cache.

        Args:
            key: Cache key
            value: Aggregation data
            ttl_seconds: TTL for the key
        """
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close the cache connection."""
        pass


class IAnalyticsRepository(ABC):
    """Interface for analytical storage (ClickHouse)."""

    @abstractmethod
    async def save_events(self, events: List[ProcessedEvent]) -> None:
        """Save processed events to analytical storage.

        Args:
            events: List of processed events to save

        Raises:
            StorageError: If saving fails
        """
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close the storage connection."""
        pass
