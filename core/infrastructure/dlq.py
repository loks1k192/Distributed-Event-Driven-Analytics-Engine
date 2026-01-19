"""Dead Letter Queue implementation for failed events."""

import json
import logging
from datetime import datetime
from typing import Dict, Any

from core.domain.models import TelemetryEvent
from core.infrastructure.clickhouse_repository import ClickHouseRepository, StorageError

logger = logging.getLogger(__name__)


class DeadLetterQueue:
    """Dead Letter Queue for storing failed events."""

    def __init__(self, clickhouse_repo: ClickHouseRepository):
        """Initialize DLQ.

        Args:
            clickhouse_repo: ClickHouse repository for persistence
        """
        self._repo = clickhouse_repo

    async def send_to_dlq(
        self, event: TelemetryEvent, error_message: str, error_type: str = "processing_error"
    ) -> None:
        """Send a failed event to the Dead Letter Queue.

        Args:
            event: The failed event
            error_message: Error message describing the failure
            error_type: Type of error (e.g., 'processing_error', 'validation_error')
        """
        try:
            dlq_record = {
                "event_id": str(event.event_id),
                "event_type": event.event_type,
                "original_timestamp": event.timestamp,
                "source": event.source,
                "failed_at": datetime.utcnow(),
                "error_message": f"{error_type}: {error_message}",
                "original_payload": json.dumps({
                    "metadata": event.metadata,
                    "payload": event.payload,
                }),
            }

            # Insert into DLQ table (synchronous operation for ClickHouse)
            # Note: ClickHouse client is synchronous, so we run it in executor
            import asyncio
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._repo.save_dlq_event, dlq_record)
            logger.warning(
                f"Event {event.event_id} sent to DLQ: {error_message}"
            )
        except Exception as e:
            logger.error(f"Failed to send event {event.event_id} to DLQ: {e}")
