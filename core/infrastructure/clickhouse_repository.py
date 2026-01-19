"""ClickHouse analytics repository implementation."""

import logging
from typing import List, Optional

from clickhouse_connect import get_client
from clickhouse_connect.driver import Client
from clickhouse_connect.driver.exceptions import ClickHouseError

from core.domain.interfaces import IAnalyticsRepository
from core.domain.models import ProcessedEvent

logger = logging.getLogger(__name__)


class ClickHouseRepository(IAnalyticsRepository):
    """ClickHouse implementation of analytics repository."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 9000,
        database: str = "analytics",
        username: str = "default",
        password: str = "",
    ):
        """Initialize ClickHouse repository.

        Args:
            host: ClickHouse host
            port: ClickHouse native port
            database: Database name
            username: Username
            password: Password
        """
        self._host = host
        self._port = port
        self._database = database
        self._username = username
        self._password = password
        self._client: Optional[Client] = None

    async def start(self) -> None:
        """Start the ClickHouse client and ensure table exists."""
        if self._client is None:
            try:
                self._client = get_client(
                    host=self._host,
                    port=self._port,
                    database=self._database,
                    username=self._username,
                    password=self._password,
                )
                await self._ensure_table()
                logger.info(f"ClickHouse client connected to {self._host}:{self._port}")
            except ClickHouseError as e:
                logger.error(f"Failed to connect to ClickHouse: {e}")
                raise

    async def _ensure_table(self) -> None:
        """Ensure the events table exists."""
        create_table_query = """
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id String,
            event_type String,
            timestamp DateTime,
            source String,
            processed_at DateTime,
            metadata String,
            payload String,
            created_at DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (timestamp, event_type, source)
        PARTITION BY toYYYYMM(timestamp)
        TTL timestamp + INTERVAL 1 YEAR
        SETTINGS index_granularity = 8192
        """
        dlq_table_query = """
        CREATE TABLE IF NOT EXISTS dlq_events (
            event_id String,
            event_type String,
            original_timestamp DateTime,
            source String,
            failed_at DateTime DEFAULT now(),
            error_message String,
            original_payload String
        ) ENGINE = MergeTree()
        ORDER BY (failed_at, source)
        PARTITION BY toYYYYMM(failed_at)
        SETTINGS index_granularity = 8192
        """
        try:
            import asyncio

            def _create_tables():
                self._client.command(create_table_query)
                self._client.command(dlq_table_query)

            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, _create_tables)
            logger.info("ClickHouse tables 'processed_events' and 'dlq_events' ensured")
        except ClickHouseError as e:
            logger.error(f"Failed to create tables: {e}")
            raise

    def save_dlq_event(self, dlq_record: dict) -> None:
        """Save a failed event to the Dead Letter Queue (synchronous method).

        Args:
            dlq_record: Dictionary containing DLQ event data

        Raises:
            StorageError: If saving fails
        """
        if self._client is None:
            raise StorageError("ClickHouse client not initialized")

        try:
            self._client.insert(
                "dlq_events",
                [[
                    dlq_record["event_id"],
                    dlq_record["event_type"],
                    dlq_record["original_timestamp"],
                    dlq_record["source"],
                    dlq_record["failed_at"],
                    dlq_record["error_message"],
                    dlq_record["original_payload"],
                ]],
                column_names=[
                    "event_id",
                    "event_type",
                    "original_timestamp",
                    "source",
                    "failed_at",
                    "error_message",
                    "original_payload",
                ],
            )
            logger.debug(f"Saved event {dlq_record['event_id']} to DLQ")
        except ClickHouseError as e:
            logger.error(f"Failed to save DLQ event: {e}")
            raise StorageError(f"Failed to save DLQ event: {e}") from e

    async def save_events(self, events: List[ProcessedEvent]) -> None:
        """Save processed events to ClickHouse in batch.

        Args:
            events: List of processed events to save

        Raises:
            StorageError: If saving fails
        """
        if self._client is None:
            await self.start()

        if not events:
            return

        import json
        import asyncio

        try:
            rows = []
            for event in events:
                rows.append(
                    [
                        str(event.event_id),
                        event.event_type,
                        event.timestamp,
                        event.source,
                        event.processed_at,
                        json.dumps(event.metadata),
                        json.dumps(event.payload),
                    ]
                )

            # Run synchronous ClickHouse insert in executor to avoid blocking event loop
            def _insert():
                self._client.insert(
                    "processed_events",
                    rows,
                    column_names=[
                        "event_id",
                        "event_type",
                        "timestamp",
                        "source",
                        "processed_at",
                        "metadata",
                        "payload",
                    ],
                )

            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, _insert)

            logger.info(f"Saved {len(events)} events to ClickHouse")
        except ClickHouseError as e:
            logger.error(f"Failed to save events to ClickHouse: {e}")
            raise StorageError(f"Failed to save events: {e}") from e

    async def close(self) -> None:
        """Close the ClickHouse connection."""
        if self._client:
            self._client.close()
            self._client = None
            logger.info("ClickHouse client closed")


class StorageError(Exception):
    """Error raised when storage operations fail."""

    pass
