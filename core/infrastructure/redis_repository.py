"""Redis cache repository implementation."""

import json
import logging
from typing import Optional

import redis.asyncio as aioredis
from redis.asyncio import Redis
from redis.exceptions import RedisError

from core.domain.interfaces import ICacheRepository

logger = logging.getLogger(__name__)


class RedisRepository(ICacheRepository):
    """Redis implementation of cache repository."""

    def __init__(self, host: str = "localhost", port: int = 6379, db: int = 0):
        """Initialize Redis repository.

        Args:
            host: Redis host
            port: Redis port
            db: Redis database number
        """
        self._host = host
        self._port = port
        self._db = db
        self._client: Optional[Redis] = None

    async def start(self) -> None:
        """Start the Redis client."""
        if self._client is None:
            self._client = aioredis.Redis(
                host=self._host, port=self._port, db=self._db, decode_responses=False
            )
            try:
                await self._client.ping()
                logger.info(f"Redis client connected to {self._host}:{self._port}")
            except RedisError as e:
                logger.error(f"Failed to connect to Redis: {e}")
                raise

    async def increment_counter(
        self, key: str, ttl_seconds: Optional[int] = None
    ) -> int:
        """Increment a counter in Redis.

        Args:
            key: Cache key
            ttl_seconds: Optional TTL for the key

        Returns:
            New counter value
        """
        if self._client is None:
            await self.start()

        try:
            pipe = self._client.pipeline()
            pipe.incr(key.encode())
            if ttl_seconds:
                pipe.expire(key.encode(), ttl_seconds)
            results = await pipe.execute()
            return results[0]
        except RedisError as e:
            logger.error(f"Failed to increment counter {key}: {e}")
            raise

    async def get_counter(self, key: str) -> int:
        """Get counter value from Redis.

        Args:
            key: Cache key

        Returns:
            Counter value (0 if key doesn't exist)
        """
        if self._client is None:
            await self.start()

        try:
            value = await self._client.get(key.encode())
            return int(value) if value else 0
        except (RedisError, ValueError) as e:
            logger.error(f"Failed to get counter {key}: {e}")
            return 0

    async def set_aggregation(
        self, key: str, value: dict, ttl_seconds: int
    ) -> None:
        """Set an aggregation value in Redis.

        Args:
            key: Cache key
            value: Aggregation data
            ttl_seconds: TTL for the key
        """
        if self._client is None:
            await self.start()

        try:
            await self._client.setex(
                key.encode(), ttl_seconds, json.dumps(value).encode()
            )
        except RedisError as e:
            logger.error(f"Failed to set aggregation {key}: {e}")
            raise

    async def close(self) -> None:
        """Close the Redis connection."""
        if self._client:
            await self._client.close()
            self._client = None
            logger.info("Redis client closed")
