"""
Redis Stream client for the Subway Traffic Query System.

Responsibilities:
    * Write GTFS-realtime vehicle messages into a Redis Stream (producer side).
    * Consume messages through a consumer group with explicit acknowledgement
      (consumer side).
    * Provide a small JSON cache layer used by the Query API service to serve
      frequently accessed data faster (reduces query latency).

Requirements:
    pip install redis

Environment variables (loaded via python-dotenv):
    REDIS_HOST      (default: localhost)
    REDIS_PORT      (default: 6379)
    REDIS_DB        (default: 0)
    REDIS_PASSWORD  (default: None)
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict, List, Optional, Tuple

import redis

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

# A message returned by Redis Streams: (message_id, fields)
StreamMessage = Tuple[str, Dict[str, str]]


class RedisStreamClient:
    """Thin, typed wrapper around the redis-py client for Streams + caching."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        decode_responses: bool = True,
    ) -> None:
        self.host = host
        self.port = port
        self.db = db
        self.password = password
        self.client = redis.Redis(
            host=host,
            port=port,
            db=db,
            password=password,
            decode_responses=decode_responses,
            socket_connect_timeout=2,
        )

    # ------------------------------------------------------------------
    # Streams: write
    # ------------------------------------------------------------------
    @staticmethod
    def _prepare_fields(message: Dict[str, Any]) -> Dict[str, str]:
        """
        Convert all message values to strings before writing to Redis Stream.

        Redis Stream fields are simple string key-value pairs, so numbers,
        booleans etc. are stringified here. ``None`` values are dropped.
        """
        prepared: Dict[str, str] = {}

        for key, value in message.items():
            if value is None:
                continue
            prepared[str(key)] = str(value)

        return prepared

    def add_message(
        self,
        stream_name: str,
        message: Dict[str, Any],
        max_length: Optional[int] = None,
    ) -> str:
        """
        Append one message to a Redis Stream.

        Example:
            add_message("s", {"trip_id": "A001", "route_id": "A"})

        Returns:
            The Redis Stream message ID, e.g. "1710000000000-0".
        """
        fields = self._prepare_fields(message)

        return self.client.xadd(
            name=stream_name,
            fields=fields,
            maxlen=max_length,
            approximate=True if max_length else False,
        )

    # ------------------------------------------------------------------
    # Streams: read
    # ------------------------------------------------------------------
    def read_messages(
        self,
        stream_name: str,
        start_id: str = "-",
        end_id: str = "+",
        count: Optional[int] = None,
    ) -> List[StreamMessage]:
        """Read existing messages from a stream by range (non-destructive)."""
        return self.client.xrange(
            name=stream_name,
            min=start_id,
            max=end_id,
            count=count,
        )

    def read_new_messages(
        self,
        stream_name: str,
        last_id: str = "$",
        count: Optional[int] = None,
        block_ms: Optional[int] = 5000,
    ) -> List[StreamMessage]:
        """
        Read new messages using XREAD (non-group).

        ``last_id="$"`` only returns messages added after this call starts;
        use ``last_id="0-0"`` to read from the beginning.
        """
        response = self.client.xread(
            streams={stream_name: last_id},
            count=count,
            block=block_ms,
        )

        if not response:
            return []

        # response format: [(stream_name, [(message_id, fields), ...])]
        return response[0][1]

    def delete_message(self, stream_name: str, message_id: str) -> int:
        """Delete one message from a Redis Stream. Returns deleted count."""
        return self.client.xdel(stream_name, message_id)

    # ------------------------------------------------------------------
    # Streams: consumer groups
    # ------------------------------------------------------------------
    def create_consumer_group(
        self,
        stream_name: str,
        group_name: str,
        start_id: str = "0-0",
    ) -> None:
        """
        Create a Redis Stream consumer group (idempotent).

        ``start_id="0-0"`` lets the group consume already-existing messages;
        ``start_id="$"`` only consumes messages added after creation.
        """
        try:
            self.client.xgroup_create(
                name=stream_name,
                groupname=group_name,
                id=start_id,
                mkstream=True,
            )
            print(
                f"[redis] consumer group '{group_name}' created "
                f"for stream '{stream_name}'"
            )
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                print(
                    f"[redis] consumer group '{group_name}' already exists "
                    f"for stream '{stream_name}'"
                )
            else:
                raise

    def consume_messages(
        self,
        stream_name: str,
        group_name: str,
        consumer_name: str,
        count: int = 10,
        block_ms: int = 1000,
    ) -> List[StreamMessage]:
        """
        Consume messages using XREADGROUP.

        Consumed messages are delivered to this consumer and must be
        acknowledged with :meth:`acknowledge_message` after processing.
        """
        response = self.client.xreadgroup(
            groupname=group_name,
            consumername=consumer_name,
            streams={stream_name: ">"},
            count=count,
            block=block_ms,
        )

        if not response:
            return []

        return response[0][1]

    def acknowledge_message(
        self,
        stream_name: str,
        group_name: str,
        message_id: str,
    ) -> int:
        """Acknowledge one message (XACK) after successful processing."""
        return self.client.xack(stream_name, group_name, message_id)

    def pending_message_count(
        self,
        stream_name: str,
        group_name: str,
    ) -> int:
        """Number of pending (unacknowledged) messages in the group."""
        try:
            return int(self.client.xpending(stream_name, group_name)["pending"])
        except redis.exceptions.ResponseError:
            return 0

    # ------------------------------------------------------------------
    # Cache helpers (used by the Query API service)
    # ------------------------------------------------------------------
    def cache_set(
        self,
        key: str,
        value: Any,
        ttl_seconds: int = 30,
    ) -> None:
        """Serialize ``value`` to JSON and store it in Redis with a TTL."""
        self.client.set(
            name=f"cache:{key}",
            value=json.dumps(value, ensure_ascii=False),
            ex=ttl_seconds,
        )

    def cache_get(self, key: str) -> Optional[Any]:
        """Return the deserialized cached value, or ``None`` on a miss."""
        raw = self.client.get(f"cache:{key}")
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None

    def cache_delete(self, key: str) -> int:
        """Delete one cache entry (mainly useful for tests)."""
        return self.client.delete(f"cache:{key}")

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------
    def ping(self) -> bool:
        """Return ``True`` if the Redis server responds to PING."""
        try:
            return bool(self.client.ping())
        except redis.RedisError:
            return False


# Module-level shared client. Environment variables are read lazily here so
# that importing this module does not require a running Redis server.
redis_stream_client = RedisStreamClient(
    host=os.getenv("REDIS_HOST", "localhost"),
    port=int(os.getenv("REDIS_PORT", "6379")),
    db=int(os.getenv("REDIS_DB", "0")),
    password=os.getenv("REDIS_PASSWORD"),
)


if __name__ == "__main__":
    demo_stream = "demo_stream"

    message_id = redis_stream_client.add_message(
        demo_stream,
        {"event": "user_created", "user_id": 1, "name": "Richard"},
    )
    print("Added message ID:", message_id)

    print("\nAll messages:")
    for msg_id, fields in redis_stream_client.read_messages(demo_stream):
        print(msg_id, fields)

    print("\nRead from beginning with XREAD:")
    for msg_id, fields in redis_stream_client.read_new_messages(
        demo_stream, last_id="0-0", count=10
    ):
        print(msg_id, fields)
