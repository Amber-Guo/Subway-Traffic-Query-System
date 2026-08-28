"""
Debug utility: dump the raw contents of a Redis Stream.

Useful for verifying that the Data Producer is writing messages.

Usage:
    python scripts/read_stream.py [stream_name] [count]
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.redis_stream_client import redis_stream_client  # noqa: E402


def main() -> None:
    stream_name = sys.argv[1] if len(sys.argv) > 1 else os.getenv("STREAM_NAME", "s")
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 10

    messages = redis_stream_client.read_messages(
        stream_name,
        start_id="-",
        end_id="+",
        count=count,
    )

    print(f"Read {len(messages)} messages from stream: {stream_name}")

    for message_id, fields in messages:
        print("Message ID:", message_id)
        print("Fields:", fields)
        print("-" * 50)


if __name__ == "__main__":
    main()
