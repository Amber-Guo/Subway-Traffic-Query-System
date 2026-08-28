"""
Data Consumer service.

Continuously reads messages from the Redis Stream consumer group and persists
the extracted subway vehicle information (trip_id, route_id, timestamp, ...)
into PostgreSQL.

The service exposes a small control API so the worker can be started, stopped
and monitored:

    GET  /            service info
    GET  /health      health check (Redis + PostgreSQL)
    GET  /status      is the consumer worker running?
    POST /start       start the background consumer worker
    POST /stop        stop the background consumer worker

Message flow:
    Redis Stream (group "subway_group", consumer "consumer_1")
        -> parse/coerce fields
        -> INSERT INTO subway_positions (deduplicated by redis_message_id)
        -> XACK the message

Usage:
    python -m consumer_service.app            # or: python consumer_service/app.py
"""
from __future__ import annotations

import logging
import os
import sys
import threading
import time
from typing import Any, Dict, Optional

from dotenv import load_dotenv
from flask import Flask, jsonify

load_dotenv()

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from database import database_client  # noqa: E402
from utils.redis_stream_client import redis_stream_client  # noqa: E402

logger = logging.getLogger("consumer-service")

app = Flask(__name__)

STREAM_NAME = os.getenv("STREAM_NAME", "s")
GROUP_NAME = os.getenv("CONSUMER_GROUP", "subway_group")
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "consumer_1")
BATCH_SIZE = int(os.getenv("CONSUMER_BATCH_SIZE", "10"))
BLOCK_MS = int(os.getenv("CONSUMER_BLOCK_MS", "1000"))
POLL_INTERVAL = float(os.getenv("CONSUMER_POLL_INTERVAL", "1"))

running = False
worker_thread: Optional[threading.Thread] = None

# Numeric columns that come from Redis as strings and must be coerced.
_INT_FIELDS = {"direction_id", "current_stop_sequence", "timestamp"}
_FLOAT_FIELDS = {"latitude", "longitude", "bearing", "odometer", "speed"}


def coerce_position_data(fields: Dict[str, str]) -> Dict[str, Any]:
    """
    Convert the string fields read from a Redis Stream message into the types
    expected by the ``subway_positions`` table (int / float / text / None).
    """
    data: Dict[str, Any] = {}

    for key, raw_value in fields.items():
        if raw_value is None or raw_value == "":
            data[key] = None
        elif key in _INT_FIELDS:
            try:
                data[key] = int(raw_value)
            except ValueError:
                data[key] = None
        elif key in _FLOAT_FIELDS:
            try:
                data[key] = float(raw_value)
            except ValueError:
                data[key] = None
        else:
            data[key] = raw_value

    return data


def process_message(message_id: str, fields: Dict[str, str]) -> bool:
    """
    Persist one Redis message into PostgreSQL and acknowledge it.

    Returns:
        ``True`` if the message was acknowledged, ``False`` otherwise.
    """
    try:
        data = coerce_position_data(dict(fields))
        data["redis_message_id"] = message_id

        row_id = database_client.add_vehicle_position(data)

        if row_id is not None:
            logger.debug(
                "Saved Redis message %s -> PostgreSQL row %s (trip=%s)",
                message_id,
                row_id,
                data.get("trip_id"),
            )
        else:
            logger.info(
                "Redis message %s already persisted (duplicate), skipping.",
                message_id,
            )

        redis_stream_client.acknowledge_message(STREAM_NAME, GROUP_NAME, message_id)
        return True

    except Exception:
        # The message is intentionally NOT acknowledged so it can be retried
        # (it stays in the consumer group's pending list).
        logger.exception("Failed to process Redis message %s", message_id)
        return False


def background_task() -> None:
    """Worker loop: consume from the Redis Stream and persist to PostgreSQL."""
    global running

    redis_stream_client.create_consumer_group(
        stream_name=STREAM_NAME,
        group_name=GROUP_NAME,
        start_id="0-0",
    )

    logger.info("Consumer worker started (group=%s, consumer=%s)", GROUP_NAME, CONSUMER_NAME)

    while running:
        try:
            messages = redis_stream_client.consume_messages(
                stream_name=STREAM_NAME,
                group_name=GROUP_NAME,
                consumer_name=CONSUMER_NAME,
                count=BATCH_SIZE,
                block_ms=BLOCK_MS,
            )
        except Exception:
            logger.exception("Error reading from Redis Stream")
            time.sleep(POLL_INTERVAL)
            continue

        if not messages:
            continue

        for message_id, fields in messages:
            process_message(message_id, fields)

    logger.info("Consumer worker stopped.")


# ----------------------------------------------------------------------
# Control API
# ----------------------------------------------------------------------
@app.route("/")
def home():
    return jsonify(
        {
            "service": "Subway Data Consumer",
            "message": "Consumes GTFS-realtime vehicle messages from Redis Stream "
                       "and persists them into PostgreSQL.",
            "endpoints": {
                "GET /health": "health check",
                "GET /status": "worker status",
                "POST /start": "start the consumer worker",
                "POST /stop": "stop the consumer worker",
            },
        }
    )


@app.route("/health")
def health():
    redis_ok = redis_stream_client.ping()
    db_ok = database_client.ping()

    return jsonify(
        {
            "status": "ok" if redis_ok and db_ok else "degraded",
            "redis": "up" if redis_ok else "down",
            "postgresql": "up" if db_ok else "down",
        }
    )


@app.route("/status")
def status():
    return jsonify(
        {
            "running": running,
            "stream": STREAM_NAME,
            "group": GROUP_NAME,
            "consumer": CONSUMER_NAME,
            "pending_messages": redis_stream_client.pending_message_count(
                STREAM_NAME, GROUP_NAME
            )
            if running
            else None,
        }
    )


@app.route("/start", methods=["POST"])
def start():
    global running, worker_thread

    if running:
        return jsonify({"status": "already running"}), 200

    running = True
    worker_thread = threading.Thread(target=background_task, daemon=True)
    worker_thread.start()

    return jsonify({"status": "started"}), 200


@app.route("/stop", methods=["POST"])
def stop():
    global running

    if not running:
        return jsonify({"status": "already stopped"}), 200

    running = False

    if worker_thread is not None:
        worker_thread.join(timeout=10)

    return jsonify({"status": "stopped"}), 200


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    # In containerized deployments the worker should start immediately.
    if os.getenv("AUTOSTART", "false").lower() in {"1", "true", "yes"}:
        logger.info("AUTOSTART enabled: starting consumer worker ...")
        start()

    port = int(os.getenv("CONSUMER_SERVICE_PORT", "5001"))
    logger.info("Data Consumer service listening on port %d", port)

    # use_reloader=False: the worker thread must not be duplicated by the
    # Flask debug reloader.
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
