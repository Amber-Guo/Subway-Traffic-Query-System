"""
Data Producer — fetches GTFS-realtime data from the MTA API and pushes it
into a Redis Stream.

Pipeline:
    1. HTTP GET the MTA GTFS-realtime endpoint (binary Protocol Buffer).
    2. Parse the feed with the generated ``gtfs_realtime_pb2.FeedMessage``.
    3. Extract the fields we care about from every ``VehiclePosition`` entity.
    4. Push each extracted message into the Redis Stream.

The producer is fully decoupled from the consumers: it only writes to Redis
Streams, and the Data Consumer service only reads from them.

Usage:
    python -m data_producer.producer            # run forever
    python -m data_producer.producer --once     # fetch a single batch and exit
    python -m data_producer.producer --interval 60

Environment variables (see .env.example):
    MTA_API_URL, MTA_API_KEY, FETCH_INTERVAL, STREAM_NAME, REDIS_*
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time
from typing import Any, Dict, List, Optional

import requests
from dotenv import load_dotenv
from google.transit import gtfs_realtime_pb2

load_dotenv()

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data_producer.config import ProducerConfig  # noqa: E402
from utils.redis_stream_client import redis_stream_client  # noqa: E402

logger = logging.getLogger("data-producer")


def build_vehicle_message(entity) -> Dict[str, Any]:
    """
    Convert one GTFS-realtime ``VehiclePosition`` entity into a flat dictionary
    that is safe to write into a Redis Stream.

    Only fields that exist on the protobuf message are included, so the
    dictionary stays small and JSON-friendly.
    """
    vehicle = entity.vehicle
    trip = vehicle.trip

    data: Dict[str, Any] = {
        "entity_id": entity.id,
        "trip_id": trip.trip_id,
        "route_id": trip.route_id,
        "direction_id": trip.direction_id,
        "start_time": trip.start_time,
        "start_date": trip.start_date,
        "current_stop_sequence": vehicle.current_stop_sequence,
        "current_status": vehicle.current_status,
        "stop_id": vehicle.stop_id,
        "timestamp": vehicle.timestamp,
    }

    if vehicle.HasField("vehicle"):
        data["vehicle_id"] = vehicle.vehicle.id
        data["vehicle_label"] = vehicle.vehicle.label

    if vehicle.HasField("position"):
        data["latitude"] = vehicle.position.latitude
        data["longitude"] = vehicle.position.longitude
        data["bearing"] = vehicle.position.bearing
        data["odometer"] = vehicle.position.odometer
        data["speed"] = vehicle.position.speed

    return data


def fetch_feed(config: ProducerConfig) -> gtfs_realtime_pb2.FeedMessage:
    """
    Download and parse the MTA GTFS-realtime feed.

    The MTA endpoint returns raw binary Protocol Buffer bytes; ``requests``
    keeps ``response.content`` untouched, and protobuf parses it directly.
    """
    logger.info("Fetching GTFS-realtime feed from %s ...", config.mta_api_url)

    response = requests.get(
        config.mta_api_url,
        headers=config.request_headers,
        timeout=15,
    )
    response.raise_for_status()

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    logger.info(
        "Feed parsed: %s entities, header timestamp=%s",
        len(feed.entity),
        feed.header.timestamp,
    )
    return feed


def extract_vehicle_messages(
    feed: gtfs_realtime_pb2.FeedMessage,
    max_entities: int = 0,
) -> List[Dict[str, Any]]:
    """Return the simplified vehicle dictionaries from the parsed feed."""
    messages: List[Dict[str, Any]] = []

    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue

        messages.append(build_vehicle_message(entity))

        if max_entities and len(messages) >= max_entities:
            break

    return messages


def produce_once(
    config: ProducerConfig,
    max_entities: Optional[int] = None,
) -> int:
    """
    Perform one fetch-and-push cycle.

    Returns:
        Number of messages pushed to the Redis Stream.
    """
    feed = fetch_feed(config)
    messages = extract_vehicle_messages(feed, max_entities or config.max_entities_per_fetch)

    if not messages:
        logger.warning("No vehicle entities found in this feed cycle.")
        return 0

    pushed = 0
    for message in messages:
        message_id = redis_stream_client.add_message(config.stream_name, message)
        pushed += 1
        logger.debug(
            "Pushed message %s -> stream '%s' (trip=%s route=%s)",
            message_id,
            config.stream_name,
            message.get("trip_id"),
            message.get("route_id"),
        )

    logger.info(
        "Pushed %d/%d vehicle messages to Redis stream '%s'.",
        pushed,
        len(messages),
        config.stream_name,
    )
    return pushed


def run_forever(config: ProducerConfig) -> None:
    """Fetch and push on a loop until interrupted."""
    logger.info(
        "Producer started. Fetching every %d seconds -> stream '%s'",
        config.fetch_interval_seconds,
        config.stream_name,
    )

    while True:
        try:
            produce_once(config)
        except requests.RequestException as exc:
            logger.error("MTA request failed: %s", exc)
        except Exception as exc:  # keep the loop alive on unexpected errors
            logger.exception("Unexpected producer error: %s", exc)

        time.sleep(config.fetch_interval_seconds)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="MTA GTFS-realtime Data Producer")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Fetch a single batch and exit instead of running forever",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Override the fetch interval in seconds",
    )
    parser.add_argument(
        "--max-entities",
        type=int,
        default=None,
        help="Override the max number of entities pushed per fetch",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    config = ProducerConfig()

    if args.interval is not None:
        config.fetch_interval_seconds = args.interval

    def _handle_signal(signum, frame):  # noqa: ARG001
        logger.info("Signal %d received, shutting down ...", signum)
        sys.exit(0)

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        if args.once:
            produce_once(config, max_entities=args.max_entities)
        else:
            run_forever(config)
    except KeyboardInterrupt:
        logger.info("Interrupted. Goodbye.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
