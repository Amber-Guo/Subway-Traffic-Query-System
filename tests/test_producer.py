"""Tests for the Data Producer's GTFS-realtime extraction logic."""
import pytest
from google.transit import gtfs_realtime_pb2

from data_producer.producer import build_vehicle_message, extract_vehicle_messages


def _make_vehicle_entity(entity_id: str = "123"):
    feed = gtfs_realtime_pb2.FeedMessage()
    entity = feed.entity.add()
    entity.id = entity_id

    vehicle = entity.vehicle
    vehicle.trip.trip_id = "A123456"
    vehicle.trip.route_id = "A"
    vehicle.trip.direction_id = 1
    vehicle.trip.start_time = "10:00:00"
    vehicle.trip.start_date = "20260607"
    vehicle.current_stop_sequence = 5
    vehicle.current_status = 0  # INCOMING_AT
    vehicle.stop_id = "A01"
    vehicle.timestamp = 1710000000
    vehicle.vehicle.id = "V1001"
    vehicle.vehicle.label = "A-1001"
    vehicle.position.latitude = 40.7128
    vehicle.position.longitude = -74.0060
    vehicle.position.bearing = 90.0
    vehicle.position.speed = 25.5
    return entity


def test_build_vehicle_message_extracts_expected_fields():
    entity = _make_vehicle_entity()
    message = build_vehicle_message(entity)

    assert message["entity_id"] == "123"
    assert message["trip_id"] == "A123456"
    assert message["route_id"] == "A"
    assert message["direction_id"] == 1
    assert message["current_stop_sequence"] == 5
    assert message["stop_id"] == "A01"
    assert message["timestamp"] == 1710000000
    assert message["vehicle_id"] == "V1001"
    assert message["latitude"] == pytest.approx(40.7128)
    assert message["longitude"] == pytest.approx(-74.0060)
    assert message["speed"] == pytest.approx(25.5)


def test_extract_vehicle_messages_filters_non_vehicle_entities():
    feed = gtfs_realtime_pb2.FeedMessage()

    # A vehicle entity
    vehicle_entity = feed.entity.add()
    vehicle_entity.id = "v1"
    vehicle_entity.vehicle.trip.trip_id = "T1"
    vehicle_entity.vehicle.timestamp = 1

    # A trip-update entity that must be skipped
    trip_entity = feed.entity.add()
    trip_entity.id = "t1"
    trip_entity.trip_update.trip.trip_id = "T2"

    messages = extract_vehicle_messages(feed)

    assert len(messages) == 1
    assert messages[0]["entity_id"] == "v1"


def test_extract_vehicle_messages_respects_max_entities():
    feed = gtfs_realtime_pb2.FeedMessage()

    for i in range(5):
        entity = feed.entity.add()
        entity.id = f"v{i}"
        entity.vehicle.trip.trip_id = f"T{i}"
        entity.vehicle.timestamp = i

    messages = extract_vehicle_messages(feed, max_entities=2)

    assert len(messages) == 2
