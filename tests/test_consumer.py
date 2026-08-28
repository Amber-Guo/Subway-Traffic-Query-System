"""Tests for the Data Consumer's field-coercion logic."""
from consumer_service.app import coerce_position_data


def test_coerce_position_data_converts_numeric_fields():
    data = coerce_position_data(
        {
            "trip_id": "A001",
            "route_id": "A",
            "direction_id": "1",
            "current_stop_sequence": "5",
            "timestamp": "1710000000",
            "latitude": "40.7128",
            "longitude": "-74.0060",
            "speed": "25.5",
            "stop_id": "726N",
        }
    )

    assert data["trip_id"] == "A001"
    assert data["direction_id"] == 1
    assert data["current_stop_sequence"] == 5
    assert data["timestamp"] == 1710000000
    assert data["latitude"] == 40.7128
    assert data["longitude"] == -74.0060
    assert data["speed"] == 25.5
    assert data["stop_id"] == "726N"


def test_coerce_position_data_empty_values_become_none():
    data = coerce_position_data(
        {
            "trip_id": "",
            "latitude": "",
            "stop_id": None,
            "speed": "not-a-number",
        }
    )

    assert data["trip_id"] is None
    assert data["latitude"] is None
    assert data["stop_id"] is None
    assert data["speed"] is None
