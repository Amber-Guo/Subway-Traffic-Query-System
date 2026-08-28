"""Tests for the Redis Stream client (pure logic, no live Redis needed)."""
from utils.redis_stream_client import RedisStreamClient

from query_service.cache import cache_key


def test_prepare_fields_stringifies_and_drops_none():
    client = RedisStreamClient()

    prepared = client._prepare_fields(
        {
            "trip_id": "A001",
            "direction_id": 1,
            "latitude": 40.7128,
            "ok": True,
            "nothing": None,
            "empty": "",
        }
    )

    assert prepared == {
        "trip_id": "A001",
        "direction_id": "1",
        "latitude": "40.7128",
        "ok": "True",
        "empty": "",
    }
    assert "nothing" not in prepared


def test_prepare_fields_empty_message():
    client = RedisStreamClient()
    assert client._prepare_fields({}) == {}


def test_cache_key_is_stable_regardless_of_parameter_order():
    key_a = cache_key("/api/v1/positions/latest", "limit=20&offset=0")
    key_b = cache_key("/api/v1/positions/latest", "offset=0&limit=20")

    assert key_a == key_b
    assert "query:v1" in key_a


def test_cache_key_normalizes_path_separators():
    key = cache_key("/api/v1/positions/route/A", "")
    assert key == "query:v1:api:v1:positions:route:A"
