"""Tests for the PostgreSQL client (pure helpers, no live database needed)."""
import pytest

from database import PostgreSQLDatabaseClient


def test_datetime_to_timestamp_naive_interpreted_in_ny_time():
    # 2026-06-07 12:00:00 America/New_York == 16:00:00 UTC
    ts = PostgreSQLDatabaseClient.datetime_to_timestamp(
        "2026-06-07 12:00:00", timezone_name="America/New_York"
    )
    assert ts == 1780848000


def test_datetime_to_timestamp_with_explicit_offset():
    # ISO string with explicit UTC-4 offset; timezone argument is ignored
    ts = PostgreSQLDatabaseClient.datetime_to_timestamp(
        "2026-06-07T12:00:00-04:00", timezone_name="America/New_York"
    )
    assert ts == 1780848000


def test_datetime_to_timestamp_iso_t_format():
    ts = PostgreSQLDatabaseClient.datetime_to_timestamp("2026-06-07T12:00:00")
    assert ts == 1780848000


def test_parse_timestamp_value_unix_passthrough():
    assert PostgreSQLDatabaseClient.parse_timestamp_value("1780848000") == 1780848000


def test_parse_timestamp_value_iso_datetime():
    ts = PostgreSQLDatabaseClient.parse_timestamp_value(
        "2026-06-07 12:00:00", timezone_name="America/New_York"
    )
    assert ts == 1780848000


def test_parse_timestamp_value_invalid_raises():
    with pytest.raises(ValueError):
        PostgreSQLDatabaseClient.parse_timestamp_value("not-a-date")
