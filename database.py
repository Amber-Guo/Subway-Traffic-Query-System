"""
PostgreSQL client for the Subway Traffic Query System.

The single source of truth is the ``subway_positions`` table, which stores the
*extracted* GTFS-realtime vehicle information (trip_id, route_id, vehicle_id,
position, timestamp, ...) persisted by the Data Consumer service.

Environment variables (loaded via python-dotenv):
    POSTGRES_HOST      (default: localhost)
    POSTGRES_PORT      (default: 5432)
    POSTGRES_DB        (default: subway_db)
    POSTGRES_USER      (default: postgres)
    POSTGRES_PASSWORD  (required)

Example:
    from database import database_client
    rows = database_client.read_latest_positions(limit=10)
"""
from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import RealDictCursor

DEFAULT_TIMEZONE = "America/New_York"

# Columns written by the consumer, in the order they appear in the table.
POSITION_FIELDS = [
    "entity_id",
    "trip_id",
    "route_id",
    "direction_id",
    "start_time",
    "start_date",
    "current_stop_sequence",
    "current_status",
    "stop_id",
    "vehicle_id",
    "vehicle_label",
    "latitude",
    "longitude",
    "bearing",
    "odometer",
    "speed",
    "timestamp",
    "redis_message_id",
]


class PostgreSQLDatabaseClient:
    def __init__(
        self,
        host: str = "localhost",
        port: int = 5432,
        database: str = "subway_db",
        user: str = "postgres",
        password: Optional[str] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.password = password

    # ------------------------------------------------------------------
    # Connections & schema
    # ------------------------------------------------------------------
    def get_connection(self):
        """Create a new PostgreSQL connection."""
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            dbname=self.database,
            user=self.user,
            password=self.password,
        )

    def ping(self) -> bool:
        """Return ``True`` if the database is reachable."""
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
            return True
        except psycopg2.Error:
            return False

    def init_schema(self) -> None:
        """
        Create the ``subway_positions`` table and supporting indexes.

        Safe to run repeatedly (``IF NOT EXISTS`` / ``IF NOT EXISTS``).
        """
        statements = [
            """
            CREATE TABLE IF NOT EXISTS subway_positions (
                id BIGSERIAL PRIMARY KEY,
                entity_id TEXT,
                trip_id TEXT,
                route_id TEXT,
                direction_id INTEGER,
                start_time TEXT,
                start_date TEXT,
                current_stop_sequence INTEGER,
                current_status TEXT,
                stop_id TEXT,
                vehicle_id TEXT,
                vehicle_label TEXT,
                latitude DOUBLE PRECISION,
                longitude DOUBLE PRECISION,
                bearing DOUBLE PRECISION,
                odometer DOUBLE PRECISION,
                speed DOUBLE PRECISION,
                "timestamp" BIGINT,
                redis_message_id TEXT UNIQUE,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
            """,
            "CREATE INDEX IF NOT EXISTS idx_positions_trip_id ON subway_positions(trip_id);",
            "CREATE INDEX IF NOT EXISTS idx_positions_route_id ON subway_positions(route_id);",
            "CREATE INDEX IF NOT EXISTS idx_positions_stop_id ON subway_positions(stop_id);",
            "CREATE INDEX IF NOT EXISTS idx_positions_vehicle_id ON subway_positions(vehicle_id);",
            "CREATE INDEX IF NOT EXISTS idx_positions_timestamp ON subway_positions(\"timestamp\");",
        ]

        with self.get_connection() as conn:
            with conn.cursor() as cur:
                for statement in statements:
                    cur.execute(statement)

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------
    @staticmethod
    def _coerce_int(value: Any) -> Optional[int]:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _coerce_float(value: Any) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def add_vehicle_position(self, data: Dict[str, Any]) -> int:
        """
        Insert one extracted GTFS-realtime vehicle position.

        ``redis_message_id`` is unique, so a message that is retried after a
        crash is safely skipped instead of duplicated (``ON CONFLICT``).

        Returns:
            The inserted row id, or ``None`` if the row already existed.
        """
        values = tuple(data.get(field) for field in POSITION_FIELDS)

        query = f"""
        INSERT INTO subway_positions
            ({", ".join(f'"{f}"' if f == "timestamp" else f for f in POSITION_FIELDS)})
        VALUES ({", ".join(["%s"] * len(POSITION_FIELDS))})
        ON CONFLICT (redis_message_id) DO NOTHING
        RETURNING id;
        """

        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, values)
                row = cur.fetchone()
                return row[0] if row else None

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------
    _SELECT = """
        SELECT id, entity_id, trip_id, route_id, direction_id, start_time,
               start_date, current_stop_sequence, current_status, stop_id,
               vehicle_id, vehicle_label, latitude, longitude, bearing,
               odometer, speed, "timestamp", redis_message_id, created_at
        FROM subway_positions
    """

    @staticmethod
    def _paginate(limit: int, offset: int) -> str:
        return f" LIMIT {int(limit)} OFFSET {int(offset)}"

    def read_latest_positions(
        self,
        limit: int = 20,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Read the most recently inserted vehicle positions."""
        query = self._SELECT + " ORDER BY id DESC" + self._paginate(limit, offset)
        return self._fetch(query)

    def read_positions_by_route(
        self,
        route_id: str,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Read the latest vehicle positions for a given route (e.g. 'A')."""
        query = (
            self._SELECT
            + " WHERE route_id = %s ORDER BY id DESC"
            + self._paginate(limit, offset)
        )
        return self._fetch(query, (route_id,))

    def read_positions_by_trip(
        self,
        trip_id: str,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Read vehicle positions for a given trip."""
        query = (
            self._SELECT
            + " WHERE trip_id = %s ORDER BY id DESC"
            + self._paginate(limit, offset)
        )
        return self._fetch(query, (trip_id,))

    def read_positions_by_stop(
        self,
        stop_id: str,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Read vehicle positions at (or heading to) a given stop."""
        query = (
            self._SELECT
            + " WHERE stop_id = %s ORDER BY id DESC"
            + self._paginate(limit, offset)
        )
        return self._fetch(query, (stop_id,))

    def read_positions_by_time_range(
        self,
        start_ts: int,
        end_ts: int,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Read vehicle positions whose ``timestamp`` falls in [start, end]."""
        query = (
            self._SELECT
            + ' WHERE "timestamp" >= %s AND "timestamp" <= %s'
            + " ORDER BY \"timestamp\" DESC"
            + self._paginate(limit, offset)
        )
        return self._fetch(query, (start_ts, end_ts))

    def list_routes(self) -> List[Dict[str, Any]]:
        """List distinct route ids with the number of recorded positions."""
        query = """
        SELECT route_id,
               COUNT(*) AS position_count,
               MAX("timestamp") AS latest_timestamp
        FROM subway_positions
        WHERE route_id IS NOT NULL AND route_id != ''
        GROUP BY route_id
        ORDER BY route_id ASC;
        """
        return self._fetch(query)

    def get_stats(self) -> Dict[str, Any]:
        """Small statistics block used by the health/monitoring endpoint."""
        query = """
        SELECT COUNT(*)                        AS total_positions,
               COUNT(DISTINCT trip_id)         AS distinct_trips,
               COUNT(DISTINCT route_id)        AS distinct_routes,
               MAX("timestamp")                AS latest_timestamp,
               MAX(created_at)                 AS latest_inserted_at
        FROM subway_positions;
        """
        rows = self._fetch(query)
        return rows[0] if rows else {}

    def _fetch(
        self,
        query: str,
        params: Optional[tuple] = None,
    ) -> List[Dict[str, Any]]:
        """Execute a SELECT and return the rows as dictionaries."""
        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(query, params or ())
                return cur.fetchall()

    # ------------------------------------------------------------------
    # Time helpers
    # ------------------------------------------------------------------
    @staticmethod
    def datetime_to_timestamp(
        datetime_string: str,
        timezone_name: str = DEFAULT_TIMEZONE,
    ) -> int:
        """
        Convert a date-time string to a Unix timestamp (seconds).

        Accepts ``"2026-06-04 10:00:00"``, ``"2026-06-04T10:00:00"`` or an
        ISO string with an explicit offset such as ``"2026-06-04T10:00:00-04:00"``.
        Naive datetimes are interpreted in ``timezone_name`` (default New York).
        """
        dt = datetime.fromisoformat(datetime_string)

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo(timezone_name))

        return int(dt.timestamp())

    @staticmethod
    def parse_timestamp_value(value: str, timezone_name: str = DEFAULT_TIMEZONE) -> int:
        """
        Parse a query parameter that may be a Unix timestamp or an ISO datetime.
        """
        value = value.strip()

        if value.isdigit():
            return int(value)

        return PostgreSQLDatabaseClient.datetime_to_timestamp(value, timezone_name)


# Module-level shared client. Note: no connection is opened at import time;
# connections are created lazily on demand, so this module can be imported
# even while PostgreSQL is not running.
database_client = PostgreSQLDatabaseClient(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    database=os.getenv("POSTGRES_DB", "subway_db"),
    user=os.getenv("POSTGRES_USER", "postgres"),
    password=os.getenv("POSTGRES_PASSWORD"),
)


if __name__ == "__main__":
    sample = {
        "entity_id": "example_entity",
        "trip_id": "example_trip",
        "route_id": "A",
        "vehicle_id": "V123",
        "stop_id": "A01",
        "latitude": 40.7128,
        "longitude": -74.0060,
        "timestamp": 1710000000,
    }

    row_id = database_client.add_vehicle_position(sample)
    print("Inserted row ID:", row_id)

    rows = database_client.read_latest_positions(limit=5)
    print(f"\nRead {len(rows)} latest positions:")
    for row in rows:
        print(row)
