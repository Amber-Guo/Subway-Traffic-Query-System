"""
Query API service.

RESTful endpoints that let clients retrieve real-time subway traffic
information from PostgreSQL. Frequently accessed endpoints are cached in
Redis with a short TTL, reducing query latency and PostgreSQL load.

Usage:
    python -m query_service.app            # or: python query_service/app.py

Endpoints:
    GET /                                     service info
    GET /health                               health check
    GET /api/v1/positions/latest              latest vehicle positions
    GET /api/v1/positions/route/<route_id>    by route (e.g. A, 1, N)
    GET /api/v1/positions/trip/<trip_id>      by trip
    GET /api/v1/positions/stop/<stop_id>      by stop
    GET /api/v1/positions/time-range          by timestamp range
    GET /api/v1/routes                        distinct routes + counts
    GET /api/v1/stats                         database statistics
    GET /ui                                   simple browser dashboard
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime

from dotenv import load_dotenv
from flask import Flask, jsonify, render_template_string, request
from flask_cors import CORS

load_dotenv()

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from database import database_client  # noqa: E402
from query_service.cache import cache_around  # noqa: E402
from utils.redis_stream_client import redis_stream_client  # noqa: E402

logger = logging.getLogger("query-service")

app = Flask(__name__)
CORS(app)


# ----------------------------------------------------------------------
# Serialization & helpers
# ----------------------------------------------------------------------
# GTFS-Realtime VehicleStopStatus enum -> human readable label
_VEHICLE_STATUS = {
    0: "INCOMING_AT",
    1: "STOPPED_AT",
    2: "IN_TRANSIT_TO",
}


def serialize_row(row: dict) -> dict:
    """Convert a database row into a JSON-serializable dictionary."""
    data = dict(row)

    if data.get("created_at") is not None:
        created_at = data["created_at"]
        if isinstance(created_at, datetime):
            data["created_at"] = created_at.isoformat()
        else:
            data["created_at"] = str(created_at)

    status = data.get("current_status")
    if status is not None:
        try:
            data["current_status"] = _VEHICLE_STATUS.get(int(status), status)
        except (TypeError, ValueError):
            pass

    return data


def get_pagination_args(limit_default: int = 50, limit_max: int = 500):
    """Read and clamp ``limit`` / ``offset`` query parameters."""
    try:
        limit = int(request.args.get("limit", limit_default))
    except ValueError:
        limit = limit_default

    try:
        offset = int(request.args.get("offset", 0))
    except ValueError:
        offset = 0

    limit = max(1, min(limit, limit_max))
    offset = max(0, offset)

    return limit, offset


def ok_response(data: list, query: dict, count: int, cached: bool = False) -> dict:
    """Uniform success envelope for list endpoints."""
    return {
        "status": "success",
        "cached": cached,
        "query": query,
        "count": count,
        "data": [serialize_row(row) for row in data],
    }


def error_response(message: str, code: int = 500):
    return jsonify({"status": "error", "message": str(message)}), code


# ----------------------------------------------------------------------
# Endpoints
# ----------------------------------------------------------------------
@app.route("/")
def home():
    return jsonify(
        {
            "service": "Subway Traffic Query API",
            "message": "RESTful API for real-time subway vehicle information.",
            "endpoints": {
                "GET /health": "health check",
                "GET /api/v1/positions/latest?limit=20": "latest vehicle positions",
                "GET /api/v1/positions/route/<route_id>": "positions by route",
                "GET /api/v1/positions/trip/<trip_id>": "positions by trip",
                "GET /api/v1/positions/stop/<stop_id>": "positions by stop",
                "GET /api/v1/positions/time-range?start=..&end=..": "positions by time range",
                "GET /api/v1/routes": "distinct routes with counts",
                "GET /api/v1/stats": "database statistics",
                "GET /ui": "browser dashboard",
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


@app.route("/api/v1/positions/latest", methods=["GET"])
def latest_positions():
    """Latest vehicle positions: GET /api/v1/positions/latest?limit=20"""
    limit, offset = get_pagination_args()
    query = {"limit": limit, "offset": offset}

    def builder():
        rows = database_client.read_latest_positions(limit=limit, offset=offset)
        return ok_response(rows, query, len(rows))

    payload = cache_around(
        builder, request.path, request.query_string.decode()
    )
    return jsonify(payload)


@app.route("/api/v1/positions/route/<route_id>", methods=["GET"])
def positions_by_route(route_id: str):
    """Positions for one route: GET /api/v1/positions/route/A?limit=100"""
    limit, offset = get_pagination_args()
    query = {"route_id": route_id, "limit": limit, "offset": offset}

    def builder():
        rows = database_client.read_positions_by_route(
            route_id=route_id, limit=limit, offset=offset
        )
        return ok_response(rows, query, len(rows))

    payload = cache_around(builder, request.path, request.query_string.decode())
    return jsonify(payload)


@app.route("/api/v1/positions/trip/<trip_id>", methods=["GET"])
def positions_by_trip(trip_id: str):
    """Positions for one trip: GET /api/v1/positions/trip/<trip_id>"""
    limit, offset = get_pagination_args()
    query = {"trip_id": trip_id, "limit": limit, "offset": offset}

    def builder():
        rows = database_client.read_positions_by_trip(
            trip_id=trip_id, limit=limit, offset=offset
        )
        return ok_response(rows, query, len(rows))

    payload = cache_around(builder, request.path, request.query_string.decode())
    return jsonify(payload)


@app.route("/api/v1/positions/stop/<stop_id>", methods=["GET"])
def positions_by_stop(stop_id: str):
    """Positions at a stop: GET /api/v1/positions/stop/726N"""
    limit, offset = get_pagination_args()
    query = {"stop_id": stop_id, "limit": limit, "offset": offset}

    def builder():
        rows = database_client.read_positions_by_stop(
            stop_id=stop_id, limit=limit, offset=offset
        )
        return ok_response(rows, query, len(rows))

    payload = cache_around(builder, request.path, request.query_string.decode())
    return jsonify(payload)


@app.route("/api/v1/positions/time-range", methods=["GET"])
def positions_by_time_range():
    """
    Positions within a timestamp range.

    Parameters:
        start, end: Unix timestamps (seconds) OR ISO datetime strings, e.g.
            ?start=2026-06-07T00:00:00&end=2026-06-07T23:59:59
        timezone:    IANA timezone for naive datetimes (default America/New_York)
    """
    start = request.args.get("start")
    end = request.args.get("end")
    timezone_name = request.args.get("timezone", "America/New_York")
    limit, offset = get_pagination_args()
    query = {
        "start": start,
        "end": end,
        "timezone": timezone_name,
        "limit": limit,
        "offset": offset,
    }

    if not start or not end:
        return error_response(
            "Both 'start' and 'end' are required (unix timestamp or ISO datetime).",
            400,
        )

    try:
        start_ts = database_client.parse_timestamp_value(start, timezone_name)
        end_ts = database_client.parse_timestamp_value(end, timezone_name)
    except ValueError as exc:
        return error_response(f"Invalid datetime value: {exc}", 400)

    if start_ts > end_ts:
        return error_response("'start' must not be later than 'end'.", 400)

    def builder():
        rows = database_client.read_positions_by_time_range(
            start_ts=start_ts,
            end_ts=end_ts,
            limit=limit,
            offset=offset,
        )
        return ok_response(rows, query, len(rows))

    payload = cache_around(builder, request.path, request.query_string.decode())
    return jsonify(payload)


@app.route("/api/v1/routes", methods=["GET"])
def routes():
    """Distinct route ids with position counts."""

    def builder():
        rows = database_client.list_routes()
        return ok_response(rows, {}, len(rows))

    payload = cache_around(builder, request.path, request.query_string.decode())
    return jsonify(payload)


@app.route("/api/v1/stats", methods=["GET"])
def stats():
    """Database statistics (total positions, distinct trips/routes, ...)."""

    def builder():
        data = database_client.get_stats()
        return {
            "status": "success",
            "data": {k: (str(v) if isinstance(v, datetime) else v) for k, v in data.items()},
        }

    payload = cache_around(builder, request.path, request.query_string.decode())
    return jsonify(payload)


# ----------------------------------------------------------------------
# Simple browser dashboard
# ----------------------------------------------------------------------
@app.route("/ui", methods=["GET"])
def ui():
    return render_template_string(
        """
        <!DOCTYPE html>
        <html lang="en">
        <head>
            <meta charset="utf-8">
            <meta name="viewport" content="width=device-width, initial-scale=1">
            <title>Subway Traffic Dashboard</title>
            <style>
                body { font-family: -apple-system, "Segoe UI", Arial, sans-serif;
                       margin: 0; background: #f4f6f9; color: #222; }
                header { background: #0d47a1; color: #fff; padding: 16px 24px; }
                header h1 { margin: 0; font-size: 20px; }
                header p { margin: 4px 0 0; font-size: 13px; opacity: .85; }
                main { padding: 20px 24px; max-width: 1100px; margin: 0 auto; }
                .cards { display: flex; gap: 16px; flex-wrap: wrap; margin-bottom: 20px; }
                .card { background: #fff; border-radius: 8px; padding: 14px 18px;
                        flex: 1; min-width: 160px; box-shadow: 0 1px 4px rgba(0,0,0,.08); }
                .card .label { font-size: 12px; color: #666; text-transform: uppercase; }
                .card .value { font-size: 22px; font-weight: 600; margin-top: 4px; }
                .toolbar { display: flex; gap: 10px; align-items: center; margin-bottom: 16px; }
                select, button { padding: 8px 12px; border-radius: 6px;
                                 border: 1px solid #ccc; font-size: 14px; }
                button { background: #0d47a1; color: #fff; border: none; cursor: pointer; }
                button:hover { background: #1565c0; }
                table { width: 100%; border-collapse: collapse; background: #fff;
                        border-radius: 8px; overflow: hidden;
                        box-shadow: 0 1px 4px rgba(0,0,0,.08); }
                th, td { border-bottom: 1px solid #eee; padding: 8px 12px;
                         text-align: left; font-size: 13px; }
                th { background: #263238; color: #fff; }
                tr:hover td { background: #f5f7fa; }
                .badge { display: inline-block; background: #e3f2fd; color: #0d47a1;
                         border-radius: 10px; padding: 2px 10px; font-weight: 600; }
                #status { margin: 8px 0 16px; font-size: 13px; color: #555; }
            </style>
        </head>
        <body>
            <header>
                <h1>🚇 Subway Traffic Dashboard</h1>
                <p>Real-time vehicle positions — MTA GTFS-realtime → Redis Stream → PostgreSQL → this API</p>
            </header>
            <main>
                <div class="cards">
                    <div class="card"><div class="label">Total positions</div><div class="value" id="statTotal">-</div></div>
                    <div class="card"><div class="label">Active routes</div><div class="value" id="statRoutes">-</div></div>
                    <div class="card"><div class="label">Active trips</div><div class="value" id="statTrips">-</div></div>
                    <div class="card"><div class="label">API status</div><div class="value" id="apiStatus">-</div></div>
                </div>

                <div class="toolbar">
                    <select id="routeFilter"><option value="">All routes</option></select>
                    <button onclick="loadLatest()">Refresh</button>
                    <span id="status"></span>
                </div>

                <table>
                    <thead>
                        <tr>
                            <th>Route</th><th>Trip</th><th>Vehicle</th>
                            <th>Stop</th><th>Status</th><th>Lat</th><th>Lon</th><th>Speed</th><th>Timestamp</th>
                        </tr>
                    </thead>
                    <tbody id="rows"></tbody>
                </table>
            </main>

            <script>
                async function fetchJson(url) {
                    const res = await fetch(url);
                    if (!res.ok) throw new Error(res.status + " " + res.statusText);
                    return res.json();
                }

                async function loadStats() {
                    try {
                        const s = await fetchJson("/api/v1/stats");
                        const d = s.data || {};
                        document.getElementById("statTotal").innerText = d.total_positions ?? "-";
                        document.getElementById("statRoutes").innerText = d.distinct_routes ?? "-";
                        document.getElementById("statTrips").innerText = d.distinct_trips ?? "-";
                    } catch (e) {
                        document.getElementById("apiStatus").innerText = "API error";
                    }
                }

                async function loadRoutes() {
                    try {
                        const r = await fetchJson("/api/v1/routes");
                        const sel = document.getElementById("routeFilter");
                        sel.innerHTML = '<option value="">All routes</option>';
                        r.data.forEach(item => {
                            const opt = document.createElement("option");
                            opt.value = item.route_id;
                            opt.textContent = item.route_id + " (" + item.position_count + ")";
                            sel.appendChild(opt);
                        });
                    } catch (e) { /* ignore */ }
                }

                async function loadLatest() {
                    const status = document.getElementById("status");
                    status.innerText = "Loading ...";
                    const route = document.getElementById("routeFilter").value;

                    try {
                        const url = route
                            ? "/api/v1/positions/route/" + encodeURIComponent(route) + "?limit=100"
                            : "/api/v1/positions/latest?limit=100";
                        const result = await fetchJson(url);
                        const tbody = document.getElementById("rows");
                        tbody.innerHTML = "";

                        if (result.count === 0) {
                            tbody.innerHTML = '<tr><td colspan="9">No data yet. Start the producer and consumer services first.</td></tr>';
                        }

                        result.data.forEach(row => {
                            const tr = document.createElement("tr");
                            const ts = row.timestamp
                                ? new Date(row.timestamp * 1000).toLocaleTimeString()
                                : "";
                            tr.innerHTML = `
                                <td><span class="badge">${row.route_id || "-"}</span></td>
                                <td>${row.trip_id || "-"}</td>
                                <td>${row.vehicle_id || "-"}</td>
                                <td>${row.stop_id || "-"}</td>
                                <td>${row.current_status ?? "-"}</td>
                                <td>${row.latitude?.toFixed(4) ?? "-"}</td>
                                <td>${row.longitude?.toFixed(4) ?? "-"}</td>
                                <td>${row.speed ?? "-"}</td>
                                <td>${ts}</td>`;
                            tbody.appendChild(tr);
                        });

                        status.innerText = "Found " + result.count + " positions" + (result.cached ? " (cached)" : "");
                    } catch (e) {
                        status.innerText = "Request failed: " + e.message;
                    }
                }

                document.getElementById("routeFilter").addEventListener("change", loadLatest);
                loadStats();
                loadRoutes();
                loadLatest();
                setInterval(loadLatest, 15000);   // auto-refresh every 15s
                setInterval(loadStats, 30000);
            </script>
        </body>
        </html>
        """
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    port = int(os.getenv("QUERY_API_PORT", "5000"))
    logger.info("Query API service listening on port %d", port)
    app.run(host="0.0.0.0", port=port, debug=False)


if __name__ == "__main__":
    main()
