# Query API Reference

Base URL: `http://localhost:5000` (configurable via `QUERY_API_PORT`).

All responses use a uniform envelope:

```json
{
  "status": "success",
  "cached": false,
  "query": { "...": "echo of the request parameters" },
  "count": 20,
  "data": [ { "...": "position rows" } ]
}
```

Errors return `{"status": "error", "message": "..."}` with a suitable HTTP code.

## Service info

### `GET /`

Service name and a list of available endpoints.

## Health

### `GET /health`

```json
{ "status": "ok", "redis": "up", "postgresql": "up" }
```

## Positions

### `GET /api/v1/positions/latest`

Latest vehicle positions, newest first.

| Param | Type | Default | Description |
| --- | --- | --- | --- |
| `limit` | int | 50 | Max rows (1–500) |
| `offset` | int | 0 | Pagination offset |

Example:

```bash
curl "http://localhost:5000/api/v1/positions/latest?limit=10"
```

### `GET /api/v1/positions/route/<route_id>`

Vehicle positions for one route (e.g. `A`, `1`, `N`). Supports `limit`/`offset`.

```bash
curl "http://localhost:5000/api/v1/positions/route/A?limit=100"
```

### `GET /api/v1/positions/trip/<trip_id>`

Vehicle positions for one trip.

```bash
curl "http://localhost:5000/api/v1/positions/trip/A123456"
```

### `GET /api/v1/positions/stop/<stop_id>`

Vehicle positions at (or heading to) a stop.

```bash
curl "http://localhost:5000/api/v1/positions/stop/726N"
```

### `GET /api/v1/positions/time-range`

Positions whose `timestamp` falls within a range.

| Param | Type | Default | Description |
| --- | --- | --- | --- |
| `start` | string | **required** | Unix timestamp (seconds) or ISO datetime, e.g. `2026-06-07T00:00:00` |
| `end` | string | **required** | Same format as `start` |
| `timezone` | string | `America/New_York` | IANA timezone for naive datetime strings |
| `limit` / `offset` | int | 50 / 0 | Pagination |

```bash
curl "http://localhost:5000/api/v1/positions/time-range?start=2026-06-07T00:00:00&end=2026-06-07T23:59:59"
curl "http://localhost:5000/api/v1/positions/time-range?start=1780848000&end=1780934400"
```

## Aggregates

### `GET /api/v1/routes`

Distinct route ids with position counts and latest timestamp.

```json
{
  "status": "success",
  "data": [
    { "route_id": "A", "position_count": 1234, "latest_timestamp": 1780848000 }
  ]
}
```

### `GET /api/v1/stats`

Database statistics: `total_positions`, `distinct_trips`, `distinct_routes`,
`latest_timestamp`, `latest_inserted_at`.

## Dashboard

### `GET /ui`

A self-contained browser dashboard showing stats and live vehicle positions,
with a route filter and 15-second auto-refresh.

## Caching notes

- Read endpoints are cached in Redis with a default TTL of 30 s
  (`CACHE_TTL`). Responses served from cache have `"cached": true`.
- Set `CACHE_ENABLED=false` to disable caching entirely.
- The cache key is built from the request path and the sorted query string,
  so equivalent requests share one cache entry.
