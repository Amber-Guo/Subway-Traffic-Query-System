# Architecture

This document describes the architecture of the Subway Traffic Query System in
detail: the components, the data flow, and the design decisions behind each one.

## 1. Overview

The system follows a classic **microservice / pipeline** pattern:

```
MTA API ──▶ Data Producer ──▶ Redis Stream ──▶ Data Consumer ──▶ PostgreSQL ──▶ Query API ──▶ Clients
              (fetch)           (queue)          (persist)        (store)        (serve)
```

The three services are fully decoupled: the Producer only writes to Redis, the
Consumer only reads from Redis and writes to PostgreSQL, and the Query API only
reads from PostgreSQL (plus Redis for caching). Any service can be scaled,
replaced, or restarted independently.

## 2. Components

### 2.1 Data Producer (`data_producer/`)

- **Role**: data acquisition.
- **Input**: the MTA GTFS-Realtime feed (binary Protocol Buffer), fetched via
  `requests` over HTTP(S).
- **Processing**: the binary payload is parsed with `gtfs_realtime_pb2.FeedMessage
  .ParseFromString()`. Only `VehiclePosition` entities are extracted and flattened
  into small dictionaries (`trip_id`, `route_id`, `vehicle_id`, `stop_id`,
  `latitude`, `longitude`, `speed`, `timestamp`, ...).
- **Output**: each extracted message is appended to the Redis Stream with `XADD`.
- **Scheduling**: a loop that fetches every `FETCH_INTERVAL` seconds
  (default 30 s). `--once` runs a single cycle for testing.

### 2.2 Redis Stream (message queue)

- A Redis **Stream** (key `s`) acts as the message queue.
- The Producer writes with `XADD`; the Consumer reads through a **consumer
  group** (`subway_group`) with `XREADGROUP`, which gives:
  - **At-least-once semantics**: messages are acknowledged explicitly with
    `XACK` only after PostgreSQL persistence succeeds.
  - **Scalability**: multiple consumer instances can share the group, each
    processing a disjoint subset of messages.
- Redis is also used as the **cache** for the Query API (JSON values with TTL).

### 2.3 Data Consumer Service (`consumer_service/`)

- **Role**: stream → database bridge.
- A Flask app exposes a small control API (`/start`, `/stop`, `/status`,
  `/health`) around a background worker thread.
- The worker loop:
  1. ensures the consumer group exists (idempotent),
  2. calls `XREADGROUP` (blocking, batch size 10),
  3. coerces the string fields from Redis into int/float/text,
  4. inserts into `subway_positions` (deduplicated on `redis_message_id`),
  5. acknowledges the message with `XACK`.

### 2.4 PostgreSQL (persistent store)

- Single table `subway_positions` stores the extracted vehicle information,
  with indexes on `trip_id`, `route_id`, `stop_id`, `vehicle_id` and
  `timestamp`.
- `redis_message_id` has a `UNIQUE` constraint: if a message is retried after a
  crash, `INSERT ... ON CONFLICT DO NOTHING` safely skips the duplicate.

### 2.5 Query API Service (`query_service/`)

- **Role**: RESTful read API.
- Endpoints (see [api.md](api.md)): latest positions, by route / trip / stop,
  by time range, route list, statistics, plus a browser dashboard at `/ui`.
- **Redis cache**: every read endpoint is wrapped with a cache layer
  (`query_service/cache.py`). The cache key is derived from the request path and
  the (sorted) query string; hits are served without touching PostgreSQL.
  Default TTL is 30 s and can be tuned with `CACHE_TTL`.
- CORS is enabled so browser clients can call the API from other origins.

## 3. Data flow (sequence)

```mermaid
sequenceDiagram
    participant P as Data Producer
    participant R as Redis Stream
    participant C as Data Consumer
    participant D as PostgreSQL
    participant Q as Query API
    participant U as Client

    loop every FETCH_INTERVAL
        P->>MTA: HTTP GET GTFS-Realtime (protobuf)
        MTA-->>P: binary feed
        P->>P: parse + extract vehicle fields
        P->>R: XADD message
    end

    loop continuously
        C->>R: XREADGROUP (blocking)
        R-->>C: batch of messages
        C->>D: INSERT INTO subway_positions
        C->>R: XACK message
    end

    U->>Q: GET /api/v1/positions/latest
    Q->>R: cache lookup
    alt cache hit
        R-->>Q: cached JSON
    else cache miss
        Q->>D: SELECT ...
        D-->>Q: rows
        Q->>R: cache set (TTL)
    end
    Q-->>U: JSON response
```

## 4. Reliability & design decisions

| Decision | Rationale |
| --- | --- |
| Redis Stream instead of a plain list/topic | Consumer groups give at-least-once delivery, explicit acks, and horizontal scaling. |
| Protobuf parsed at the edge (Producer) | The stream carries small, human-readable dictionaries instead of raw binary blobs. |
| Consumer acks only after DB write | A crashed consumer can re-read pending messages; `redis_message_id` dedupe prevents duplicates. |
| Cache in Redis, not in-process | Shared across API instances; TTL bounds staleness to 30 s by default. |
| Per-service env config | Same code runs locally, in Docker, or in CI without modification. |
| Single `subway_positions` table | Matches the "extracted subway info" data model; raw payloads can be archived later if needed. |
