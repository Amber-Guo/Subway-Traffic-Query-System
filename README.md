# Subway Traffic Query System

A real-time New York City subway (MTA) traffic query system built on a **microservice architecture**. The system retrieves real-time vehicle data from the official MTA GTFS-Realtime API and uses **Redis Streams** as a message queue to decouple the data producer and consumer. The consumer service persists extracted vehicle information (such as `trip_id`, `route_id`, and `timestamp`) to **PostgreSQL**. A RESTful **Query API** allows clients to retrieve real-time subway information, while **Redis caching** significantly reduces query latency.

---

## Key Features

| Feature | Description |
| --- | --- |
| Microservice architecture | Separates the responsibilities of the Producer, Consumer, and Query API services for modularity, extensibility, and maintainability. |
| Real-time data ingestion | A Python data producer fetches data from the MTA GTFS-Realtime API and parses binary Protocol Buffer messages. |
| Asynchronous decoupling | Redis Streams provide a high-performance message queue for asynchronous communication between the producer and consumer. |
| Data persistence | The Flask consumer service continuously consumes Redis Stream messages and writes subway information (`trip_id`, `route_id`, `timestamp`, etc.) to PostgreSQL. |
| Query caching | The Query API caches frequently requested results in Redis to reduce query latency and database load. |
| Visualization dashboard | A built-in web dashboard (`/ui`) displays vehicle positions, routes, and operating status in real time. |
| Containerized deployment | Docker Compose starts PostgreSQL and Redis with a single command and optionally launches all application services. |
| Ready-to-use development setup | Centralized environment variable configuration, convenient Makefile commands, and pytest unit tests. |

---

## Architecture

```text
    ┌──────────────────────────────────────────────────────────────────┐
    │                             MTA API                              │
    │             GTFS-Realtime (Protocol Buffer / binary)             │
    └─────────────────────────────────┬────────────────────────────────┘
                                      │ HTTP GET (fetch_interval)
                                      ▼
    ┌──────────────────────────────────────────────────────────────────┐
    │                      Data Producer (Python)                      │
    │  Fetch and parse GTFS-Realtime data; extract vehicle positions   │
    └─────────────────────────────────┬────────────────────────────────┘
                                      │ XADD
                                      ▼
    ┌──────────────────────────────────────────────────────────────────┐
    │                   Redis Stream (message queue)                   │
    │               stream: "s"   group: "subway_group"                │
    └─────────────────────────────────┬────────────────────────────────┘
                                      │ XREADGROUP (consumer group)
                                      ▼
    ┌──────────────────────────────────────────────────────────────────┐
    │               Data Consumer Service (Flask :5001)                │
    │       Consume messages -> Convert types -> INSERT -> XACK        │
    └─────────────────────────────────┬────────────────────────────────┘
                                      │ psycopg2
                                      ▼
    ┌──────────────────────────────────────────────────────────────────┐
    │                  PostgreSQL (subway_positions)                   │
    │         trip_id / route_id / vehicle_id / lat / lon ...          │
    └─────────────────────────────────┬────────────────────────────────┘
                                      │ SELECT
                                      ▼
    ┌──────────────────────────────────────────────────────────────────┐
    │                 Query API Service (Flask :5000)                  │
    │       RESTful API + Redis cache (TTL 30s) + Web dashboard        │
    └─────────────────────────────────┬────────────────────────────────┘
                                      │
                                      ▼
                       Client / Browser / Mobile App                    
```

```mermaid
flowchart LR
    A[MTA GTFS-Realtime API] -->|HTTP + Protobuf| B[Data Producer]
    B -->|XADD| C[(Redis Stream)]
    C -->|XREADGROUP| D[Data Consumer Service]
    D -->|INSERT| E[(PostgreSQL)]
    E -->|SELECT| F[Query API Service]
    F -->|Cache reads and writes| C
    F -->|REST/JSON| G[Client / Dashboard]
```

---

## Tech Stack

- **Python 3.10+** — All services are implemented in Python.
- **Flask** — Web framework for the Consumer and Query API services.
- **requests** — Retrieves data from the MTA API.
- **protobuf / gtfs-realtime-bindings** — Parses binary GTFS-Realtime messages.
- **Redis 7** — Stream message queue and query cache.
- **PostgreSQL 16** — Persistent data storage.
- **psycopg2** — PostgreSQL driver.
- **Docker / Docker Compose** — Infrastructure and deployment.
- **GitHub Actions** — Automated CI testing (`.github/workflows/ci.yml`).

---

## Project Structure

```text
subway-traffic-query-system/
├── data_producer/               # Data producer service (fetches MTA GTFS-Realtime data)
│   ├── config.py                #   Environment variable configuration
│   ├── producer.py              #   Fetch -> Parse Protobuf -> Write to Redis Stream
│   └── Dockerfile
├── consumer_service/           # Data consumer service (Redis Stream -> PostgreSQL)
│   ├── app.py                   #   Flask control API + background consumer thread
│   └── Dockerfile
├── query_service/              # Query API service (RESTful API + Redis caching)
│   ├── app.py                   #   Query endpoints + web dashboard (/ui)
│   ├── cache.py                 #   Redis cache abstraction
│   └── Dockerfile
├── utils/
│   └── redis_stream_client.py   # Unified Redis Stream and cache client
├── scripts/
│   └── read_stream.py           # Debugging utility for inspecting Redis Stream contents
├── tests/                       # pytest unit tests
├── docs/
│   ├── architecture.md          # Detailed architecture documentation
│   ├── api.md                   # API reference documentation
│   └── 地铁交通状况查询系统项目（项目方案）.pdf  # Subway Traffic Query System project proposal
├── database.py                  # Unified PostgreSQL client
├── init_db.py                   # Database schema initialization script
├── docker-compose.yml           # PostgreSQL + Redis (+ optional application services)
├── Makefile                     # Common development commands
├── requirements.txt             # Runtime dependencies
├── requirements-dev.txt         # Development and testing dependencies
├── .env.example                 # Environment variable template
└── README.md
```

---

## Quick Start

### 0. Prerequisites

- Python 3.10+
- Docker and Docker Compose (for running Redis and PostgreSQL; locally installed instances can also be used).
- Optional: an MTA developer API key ([api.mta.info](https://api.mta.info)), required by some endpoints.

### 1. Start the infrastructure

```bash
# After cloning the repository, navigate to the project directory
cd subway-traffic-query-system

# Create and configure the environment file (at minimum, change POSTGRES_PASSWORD)
cp .env.example .env

# Start PostgreSQL and Redis
docker compose up -d
```

Alternatively, start locally installed Redis and PostgreSQL instances without Docker:

```bash
redis-server --daemonize yes
# For PostgreSQL, manually create the database and user:
#   CREATE USER subway_user WITH PASSWORD '...';
#   CREATE DATABASE subway_db OWNER subway_user;
```

### 2. Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
```

> Alternatively, run `make setup` to install dependencies and create the `.env` file in a single step.

### 3. Initialize the database

```bash
python init_db.py
# Output: Database schema initialized successfully!
```

### 4. Run the services

Run each service in a **separate terminal**:

```bash
# Terminal 1: Data Producer (continuously fetches MTA data and writes to Redis Stream)
python -m data_producer.producer

# Terminal 2: Data Consumer (consumes Redis Stream messages and writes to PostgreSQL)
python -m consumer_service.app

# Terminal 3: Query API (RESTful endpoints + dashboard)
python -m query_service.app
```

> Quick verification: run `python -m data_producer.producer --once` to fetch a batch of data, then run `python scripts/read_stream.py` to confirm that messages have been added to Redis Stream.

### 5. Verify the setup

| URL | Description |
| --- | --- |
| http://localhost:5000/ | Query API service information |
| http://localhost:5000/ui | Web dashboard (real-time vehicle positions) |
| http://localhost:5000/api/v1/positions/latest | Latest vehicle positions in JSON format |
| http://localhost:5000/api/v1/routes | List of subway routes |
| http://localhost:5001/health | Consumer service health check |
| http://localhost:5001/status | Consumer worker thread status |

### Run everything in Docker

```bash
docker compose --profile app up -d --build
```

This command starts five containers in sequence: PostgreSQL, Redis, Producer, Consumer, and Query API.
The Producer container continuously fetches data from MTA. The Consumer container is configured with `AUTOSTART=true`, so it begins consuming messages automatically at startup without manual intervention.

---

## API Reference

See [docs/api.md](docs/api.md) for the complete API documentation. Common endpoint examples are provided below:

```bash
# Retrieve the latest 20 vehicle position records
curl "http://localhost:5000/api/v1/positions/latest?limit=20"

# Query positions by route (e.g., the A line)
curl "http://localhost:5000/api/v1/positions/route/A?limit=50"

# Query positions within a time range (ISO timestamps or Unix timestamps)
curl "http://localhost:5000/api/v1/positions/time-range?start=2026-06-07T00:00:00&end=2026-06-07T23:59:59"

# List subway routes
curl "http://localhost:5000/api/v1/routes"

# Retrieve database statistics
curl "http://localhost:5000/api/v1/stats"
```

---

## Configuration

All configuration is managed through environment variables (see [.env.example](.env.example)). The key variables are listed below:

| Variable | Default | Description |
| --- | --- | --- |
| `MTA_API_URL` | MTA NYCT Subway Realtime endpoint | GTFS-Realtime data source |
| `FETCH_INTERVAL` | `30` | Producer polling interval (seconds) |
| `STREAM_NAME` | `s` | Redis Stream name (shared by the producer and consumer) |
| `REDIS_HOST` / `REDIS_PORT` | `localhost` / `6379` | Redis connection settings |
| `POSTGRES_HOST` / `PORT` / `DB` / `USER` / `PASSWORD` | — | PostgreSQL connection settings |
| `QUERY_API_PORT` | `5000` | Query API port |
| `CONSUMER_SERVICE_PORT` | `5001` | Consumer service port |
| `CACHE_ENABLED` / `CACHE_TTL` | `true` / `30` | Query cache toggle and expiration time (seconds) |

---

## Testing

```bash
make test        # Equivalent to: python -m pytest -v
make compile     # Compile-check all Python files
```

Unit tests cover logic such as GTFS-Realtime field extraction, Redis Stream field serialization, database time utility functions, and consumer data type conversion. These tests can run without live Redis or PostgreSQL instances.

---

## Troubleshooting

- **Producer raises `HTTPError: 403`:** Some MTA endpoints require an API key. Configure `MTA_API_KEY` in `.env`.
- **No data is persisted after starting the Consumer:** Verify that the Producer is running, and start the consumer thread by calling `curl -X POST http://localhost:5001/start`.
- **Query API reports a database connection error:** Ensure that PostgreSQL is running, `python init_db.py` has been executed, and the database credentials in `.env` are correct.
- **Port already in use:** Ports 5000 and 5001 are used by the Query API and Consumer, respectively. These ports can be changed in `.env`.

---

## Roadmap

- [ ] Add ingestion and querying support for TripUpdates and ServiceAlerts data.
- [ ] Implement real-time map visualization based on latitude and longitude.
- [ ] Add Swagger/OpenAPI documentation for the query endpoints.
- [ ] Implement message recovery mechanisms, including retries for failed messages and a dead-letter queue.
- [ ] Add integration tests using live MTA data (requires an API key and a Redis/PostgreSQL environment).

> Built-in CI: GitHub Actions automatically runs unit tests on Python 3.10, 3.11, and 3.12 when commits are pushed or pull requests are opened (see `.github/workflows/ci.yml`).

---

## License

[MIT](LICENSE)

---

*This system is a personal learning project. Its data comes from [MTA GTFS-Realtime](https://new.mta.info/developers) and is used solely for educational and research purposes.*
