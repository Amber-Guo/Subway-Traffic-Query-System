# 🚇 地铁交通状况查询系统 / Subway Traffic Query System

一个基于**微服务架构**的纽约地铁（MTA）实时交通状况查询系统。系统从 MTA 官方
GTFS-Realtime 接口获取实时车辆数据，通过 **Redis Stream** 消息队列解耦生产者与消费者，
由消费者服务将提取后的车辆信息（`trip_id`、`route_id`、`timestamp` 等）持久化到
**PostgreSQL**，并提供 RESTful **Query API** 供客户端查询实时地铁信息，查询结果使用
**Redis 缓存**加速，显著降低查询延迟。

> A real-time subway traffic query system built on a microservice architecture.
> It fetches GTFS-realtime data from the MTA API, decouples the Data Producer and
> Data Consumer with a Redis Stream message queue, persists extracted vehicle
> information into PostgreSQL, and serves it through a RESTful Query API backed
> by a Redis cache.

---

## ✨ 核心特性 / Key Features

| 特性 | 说明 |
| --- | --- |
| 🧩 微服务架构 | Producer / Consumer / Query API 三个服务职责分离，模块化、易扩展、易维护 |
| 📡 实时数据采集 | Python 数据生产者抓取 MTA GTFS-Realtime 接口，解析二进制 Protocol Buffer 消息 |
| 🔄 异步解耦 | Redis Stream 作为高性能消息队列，实现生产者和消费者之间的异步通信 |
| 🗄️ 数据持久化 | Flask 消费者服务持续消费 Redis Stream 消息，将地铁信息（trip_id、route_id、timestamp 等）写入 PostgreSQL |
| ⚡ 缓存加速 | Query API 使用 Redis 缓存高频查询结果，降低查询延迟、减轻数据库压力 |
| 🖥️ 可视化仪表盘 | 内置 Web 仪表盘（`/ui`），实时展示车辆位置、线路与运行状态 |
| 🐳 容器化部署 | docker-compose 一键启动 PostgreSQL + Redis，可选一键启动全部服务 |
| 📦 开箱即用 | 环境变量集中配置、Makefile 快捷命令、pytest 单元测试 |

---

## 🏗️ 系统架构 / Architecture

```
                    ┌─────────────────────────────────────────────────────┐
                    │                     MTA API                        │
                    │      GTFS-Realtime (Protocol Buffer / binary)      │
                    └───────────────────────┬─────────────────────────────┘
                                            │ HTTP GET (fetch_interval)
                                            ▼
                    ┌─────────────────────────────────────────────────────┐
                    │              Data Producer (Python)                │
                    │  拉取并解析 GTFS-Realtime 数据，提取车辆位置字段      │
                    └───────────────────────┬─────────────────────────────┘
                                            │ XADD
                                            ▼
                    ┌─────────────────────────────────────────────────────┐
                    │            Redis Stream (消息队列)                  │
                    │        stream: "s"   group: "subway_group"          │
                    └───────────────────────┬─────────────────────────────┘
                                            │ XREADGROUP (消费组)
                                            ▼
                    ┌─────────────────────────────────────────────────────┐
                    │       Data Consumer Service (Flask :5001)          │
                    │  消费消息 -> 类型转换 -> INSERT -> XACK               │
                    └───────────────────────┬─────────────────────────────┘
                                            │ psycopg2
                                            ▼
                    ┌─────────────────────────────────────────────────────┐
                    │            PostgreSQL (subway_positions)           │
                    │   trip_id / route_id / vehicle_id / lat / lon ...  │
                    └───────────────────────┬─────────────────────────────┘
                                            │ SELECT
                    ┌───────────────────────▼─────────────────────────────┐
                    │         Query API Service (Flask :5000)            │
                    │   RESTful API + Redis 缓存 (TTL 30s) + Web 仪表盘   │
                    └───────────────────────┬─────────────────────────────┘
                                            │
                                            ▼
                                   客户端 / 浏览器 / 移动端
```

```mermaid
flowchart LR
    A[MTA GTFS-Realtime API] -->|HTTP + Protobuf| B[Data Producer]
    B -->|XADD| C[(Redis Stream)]
    C -->|XREADGROUP| D[Data Consumer Service]
    D -->|INSERT| E[(PostgreSQL)]
    E -->|SELECT| F[Query API Service]
    F -->|缓存读写| C
    F -->|REST/JSON| G[Client / Dashboard]
```

---

## 🛠️ 技术栈 / Tech Stack

- **Python 3.10+** — 全部服务使用 Python 开发
- **Flask** — Consumer 与 Query API 的 Web 框架
- **requests** — 拉取 MTA API 数据
- **protobuf / gtfs-realtime-bindings** — 解析 GTFS-Realtime 二进制消息
- **Redis 7** — Stream 消息队列 + 查询缓存
- **PostgreSQL 16** — 数据持久化存储
- **psycopg2** — PostgreSQL 驱动
- **Docker / docker-compose** — 基础设施与部署
- **GitHub Actions** — CI 自动测试（`.github/workflows/ci.yml`）

---

## 📁 项目结构 / Project Structure

```
subway-traffic-query-system/
├── data_producer/               # 数据生产者服务（抓取 MTA GTFS-Realtime）
│   ├── config.py                #   环境变量配置
│   ├── producer.py              #   抓取 -> 解析 Protobuf -> 写入 Redis Stream
│   └── Dockerfile
├── consumer_service/            # 数据消费者服务（Redis Stream -> PostgreSQL）
│   ├── app.py                   #   Flask 控制 API + 后台消费线程
│   └── Dockerfile
├── query_service/               # 查询 API 服务（RESTful + Redis 缓存）
│   ├── app.py                   #   查询端点 + Web 仪表盘 (/ui)
│   ├── cache.py                 #   Redis 缓存封装
│   └── Dockerfile
├── utils/
│   └── redis_stream_client.py   # Redis Stream / 缓存统一客户端
├── scripts/
│   └── read_stream.py           # 调试工具：查看 Redis Stream 内容
├── tests/                       # pytest 单元测试
├── docs/
│   ├── architecture.md          # 架构详解
│   ├── api.md                   # API 参考文档
│   └── 地铁交通状况查询系统项目（项目方案）.pdf
├── database.py                  # PostgreSQL 统一客户端
├── init_db.py                   # 数据库建表脚本
├── docker-compose.yml           # PostgreSQL + Redis（+ 可选全部服务）
├── Makefile                     # 常用开发命令
├── requirements.txt             # 运行依赖
├── requirements-dev.txt         # 开发/测试依赖
├── .env.example                 # 环境变量模板
└── README.md
```

---

## 🚀 快速开始 / Quick Start

### 0. 环境要求 / Prerequisites

- Python 3.10+
- Docker + docker-compose（用于启动 Redis 和 PostgreSQL；也可使用本机安装的 Redis/PostgreSQL）
- 可选：MTA 开发者 API Key（[api.mta.info](https://api.mta.info)，部分接口需要）

### 1. 启动基础设施 / Start infrastructure

```bash
# 克隆项目后，进入项目目录
cd subway-traffic-query-system

# 创建并填写环境变量（至少修改 POSTGRES_PASSWORD）
cp .env.example .env

# 启动 PostgreSQL + Redis
docker compose up -d
```

也可以不使用 Docker，直接启动本机的 Redis 与 PostgreSQL：

```bash
redis-server --daemonize yes
# PostgreSQL 需手动创建数据库与用户：
#   CREATE USER subway_user WITH PASSWORD '...';
#   CREATE DATABASE subway_db OWNER subway_user;
```

### 2. 安装依赖 / Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
```

> 也可以直接使用 `make setup` 一步完成依赖安装与 `.env` 创建。

### 3. 初始化数据库 / Initialize the database

```bash
python init_db.py
# 输出: Database schema initialized successfully!
```

### 4. 启动三个服务 / Run the services

每个服务在**独立的终端**中运行：

```bash
# 终端 1：数据生产者（持续拉取 MTA 数据并写入 Redis Stream）
python -m data_producer.producer

# 终端 2：数据消费者（消费 Redis Stream 并写入 PostgreSQL）
python -m consumer_service.app

# 终端 3：查询 API（RESTful 接口 + 仪表盘）
python -m query_service.app
```

> 💡 快速验证：先执行 `python -m data_producer.producer --once` 拉取一批数据，
> 再查看 `python scripts/read_stream.py` 确认消息已进入 Redis Stream。

### 5. 验证 / Verify

| 地址 | 说明 |
| --- | --- |
| http://localhost:5000/ | Query API 服务信息 |
| http://localhost:5000/ui | Web 仪表盘（实时车辆位置） |
| http://localhost:5000/api/v1/positions/latest | 最新车辆位置 JSON |
| http://localhost:5000/api/v1/routes | 线路列表 |
| http://localhost:5001/health | 消费者服务健康检查 |
| http://localhost:5001/status | 消费者工作线程状态 |

### 🐳 一键容器化运行 / Run everything in Docker

```bash
docker compose --profile app up -d --build
```

该命令会依次启动 PostgreSQL、Redis、Producer、Consumer 与 Query API 五个容器。
（Producer 容器会持续向 MTA 拉取数据；Consumer 容器已设置 `AUTOSTART=true`，
启动后会自动开始消费消息，无需手动干预。）

---

## 📖 API 参考 / API Reference

完整文档见 [docs/api.md](docs/api.md)。常用端点示例：

```bash
# 最新 20 条车辆位置
curl "http://localhost:5000/api/v1/positions/latest?limit=20"

# 按线路查询（如 A 线）
curl "http://localhost:5000/api/v1/positions/route/A?limit=50"

# 按时间范围查询（ISO 时间或 Unix 时间戳）
curl "http://localhost:5000/api/v1/positions/time-range?start=2026-06-07T00:00:00&end=2026-06-07T23:59:59"

# 线路列表
curl "http://localhost:5000/api/v1/routes"

# 数据库统计
curl "http://localhost:5000/api/v1/stats"
```

---

## ⚙️ 配置说明 / Configuration

所有配置通过环境变量管理（参见 [.env.example](.env.example)），核心变量：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `MTA_API_URL` | MTA NYCT Subway Realtime 地址 | GTFS-Realtime 数据源 |
| `FETCH_INTERVAL` | `30` | 生产者抓取间隔（秒） |
| `STREAM_NAME` | `s` | Redis Stream 名称（生产者/消费者共用） |
| `REDIS_HOST` / `REDIS_PORT` | `localhost` / `6379` | Redis 连接 |
| `POSTGRES_HOST` / `PORT` / `DB` / `USER` / `PASSWORD` | — | PostgreSQL 连接 |
| `QUERY_API_PORT` | `5000` | Query API 端口 |
| `CONSUMER_SERVICE_PORT` | `5001` | Consumer 服务端口 |
| `CACHE_ENABLED` / `CACHE_TTL` | `true` / `30` | 查询缓存开关与过期时间（秒） |

---

## 🧪 测试 / Testing

```bash
make test        # 等价于: python -m pytest -v
make compile     # 编译检查所有 Python 文件
```

测试覆盖：GTFS-Realtime 字段提取、Redis Stream 字段序列化、数据库时间工具函数、
消费者类型转换等纯逻辑（无需真实 Redis / PostgreSQL 即可运行）。

---

## 🔧 常见问题 / Troubleshooting

- **Producer 报 `HTTPError: 403`**：MTA 部分接口需要 API Key，在 `.env` 中配置 `MTA_API_KEY`。
- **Consumer 启动后没有数据入库**：确认 Producer 已在运行，并调用
  `curl -X POST http://localhost:5001/start` 启动消费线程。
- **查询接口报数据库连接错误**：确认 PostgreSQL 已启动、`python init_db.py` 已执行、
  `.env` 中的账号密码正确。
- **端口被占用**：5000/5001 分别用于 Query API 与 Consumer，可在 `.env` 中修改。

---

## 🗺️ 后续规划 / Roadmap

- [ ] 增加 TripUpdates / ServiceAlerts 数据类型的采集与查询
- [ ] 基于经纬度的实时地图可视化
- [ ] 查询接口接入 Swagger/OpenAPI 文档
- [ ] 消息补偿机制：消费失败消息重试与死信队列
- [ ] 接入真实 MTA 数据后的集成测试（需要 API Key 与 Redis/PostgreSQL 环境）

> ✅ CI 已内置：推送或提 PR 时，GitHub Actions 会自动在 Python 3.10/3.11/3.12
> 上运行单元测试（见 `.github/workflows/ci.yml`）。

---

## 📄 许可证 / License

[MIT](LICENSE)

---

*本系统为个人学习项目，数据来源于 [MTA GTFS-Realtime](https://new.mta.info/developers)，仅供学习研究使用。*
