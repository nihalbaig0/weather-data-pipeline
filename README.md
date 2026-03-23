# Weather Data Pipeline

End-to-end data pipeline that ingests live weather data from the
[Weatherstack API](https://weatherstack.com/), transforms it with
[dbt](https://www.getdbt.com/), orchestrates everything through
[Apache Airflow 3](https://airflow.apache.org/), and visualises the
results in [Apache Superset](https://superset.apache.org/).

All services run in Docker via a single `docker-compose.yml`.

## Screenshots

### Superset Dashboard — Wind Speed Over Time
![Superset Dashboard](docs/superset-dashboard.png)

### Airflow DAG Run — Ingest + Transform Success
![Airflow DAG Run](docs/airflow-dag-run.png)

## Architecture

```
Weatherstack API
      │
      ▼
┌───────────┐    ┌──────────┐    ┌───────────┐    ┌───────────┐
│  Airflow   │───▶│ Postgres │◀───│    dbt    │    │ Superset  │
│ (ingest +  │    │  (raw +  │    │ (staging  │    │ (charts + │
│  orchestr) │    │  marts)  │    │  + marts) │    │  dashbds) │
└───────────┘    └──────────┘    └───────────┘    └───────────┘
      │               ▲                                │
      └───────────────┘────────────────────────────────┘
                   my_network (Docker bridge)
```

| Service | Image | Port |
|---------|-------|------|
| **db** | `postgres:14.17` | `localhost:5000` → 5432 |
| **af** | `weather-airflow:3.0.0-docker` (custom) | `localhost:8080` |
| **dbt** | `ghcr.io/dbt-labs/dbt-postgres:1.9.latest` | — (runs on demand) |
| **redis** | `redis:7` | `localhost:6379` |
| **superset** | `apache/superset:3.0.0-py310` | `localhost:8088` |

## Project Structure

```
weather-data-project/
├── .env.example              # Template — copy to .env
├── .gitignore
├── Dockerfile.airflow        # Extends Airflow with Docker provider
├── docker-compose.yml        # All services
│
├── airflow/dags/
│   ├── orchestrator.py       # Ingest-only DAG (30 min)
│   └── dbt-orchestrator.py   # Ingest + dbt transform DAG (5 min)
│
├── api-request/
│   ├── api_request.py        # Weatherstack client (retry, mock fallback)
│   └── insert_record.py      # Creates dev.raw_weather_data, inserts rows
│
├── dbt/
│   ├── profiles.yml          # Connection profile for dbt
│   └── my_project/
│       ├── dbt_project.yml
│       └── models/
│           ├── sources/sources.yml
│           ├── staging/stg_weather_data.sql   # View over raw data
│           └── mart/
│               ├── weather_report.sql         # Table: per-row report
│               └── daily_average.sql          # Table: daily aggregates
│
├── docker/                   # Superset config + entrypoint scripts
│   ├── .env                  # Superset-specific env (not committed)
│   ├── superset_config.py
│   ├── docker-init.sh
│   └── docker-bootstrap.sh
│
└── postgres/
    ├── airflow_init.sql      # Creates airflow user + airflow_db
    └── superset_init.sql     # Creates superset user + superset_db
```

## Prerequisites

- Docker Engine 20+ with the Compose plugin (or standalone `docker-compose`)
- A [Weatherstack](https://weatherstack.com/) API key (free tier works)

## Quick Start

### 1. Clone and configure

```bash
git clone <repo-url> && cd weather-data-project
cp .env.example .env
```

Edit `.env`:

```dotenv
# Required: host docker group GID so Airflow can use docker.sock
DOCKER_GID=110   # run: stat -c '%g' /var/run/docker.sock

# Required: your Weatherstack key
WEATHERSTACK_API_KEY=your_key_here

# Optional: falls back to mock data when rate-limited (default true)
WEATHER_USE_MOCK_ON_429=true
```

### 2. Set `WEATHER_PROJECT_HOST_ROOT`

In `docker-compose.yml`, update the `WEATHER_PROJECT_HOST_ROOT` env var
under the `af` service to the **absolute path** of this project on your
host machine. DockerOperator bind-mounts are resolved on the host, not
inside the Airflow container.

```yaml
WEATHER_PROJECT_HOST_ROOT: /absolute/path/to/weather-data-project
```

### 3. Create Superset env file

```bash
cp docker/.env.example docker/.env   # if an example exists
# Otherwise the file is already present — verify DATABASE_DB=superset_db
```

Key vars in `docker/.env`:

| Variable | Value | Notes |
|----------|-------|-------|
| `DATABASE_DB` | `superset_db` | Must match `superset_init.sql` |
| `DATABASE_HOST` | `db` | Docker service name |
| `DATABASE_USER` | `superset` | Must match `superset_init.sql` |
| `DATABASE_PASSWORD` | `superset` | Must match `superset_init.sql` |
| `REDIS_HOST` | `redis` | Docker service name |

### 4. Start the stack

```bash
docker-compose up --build -d
```

Wait ~60 seconds for all services to initialise. Check health:

```bash
docker ps --format 'table {{.Names}}\t{{.Status}}'
```

### 5. Access the UIs

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow** | http://localhost:8080 | `admin` / check generated password (see below) |
| **Superset** | http://localhost:8088 | `admin` / `admin` |

**Airflow password** is auto-generated on first start:

```bash
docker exec airflow_container python -c "
import json; from pathlib import Path
print(json.loads(Path('/opt/airflow/simple_auth_manager_passwords.json.generated').read_text())['admin'])
"
```

### 6. Verify the pipeline

1. In Airflow UI, unpause `weather-dbt-orchestrator`.
2. Trigger it manually or wait for the 5-minute schedule.
3. Check Postgres:

```bash
docker exec postgres_container psql -U db_user -d db -c \
  "SELECT COUNT(*) FROM dev.raw_weather_data;"
```

### 7. Create a Superset chart

1. Go to **Datasets → + Dataset**.
2. Select database `PostgreSQL`, schema `dev`, table `weather_report`.
3. Create a **Time-series Line Chart**:
   - **Time column:** `inserted_at_local`
   - **Time grain:** `Minute`
   - **Metric:** `AVG(temperature)` or `AVG(wind_speed)`
4. Click **Update Chart**.

## Data Flow

```
Weatherstack API  →  api_request.py (fetch/retry/mock)
                         │
                         ▼
                  insert_record.py
                         │
                         ▼
              dev.raw_weather_data  (Postgres table)
                         │
                    dbt run ──────────────────────────────
                         │                │               │
                         ▼                ▼               ▼
              dev.stg_weather_data   dev.weather_report  dev.daily_average
                    (view)              (table)            (table)
                                          │
                                          ▼
                                    Superset charts
```

## Debugging Guide

### Airflow container won't start

**Symptom:** `airflow_container` exits immediately or keeps restarting.

**Check logs:**
```bash
docker logs airflow_container --tail 50
```

**Common causes:**
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` can't reach Postgres →
  make sure `db` is up: `docker logs postgres_container`
- Postgres init scripts didn't run (data dir already existed) →
  create the `airflow_db` manually:
  ```bash
  docker exec postgres_container psql -U db_user -d db -c \
    "CREATE USER airflow WITH PASSWORD 'airflow'; CREATE DATABASE airflow_db OWNER airflow;"
  ```

### `ContainerConfig` error on `docker-compose up`

**Symptom:**
```
KeyError: 'ContainerConfig'
```

**Cause:** Bug in docker-compose v1 (1.29.x) when recreating containers.

**Fix:** Remove then recreate the offending service:
```bash
docker-compose rm -sf af
docker-compose up -d af
```

Or upgrade to Docker Compose V2 (`docker compose` instead of `docker-compose`).

### Superset: `database "superset" does not exist`

**Cause:** `DATABASE_DB` in `docker/.env` doesn't match what
`postgres/superset_init.sql` creates.

**Fix:** Ensure `DATABASE_DB=superset_db` in `docker/.env` (not `superset`).

If Postgres was already initialised before the SQL file was added:
```bash
docker exec postgres_container psql -U db_user -d db -c \
  "CREATE USER superset WITH PASSWORD 'superset'; CREATE DATABASE superset_db OWNER superset;"
```

### Superset: `Error -3 connecting to redis:6379`

**Cause:** Redis service is not on the same Docker network as Superset.

**Fix:** Ensure `redis` has `networks: [my_network]` in `docker-compose.yml`.

### dbt: `relation "stg_weather_data" already exists`

**Cause:** A previous dbt run failed mid-way through a table materialisation,
leaving behind backup/temp tables.

**Fix:** Run with `--full-refresh`:
```bash
docker-compose run --rm dbt run --full-refresh
```

Or drop the stale object:
```bash
docker exec postgres_container psql -U db_user -d db -c \
  "DROP TABLE IF EXISTS dev.stg_weather_data CASCADE;"
```

### dbt: `relation "dev.raw_weather_data" does not exist`

**Cause:** dbt ran before the ingest task created the source table.

**Fix:** Run the ingest DAG first, or trigger the `weather-dbt-orchestrator`
DAG (which ingests then transforms).

### Weatherstack: `429 Too Many Requests`

**Cause:** Free-tier Weatherstack plans have tight rate limits (~100 calls/month).

**Symptoms:**
- Task logs show `Rate limited (429). Waiting ...`
- Task fails after 4 retries

**Fix:**
- Set `WEATHER_USE_MOCK_ON_429=true` in `.env` so the pipeline falls back
  to mock data instead of failing.
- Increase DAG schedule interval (currently 5 minutes; 30+ recommended for
  free plans).
- Upgrade your Weatherstack plan for higher limits.

### Airflow task logs: `No host supplied`

**Symptom:**
```
Could not read served logs: Invalid URL 'http://:8793/log/...'
```

**Cause:** Airflow 3 can't resolve its own hostname inside Docker.

**Fix:** Already handled in `docker-compose.yml`:
```yaml
AIRFLOW__CORE__HOSTNAME_CALLABLE: airflow.utils.net.get_host_ip_address
```

If still occurring, ensure the `af` service has `hostname: airflow`.

### Airflow 3 startup race (`ConnectError 111`)

**Symptom:** Tasks fail with `httpx.ConnectError: [Errno 111] Connection refused`
immediately after Airflow starts.

**Cause:** LocalExecutor tries to reach the execution API before the webserver
is ready.

**Fix:** Already handled via env vars:
```yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://127.0.0.1:8080/execution/
AIRFLOW__API__WORKERS: "1"
AIRFLOW__WORKERS__EXECUTION_API_RETRIES: "40"
AIRFLOW__WORKERS__EXECUTION_API_RETRY_WAIT_MIN: "2.0"
```

### Superset chart shows only one data point

**Possible causes:**

1. **Time grain too coarse** — If all data is from the same day and grain is
   `Day`, it collapses to one point. Set grain to `Minute`.
2. **Wrong time column** — Use `inserted_at_local` (ingestion time), not
   `weather_time_local` (API observation time, which can be identical across
   rows when using mock data).
3. **Not enough data yet** — Wait for more DAG runs to accumulate rows.

### Reset everything (nuclear option)

```bash
docker-compose down -v
rm -rf postgres/data
docker-compose up --build -d
```

This destroys all data and volumes, re-runs init scripts, and starts fresh.

## Environment Variables Reference

### `.env` (project root — loaded by docker-compose)

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `DOCKER_GID` | Yes | `0` | Host docker group GID |
| `WEATHERSTACK_API_KEY` | Yes | — | API key from weatherstack.com |
| `WEATHER_QUERY` | No | `New York` | City to query |
| `WEATHER_USE_MOCK_ON_429` | No | `true` | Use mock data on rate limit |

### `docker/.env` (Superset config)

| Variable | Value | Description |
|----------|-------|-------------|
| `DATABASE_DB` | `superset_db` | Superset metadata DB name |
| `DATABASE_HOST` | `db` | Postgres service name |
| `DATABASE_USER` | `superset` | DB user |
| `DATABASE_PASSWORD` | `superset` | DB password |
| `REDIS_HOST` | `redis` | Redis service name |
