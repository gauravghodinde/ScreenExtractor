# Setup Guide

Step-by-step instructions for running SceneExtractor on your local machine.

---

## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Docker & Compose | Latest | [docker.com](https://www.docker.com/products/docker-desktop/) |
| Go | 1.23+ | [go.dev](https://go.dev/dl/) |
| Python | 3.10+ | [python.org](https://www.python.org/downloads/) |
| Node.js | 20+ | [nodejs.org](https://nodejs.org/) |
| FFmpeg | Latest | [ffmpeg.org](https://ffmpeg.org/download.html) |

**Verify your installs:**

```bash
docker --version && docker compose version
go version
python --version
node --version
ffmpeg -version
```

> [!TIP]
> **Windows users** can install FFmpeg via `winget install Gyan.FFmpeg`.

---

## Option A — Full Docker

Spin up everything (infrastructure + application services) in containers.

```bash
cd infra
docker compose up -d --build
```

This starts PostgreSQL, Redis, MinIO, the Go orchestrator, Python worker, and Search API. The **frontend** is not included — run it separately (see [Frontend](#5-frontend) below).

---

## Option B — Hybrid Local Development (Recommended)

Run infrastructure in Docker and application services natively for faster iteration.

### 1. Infrastructure

```bash
cd local
docker compose up -d
docker compose ps          # wait until all services are "healthy"
```

| Service | Host Port | Purpose |
|---|---|---|
| PostgreSQL | `5433` | Job metadata |
| Redis | `6380` | Job queue |
| MinIO | `9000` / `9001` | Object storage / Web console |
| pgAdmin | `5050` | Database admin UI |

---

### 2. Go Orchestrator

```bash
cd go
go mod download
go run ./cmd/orchestrator
```

Listens on **http://localhost:8080**.

<details>
<summary>Environment variables</summary>

Create `go/.env` (or copy from `local/.env.orchestrator`):

```env
PG_HOST=localhost
PG_PORT=5433
PG_USER=scene_user
PG_PASS=scene_pass
PG_DB=scene_seeker
REDIS_ADDR=localhost:6380
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
BUCKET_UPLOADS=scene-uploads
PORT=8080
WORKER_SEARCH_ADDR=http://localhost:8000
```
</details>

---

### 3. Python Worker

```bash
cd worker
python -m venv venv
source venv/bin/activate        # Linux / macOS
# venv\Scripts\Activate.ps1     # Windows PowerShell

pip install -r requirements.txt
cd src
python -m scene_seeker_worker.worker
```

<details>
<summary>Environment variables</summary>

Create `worker/.env` (or copy from `local/.env.worker`):

```env
REDIS_ADDR=localhost:6380
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
PG_HOST=localhost
PG_PORT=5433
PG_USER=scene_user
PG_PASS=scene_pass
PG_DB=scene_seeker
S3_BUCKET_UPLOADS=scene-uploads
S3_BUCKET_RESULTS=scene-results
```
</details>

---

### 4. Search API

Uses the same virtualenv as the worker:

```bash
cd worker
source venv/bin/activate
cd src
uvicorn scene_seeker_worker.search_api:app --host 0.0.0.0 --port 8000
```

Docs available at **http://localhost:8000/docs**.

---

### 5. Frontend

```bash
cd frontend
npm install
npm run dev
```

Open **http://localhost:3000**.

---

## Windows Quick-Start Scripts

PowerShell scripts in `local/` automate the above steps:

| Script | What it does |
|---|---|
| `1-start-infra.ps1` | Starts Docker infrastructure |
| `2-start-orchestrator.ps1` | Runs the Go orchestrator |
| `3-start-worker.ps1` | Runs the Python worker |
| `4-start-frontend.ps1` | Runs the Next.js dev server |
| `5-start-search-api.ps1` | Runs the FastAPI search service |
| `stop-all.ps1` | Stops everything |

Run each in a separate PowerShell terminal:

```powershell
cd local
.\1-start-infra.ps1
# ... open new terminals for each subsequent script
```

---

## Access Points

| Service | URL | Credentials |
|---|---|---|
| Frontend | http://localhost:3000 | — |
| Orchestrator API | http://localhost:8080 | — |
| Search API Docs | http://localhost:8000/docs | — |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| pgAdmin | http://localhost:5050 | `admin@example.com` / `admin` |
| PostgreSQL | `localhost:5433` | `scene_user` / `scene_pass` |

---

## Troubleshooting

### Port conflicts

Default host ports: `5433`, `6380`, `9000`, `9001`, `5050`. If any collide, edit the `ports` mapping in `local/docker-compose.yml` and update the corresponding `.env` files.

### Worker not processing jobs

```bash
docker exec -it local-redis-1 redis-cli ping          # → PONG
docker exec -it local-redis-1 redis-cli LLEN scene_jobs
```

If the queue grows but never drains, check the worker terminal for Python or FFmpeg errors.

### Full reset

```bash
cd local
docker compose down -v          # wipes all data volumes
docker compose up -d            # fresh start
```
