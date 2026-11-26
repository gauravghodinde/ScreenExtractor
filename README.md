# SceneExtractor

SceneExtractor is a distributed app that lets you upload a video, index its transcript, and search for matching moments using natural language.

This README is intentionally beginner-friendly and Windows-first.

## What This Project Does

- Uploads videos through a web UI.
- Processes videos in the background with a Python worker.
- Stores metadata in PostgreSQL and files in MinIO.
- Lets you search transcript content and generate clips.

## Architecture At A Glance

Core services in this repo:

- Frontend: Next.js app on port `3000`
- Orchestrator: Go API on port `8080`
- Search API: Python FastAPI service on port `8000`
- Worker: Python background processor
- Redis: Queue
- PostgreSQL: Job metadata
- MinIO: Object storage

```mermaid
graph TD
    User[Browser] --> Frontend[Next.js Frontend :3000]
    Frontend --> Orchestrator[Go Orchestrator :8080]
    Orchestrator --> Redis[Redis Queue]
    Orchestrator --> Postgres[(PostgreSQL)]
    Orchestrator --> MinIO[(MinIO)]
    Redis --> Worker[Python Worker]
    Worker --> MinIO
    Frontend --> SearchAPI[Python Search API :8000 via /api]
```

## Before You Start

Install these tools first:

- Docker Desktop (includes Docker Compose)
- PowerShell 7+ recommended (Windows PowerShell also works)
- Go 1.23+
- Python 3.10+
- Node.js 20+
- FFmpeg (required for worker media processing)

Quick install tips:

- Windows FFmpeg: install via `winget install Gyan.FFmpeg`
- Verify installs:
  - `docker --version`
  - `docker compose version`
  - `go version`
  - `python --version`
  - `node --version`
  - `ffmpeg -version`

## Fastest Way To Run (Windows, Recommended)

This repo already includes PowerShell scripts in the `local/` folder.

### Step 1: Start infrastructure (Docker)

Open a PowerShell terminal at repository root:

```powershell
cd local
.\1-start-infra.ps1
```

This starts:

- PostgreSQL on `localhost:5433`
- Redis on `localhost:6380`
- MinIO API on `localhost:9000`
- MinIO Console on `localhost:9001`
- pgAdmin on `localhost:5050`

### Step 2: Start app services (separate terminals)

Open 3-4 additional PowerShell terminals.

Terminal A (Orchestrator):

```powershell
cd local
.\2-start-orchestrator.ps1
```

Terminal B (Worker):

```powershell
cd local
.\3-start-worker.ps1
```

Terminal C (Frontend):

```powershell
cd local
.\4-start-frontend.ps1
```

Terminal D (Search API, optional but recommended):

```powershell
cd local
.\5-start-search-api.ps1
```

### Step 3: Open the app

Open your browser to:

- Frontend: http://localhost:3000

## Access Points And Credentials

| Service | URL | Credentials |
|---|---|---|
| Frontend | http://localhost:3000 | None |
| Orchestrator API | http://localhost:8080 | None |
| Search API | http://localhost:8000 | None |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| pgAdmin | http://localhost:5050 | `admin@example.com` / `admin` |
| PostgreSQL | `localhost:5433` | `scene_user` / `scene_pass` |

## First End-To-End Test (No Guesswork)

1. Start all services using the script flow above.
2. Open http://localhost:3000.
3. Upload a small video file (with subtitles/transcript-friendly audio).
4. Wait for processing to complete.
5. Search with a phrase from the video.
6. Create/download a clip from the matched result.

If something fails, go to the troubleshooting section below.

## Manual Run (Without Startup Scripts)

If you want full control, run everything manually.

### 1) Start infra only

```powershell
cd local
docker compose up -d
docker compose ps
```

Wait until services are healthy.

### 2) Run Go orchestrator

```powershell
cd go
go mod download
go run ./cmd/orchestrator/main.go
```

### 3) Run Python worker

```powershell
cd worker
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:PYTHONPATH = (Resolve-Path .\src)
python -m scene_seeker_worker.worker
```

### 4) Run Python search API

```powershell
cd worker
.\venv\Scripts\Activate.ps1
$env:PYTHONPATH = (Resolve-Path .\src)
uvicorn scene_seeker_worker.search_api:app --host 0.0.0.0 --port 8000
```

### 5) Run frontend

```powershell
cd frontend
npm install
npm run dev
```

## Full Docker Mode (Alternative)

If you prefer running app + infra with Docker:

```powershell
cd infra
docker compose up -d --build
```

This starts orchestrator, worker, api, and infra containers. You may still run frontend locally from `frontend/`.

## Important Environment Files

Used by local scripts:

- `local/.env.orchestrator`
- `local/.env.worker`

If these are missing, create them with values matching your ports/hosts.

Common defaults:

```env
# Database
PG_HOST=localhost
PG_PORT=5433
PG_USER=scene_user
PG_PASS=scene_pass
PG_DB=scene_seeker

# Redis
REDIS_ADDR=localhost:6380

# MinIO
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin

# Buckets
S3_BUCKET_UPLOADS=scene-uploads
S3_BUCKET_RESULTS=scene-results

# Service ports
PORT=8080
WORKER_SEARCH_ADDR=http://localhost:8000
```

## Useful Commands

Check infra logs:

```powershell
cd local
docker compose logs -f
```

Check only Redis logs:

```powershell
cd local
docker compose logs -f redis
```

Stop infrastructure:

```powershell
cd local
.\stop-all.ps1
```

Hard reset (removes DB/Redis/MinIO persisted data):

```powershell
cd local
docker compose down -v
docker compose up -d
```

## API Quick Test

PowerShell upload example:

```powershell
Invoke-WebRequest `
  -Uri "http://localhost:8080/upload" `
  -Method Post `
  -InFile "C:\path\to\video.mp4" `
  -Headers @{ "X-Filename" = "video.mp4" } `
  -ContentType "application/octet-stream"
```

Search example:

```bash
curl -X POST http://localhost:8080/query_clip \
  -H "Content-Type: application/json" \
  -d '{"query":"hello world","clip_duration":15}'
```

## Troubleshooting

### Port already in use

Symptoms: one of the services fails to start.

Fix:

1. Find process using the port (example `3000`):
   ```powershell
   netstat -ano | findstr :3000
   ```
2. Stop conflicting process or change port mapping in `local/docker-compose.yml`.
3. Update matching env vars in `local/.env.orchestrator` and `local/.env.worker`.

### Worker is running but jobs are not processed

Checks:

```powershell
docker exec -it local-redis-1 redis-cli ping
docker exec -it local-redis-1 redis-cli LLEN scene_jobs
```

If queue grows and never drains, inspect worker terminal for Python/FFmpeg errors.

### FFmpeg command not found

Install FFmpeg and restart the worker terminal.

```powershell
ffmpeg -version
```

### Python package install issues

Use the worker venv and reinstall:

```powershell
cd worker
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt
```

### Frontend cannot reach backend

Make sure:

- Orchestrator is running on `8080`
- Search API is running on `8000`
- Frontend is running on `3000`
- Browser devtools Network tab does not show failed `/api/*` requests

## Project Structure

```text
scenextracter/
  frontend/    # Next.js web app
  go/          # Go orchestrator service
  worker/      # Python worker + search API
  infra/       # full docker-compose setup
  local/       # Windows-friendly startup scripts + infra-only compose
  README.md
  SETUP.md
```

## Additional Docs

- `SETUP.md` contains extended setup notes.
- `local/README.md` explains script-based local workflows.

## Common Beginner Checklist

Before saying "it does not work", verify all of these:

- Docker Desktop is running.
- `1-start-infra.ps1` completed without errors.
- Orchestrator terminal is running.
- Worker terminal is running.
- Frontend terminal is running.
- Search API terminal is running (recommended).
- You can open http://localhost:3000.
- You can open http://localhost:8080/healthz.
- You can open http://localhost:8000/docs.

If you still get stuck, collect logs from each running terminal and `docker compose logs -f` from the `local/` folder.









## growthx.club code

UWKQ4Y
