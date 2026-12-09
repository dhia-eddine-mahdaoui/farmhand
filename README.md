# farmhand

A render-farm scheduler for VFX and animation pipelines. It spreads frame rendering and other batch work across a pool of machines, keeps every show getting its fair share, and shows what the farm is doing at a glance.

![Dashboard](docs/dashboard.png)

## Features

- **Frame-range jobs**: a job like `frames 1001-1040, chunk 5` is split into tasks automatically.
- **Fair-share scheduling**: each show has a weight and an optional cap on concurrent tasks; within a show, priority then age decides.
- **Dependencies**: a comp job can wait on a sim job. If a parent fails or is cancelled, its children are cancelled too.
- **Retries**: failed frames are retried up to `max_retries`; failed jobs can be re-run with one click.
- **Worker agents** register, heartbeat, pull work, stream logs and report exit codes.
- **Dead-worker recovery**: workers that stop heartbeating are marked dead and their tasks are requeued without using up a retry.
- **Observability**: live dashboard, JSON `/stats`, Prometheus `/metrics` and OpenAPI docs at `/docs`.
- SQLite (WAL) storage, no external services needed. Docker Compose setup included.

## Architecture

```mermaid
flowchart LR
  CLI[submit scripts / pipeline tools] -->|POST /jobs| API
  UI[dashboard] -->|GET /stats /jobs /workers| API
  PROM[Prometheus] -->|GET /metrics| API
  subgraph Coordinator [Coordinator - FastAPI]
    API[HTTP API] --> SVC[state machine] --> DB[(SQLite)]
    SVC --> SCH[fair-share scheduler]
    REAP[dead-worker reaper] --> SVC
  end
  W1[worker] & W2[worker] & W3[worker] -->|register, heartbeat, poll, logs, complete| API
```

## Installation

Requires Python 3.11+.

```bash
git clone https://github.com/dhia-eddine-mahdaoui/farmhand.git
cd farmhand
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Usage

**Run locally**

```bash
uvicorn farmhand.api:get_app --factory --port 8000   # coordinator + dashboard
python -m farmhand.worker --hostname w1              # start one or more workers
python -m farmhand.worker --hostname w2
python scripts/demo.py                               # submit a sample workload
```

Open http://localhost:8000 for the dashboard and http://localhost:8000/docs for the API.

**Run with Docker**

```bash
docker compose up --build                 # coordinator + 4 workers
docker compose --profile metrics up       # adds Prometheus on :9090
```

**Submit a job**

```bash
curl -X PUT localhost:8000/shows -H 'content-type: application/json' -d '{"name":"orchard","weight":2}'
curl -X POST localhost:8000/jobs -H 'content-type: application/json' -d '{
  "name":"sh010_beauty","show":"orchard","priority":60,
  "command":"python -m farmhand.fake_render --start {start} --end {end}",
  "frame_start":1,"frame_end":48,"chunk":4,"max_retries":2,"depends_on":[]}'
```

`{start}` and `{end}` are filled in per task. `farmhand.fake_render` simulates a renderer and can be told to fail (`--fail-frames 7`) or be flaky (`--flaky 0.3`).

**Configuration**

| Variable | Default | |
| --- | --- | --- |
| `FARMHAND_URL` | `http://localhost:8000` | coordinator URL used by workers |
| `FARMHAND_HEARTBEAT_TIMEOUT` | `15` | seconds before a silent worker is declared dead |
| `FARMHAND_ALLOWED` | `python` | executables workers are allowed to run |

## Tests

```bash
pytest
```

## Project layout

```
farmhand/
  scheduler.py    fair-share policy, frame splitting, cycle detection
  service.py      task/job state machine, metrics
  api.py          FastAPI app and reaper loop
  worker.py       worker agent
  fake_render.py  simulated render command
  static/         dashboard
scripts/demo.py   sample workload
```
