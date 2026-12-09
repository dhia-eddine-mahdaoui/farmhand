"""HTTP API for the coordinator."""
import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, PlainTextResponse
from pydantic import BaseModel, Field

from .service import BadRequest, Conflict, Coordinator, NotFound

STATIC = Path(__file__).parent / "static"


class ShowIn(BaseModel):
    name: str
    weight: float = 1.0
    max_running: Optional[int] = Field(None, ge=1)


class JobIn(BaseModel):
    name: str
    show: str
    command: str = Field(description="Command template; {start} and {end} are replaced per task")
    frame_start: int
    frame_end: int
    chunk: int = 1
    priority: int = 50
    max_retries: int = Field(2, ge=0, le=20)
    depends_on: list[int] = []


class RegisterIn(BaseModel):
    hostname: str


class LogsIn(BaseModel):
    worker_id: str
    lines: list[str]


class CompleteIn(BaseModel):
    worker_id: str
    exit_code: int


def create_app(db_path: Optional[str] = None, heartbeat_timeout: Optional[float] = None,
               reaper_interval: float = 2.0, run_reaper: bool = True) -> FastAPI:
    db_path = db_path or os.environ.get("FARMHAND_DB", "farmhand.db")
    timeout = heartbeat_timeout or float(os.environ.get("FARMHAND_HEARTBEAT_TIMEOUT", "15"))
    coord = Coordinator(db_path, heartbeat_timeout=timeout)

    @asynccontextmanager
    async def lifespan(app):
        async def reaper():
            while True:
                await asyncio.sleep(reaper_interval)
                coord.reap_dead_workers()

        task = asyncio.create_task(reaper()) if run_reaper else None
        yield
        if task:
            task.cancel()

    app = FastAPI(title="farmhand", description="Mini render-farm coordinator", lifespan=lifespan)
    app.state.coord = coord

    @app.exception_handler(NotFound)
    async def _nf(_, e):
        from fastapi.responses import JSONResponse
        return JSONResponse({"detail": f"not found: {e}"}, status_code=404)

    @app.exception_handler(Conflict)
    async def _cf(_, e):
        from fastapi.responses import JSONResponse
        return JSONResponse({"detail": str(e)}, status_code=409)

    @app.exception_handler(BadRequest)
    async def _br(_, e):
        from fastapi.responses import JSONResponse
        return JSONResponse({"detail": str(e)}, status_code=400)

    @app.get("/", include_in_schema=False)
    def dashboard():
        return FileResponse(STATIC / "index.html")

    @app.get("/healthz")
    def healthz():
        return {"ok": True}

    # shows
    @app.put("/shows")
    def put_show(s: ShowIn):
        return coord.upsert_show(s.name, s.weight, s.max_running)

    @app.get("/shows")
    def shows():
        return coord.list_shows()

    # jobs
    @app.post("/jobs", status_code=201)
    def submit(j: JobIn):
        return coord.submit_job(**j.model_dump())

    @app.get("/jobs")
    def jobs():
        return coord.list_jobs()

    @app.get("/jobs/{job_id}")
    def job(job_id: int):
        return coord.get_job(job_id)

    @app.post("/jobs/{job_id}/cancel")
    def cancel(job_id: int):
        return coord.cancel_job(job_id)

    @app.post("/jobs/{job_id}/retry")
    def retry(job_id: int):
        return coord.retry_failed(job_id)

    @app.get("/tasks")
    def tasks(status: Optional[str] = None, job_id: Optional[int] = None, limit: int = 200):
        return coord.list_tasks(status, job_id, min(limit, 1000))

    @app.get("/tasks/{task_id}/logs")
    def logs(task_id: int, after: int = 0):
        return coord.get_logs(task_id, after)

    # workers
    @app.post("/workers/register")
    def register(r: RegisterIn):
        return {"worker_id": coord.register_worker(r.hostname)}

    @app.post("/workers/{wid}/heartbeat")
    def heartbeat(wid: str):
        coord.heartbeat(wid)
        return {"ok": True}

    @app.post("/workers/{wid}/poll")
    def poll(wid: str):
        return {"task": coord.poll(wid)}

    @app.get("/workers")
    def workers():
        return coord.list_workers()

    @app.post("/tasks/{task_id}/logs")
    def push_logs(task_id: int, body: LogsIn):
        coord.append_logs(body.worker_id, task_id, body.lines)
        return {"ok": True}

    @app.post("/tasks/{task_id}/complete")
    def complete(task_id: int, body: CompleteIn):
        return {"result": coord.complete(body.worker_id, task_id, body.exit_code)}

    # observability
    @app.get("/stats")
    def stats():
        return coord.stats()

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics():
        return coord.metrics_text()

    return app


app = None


def get_app():  # uvicorn --factory farmhand.api:get_app
    return create_app()
