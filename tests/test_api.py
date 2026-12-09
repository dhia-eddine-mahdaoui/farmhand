import sys

import pytest
from fastapi.testclient import TestClient

from farmhand.api import create_app
from farmhand.worker import Worker


@pytest.fixture
def client():
    with TestClient(create_app(":memory:", run_reaper=False)) as c:
        yield c


def test_end_to_end_over_http(client):
    client.put("/shows", json={"name": "demo", "weight": 2})
    r = client.post("/jobs", json={"name": "shot010", "show": "demo", "command": "python -m x {start} {end}",
                                   "frame_start": 1, "frame_end": 2, "chunk": 1})
    assert r.status_code == 201
    wid = client.post("/workers/register", json={"hostname": "h"}).json()["worker_id"]
    t = client.post(f"/workers/{wid}/poll").json()["task"]
    assert client.post(f"/tasks/{t['id']}/logs", json={"worker_id": wid, "lines": ["hi"]}).status_code == 200
    assert client.post(f"/tasks/{t['id']}/complete", json={"worker_id": wid, "exit_code": 0}).json()["result"] == "done"
    assert client.get(f"/tasks/{t['id']}/logs").json()[-1]["line"] == "hi"
    assert client.get("/stats").json()["tasks"]["done"] == 1
    assert "farmhand_tasks" in client.get("/metrics").text
    assert client.get("/").status_code == 200


def test_error_mapping(client):
    assert client.get("/jobs/42").status_code == 404
    bad = {"name": "n", "show": "s", "command": "c", "frame_start": 5, "frame_end": 1}
    assert client.post("/jobs", json=bad).status_code == 400
    assert client.post("/jobs", json={**bad, "frame_end": 9, "depends_on": [7]}).status_code == 400
    wid = client.post("/workers/register", json={"hostname": "h"}).json()["worker_id"]
    assert client.post(f"/tasks/1/complete", json={"worker_id": wid, "exit_code": 0}).status_code == 404


def test_worker_command_allowlist():
    w = Worker("http://unused", allowed="python")
    assert w.build_argv("python -m farmhand.fake_render --start {start} --end {end}", 1, 3)[0] == sys.executable
    with pytest.raises(PermissionError):
        w.build_argv("rm -rf /", 1, 1)


def test_real_worker_runs_task_and_reports_failure(client):
    """Drive the real Worker class against the in-process API (no sockets)."""
    client.post("/jobs", json={"name": "ok", "show": "s", "frame_start": 1, "frame_end": 2, "chunk": 2,
                               "command": "python -m farmhand.fake_render --start {start} --end {end} --seconds 0"})
    client.post("/jobs", json={"name": "bad", "show": "t", "frame_start": 3, "frame_end": 3, "max_retries": 0,
                               "command": "python -m farmhand.fake_render --start {start} --end {end} "
                                          "--seconds 0 --fail-frames 3"})
    w = Worker("http://testserver")
    w.http = client  # TestClient shares httpx's API
    w.id = client.post("/workers/register", json={"hostname": "t"}).json()["worker_id"]
    for _ in range(2):
        w.run_task(client.post(f"/workers/{w.id}/poll").json()["task"])
    jobs = {j["name"]: j for j in client.get("/jobs").json()}
    assert jobs["ok"]["status"] == "done"
    assert jobs["bad"]["status"] == "failed"
    failed = client.get("/tasks", params={"status": "failed"}).json()
    assert len(failed) == 1
    lines = [l["line"] for l in client.get(f"/tasks/{failed[0]['id']}/logs").json()]
    assert any("missing texture" in l for l in lines)

