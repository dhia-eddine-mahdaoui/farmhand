import pytest

from farmhand.service import BadRequest, Conflict, Coordinator


@pytest.fixture
def co():
    return Coordinator(":memory:", heartbeat_timeout=10)


def job(co, **kw):
    args = dict(name="j", show="s", command="x {start} {end}", frame_start=1, frame_end=4, chunk=2)
    args.update(kw)
    return co.submit_job(**args)


def test_job_is_split_into_tasks(co):
    j = job(co, frame_start=1, frame_end=10, chunk=4)
    assert j["tasks"]["pending"] == 3


def test_dispatch_and_complete(co):
    j = job(co)
    w = co.register_worker("h")
    t = co.poll(w, now=1)
    assert (t["frame_start"], t["frame_end"]) == (1, 2)
    assert co.poll(w) is None  # busy: one task at a time
    assert co.complete(w, t["id"], 0) == "done"
    t2 = co.poll(w)
    assert co.complete(w, t2["id"], 0) == "done"
    assert co.get_job(j["id"])["status"] == "done"


def test_retry_then_fail(co):
    j = job(co, frame_end=1, chunk=1, max_retries=1)
    w = co.register_worker("h")
    t = co.poll(w)
    assert co.complete(w, t["id"], 1) == "retry"
    t = co.poll(w)
    assert t["attempts"] == 2
    assert co.complete(w, t["id"], 1) == "failed"
    assert co.get_job(j["id"])["status"] == "failed"
    assert co.stats()["counters"]["task_failures"] == 2


def test_retry_succeeds(co):
    j = job(co, frame_end=1, chunk=1)
    w = co.register_worker("h")
    t = co.poll(w)
    co.complete(w, t["id"], 3)
    t = co.poll(w)
    assert co.complete(w, t["id"], 0) == "done"
    assert co.get_job(j["id"])["status"] == "done"


def test_dependency_blocks_until_parent_done(co):
    a = job(co, name="sim", frame_end=1, chunk=1)
    b = job(co, name="comp", frame_end=1, chunk=1, depends_on=[a["id"]])
    assert co.get_job(b["id"])["blocked_by"] == [a["id"]]
    w1, w2 = co.register_worker("h1"), co.register_worker("h2")
    t = co.poll(w1)
    assert t["job_name"] == "sim"
    assert co.poll(w2) is None  # comp must wait even though w2 is idle
    co.complete(w1, t["id"], 0)
    assert co.poll(w2)["job_name"] == "comp"


def test_failed_parent_cancels_children_transitively(co):
    a = job(co, frame_end=1, chunk=1, max_retries=0)
    b = job(co, depends_on=[a["id"]])
    c = job(co, depends_on=[b["id"]])
    w = co.register_worker("h")
    t = co.poll(w)
    co.complete(w, t["id"], 1)
    assert co.get_job(a["id"])["status"] == "failed"
    assert co.get_job(b["id"])["status"] == "cancelled"
    assert co.get_job(c["id"])["status"] == "cancelled"
    assert co.poll(w) is None


def test_submit_with_unknown_dependency(co):
    with pytest.raises(BadRequest):
        job(co, depends_on=[99])


def test_dead_worker_task_is_requeued_without_burning_a_retry(co):
    j = job(co, frame_end=1, chunk=1, max_retries=0)
    w1 = co.register_worker("h1")
    t = co.poll(w1, now=100)
    assert co.reap_dead_workers(now=105) == []  # still within timeout
    assert co.reap_dead_workers(now=200) == [t["id"]]
    w2 = co.register_worker("h2", now=200)
    t2 = co.poll(w2, now=201)
    assert t2["id"] == t["id"] and t2["attempts"] == 1
    # the zombie's late report is rejected
    with pytest.raises(Conflict):
        co.complete(w1, t["id"], 0)
    assert co.complete(w2, t2["id"], 0) == "done"
    assert co.get_job(j["id"])["status"] == "done"


def test_dead_worker_must_reregister(co):
    w = co.register_worker("h", now=1000)
    co.reap_dead_workers(now=1100)
    with pytest.raises(Conflict):
        co.heartbeat(w)
    with pytest.raises(Conflict):
        co.poll(w)


def test_heartbeat_keeps_worker_alive(co):
    w = co.register_worker("h", now=1000)
    co.heartbeat(w, now=1008)
    assert co.reap_dead_workers(now=1015) == []


def test_fair_share_across_shows_in_dispatch(co):
    job(co, show="a", frame_end=6, chunk=1, name="a1")
    job(co, show="b", frame_end=6, chunk=1, name="b1")
    ws = [co.register_worker(f"h{i}") for i in range(4)]
    shows = [co.poll(w)["show"] for w in ws]
    assert sorted(shows) == ["a", "a", "b", "b"]


def test_quota_cap_limits_concurrency(co):
    co.upsert_show("a", weight=1, max_running=1)
    job(co, show="a", frame_end=4, chunk=1)
    w1, w2 = co.register_worker("h1"), co.register_worker("h2")
    assert co.poll(w1) is not None
    assert co.poll(w2) is None


def test_cancel_job(co):
    j = job(co)
    w = co.register_worker("h")
    t = co.poll(w)
    co.cancel_job(j["id"])
    assert co.complete(w, t["id"], 0) == "cancelled"
    assert co.poll(w) is None
    assert co.get_job(j["id"])["status"] == "cancelled"
    with pytest.raises(Conflict):
        co.cancel_job(j["id"])


def test_retry_failed_job(co):
    j = job(co, frame_end=1, chunk=1, max_retries=0)
    w = co.register_worker("h")
    co.complete(w, co.poll(w)["id"], 1)
    assert co.get_job(j["id"])["status"] == "failed"
    co.retry_failed(j["id"])
    t = co.poll(w)
    assert co.complete(w, t["id"], 0) == "done"


def test_logs_and_metrics(co):
    job(co, frame_end=1, chunk=1)
    w = co.register_worker("h")
    t = co.poll(w)
    co.append_logs(w, t["id"], ["frame 1: done"])
    assert any(l["line"] == "frame 1: done" for l in co.get_logs(t["id"]))
    text = co.metrics_text()
    assert 'farmhand_workers{state="busy"} 1' in text
    assert 'farmhand_show_running_tasks{show="s"} 1' in text
    assert "farmhand_farm_utilization 1.0" in text

