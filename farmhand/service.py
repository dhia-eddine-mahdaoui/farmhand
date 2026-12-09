"""Coordinator state machine on top of SQLite."""
import sqlite3
import threading
import time
import uuid
from typing import Optional

from .scheduler import Candidate, ShowPolicy, has_cycle, pick_next, split_frames

SCHEMA = """
CREATE TABLE IF NOT EXISTS shows(
  name TEXT PRIMARY KEY, weight REAL NOT NULL DEFAULT 1, max_running INTEGER);
CREATE TABLE IF NOT EXISTS jobs(
  id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, show TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 50, status TEXT NOT NULL DEFAULT 'queued',
  command TEXT NOT NULL, frame_start INTEGER NOT NULL, frame_end INTEGER NOT NULL,
  chunk INTEGER NOT NULL, max_retries INTEGER NOT NULL DEFAULT 2,
  created_at REAL NOT NULL, finished_at REAL, note TEXT);
CREATE TABLE IF NOT EXISTS job_deps(
  job_id INTEGER NOT NULL, depends_on INTEGER NOT NULL, PRIMARY KEY(job_id, depends_on));
CREATE TABLE IF NOT EXISTS tasks(
  id INTEGER PRIMARY KEY AUTOINCREMENT, job_id INTEGER NOT NULL,
  frame_start INTEGER NOT NULL, frame_end INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
  worker_id TEXT, started_at REAL, finished_at REAL, exit_code INTEGER);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status, job_id);
CREATE TABLE IF NOT EXISTS workers(
  id TEXT PRIMARY KEY, hostname TEXT NOT NULL, status TEXT NOT NULL,
  registered_at REAL NOT NULL, last_heartbeat REAL NOT NULL, current_task INTEGER);
CREATE TABLE IF NOT EXISTS logs(
  id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER NOT NULL, ts REAL NOT NULL, line TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_logs_task ON logs(task_id, id);
"""


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


class BadRequest(Exception):
    pass


class Coordinator:
    def __init__(self, path: str = ":memory:", heartbeat_timeout: float = 15.0):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)
        self.lock = threading.RLock()
        self.heartbeat_timeout = heartbeat_timeout
        self.counters = {"task_failures": 0, "task_retries": 0, "tasks_requeued_dead_worker": 0,
                         "workers_lost": 0, "tasks_completed": 0}

    # ---- helpers -------------------------------------------------------
    def _q(self, sql, args=()):
        return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def _one(self, sql, args=()):
        r = self.db.execute(sql, args).fetchone()
        return dict(r) if r else None

    # ---- shows ---------------------------------------------------------
    def upsert_show(self, name: str, weight: float = 1.0, max_running: Optional[int] = None):
        if weight <= 0:
            raise BadRequest("weight must be > 0")
        with self.lock, self.db:
            self.db.execute(
                "INSERT INTO shows(name,weight,max_running) VALUES(?,?,?) "
                "ON CONFLICT(name) DO UPDATE SET weight=excluded.weight,max_running=excluded.max_running",
                (name, weight, max_running))
        return self._one("SELECT * FROM shows WHERE name=?", (name,))

    def list_shows(self):
        return self._q("SELECT * FROM shows ORDER BY name")

    # ---- jobs ----------------------------------------------------------
    def submit_job(self, name, show, command, frame_start, frame_end, chunk=1,
                   priority=50, max_retries=2, depends_on=(), now=None):
        now = now or time.time()
        try:
            ranges = split_frames(frame_start, frame_end, chunk)
        except ValueError as e:
            raise BadRequest(str(e))
        with self.lock, self.db:
            for dep in depends_on:
                if not self._one("SELECT id FROM jobs WHERE id=?", (dep,)):
                    raise BadRequest(f"dependency {dep} does not exist")
            # New jobs can only depend on existing jobs, so cycles are impossible
            # here; has_cycle guards the invariant if edit-deps is ever added.
            self.db.execute("INSERT OR IGNORE INTO shows(name) VALUES(?)", (show,))
            cur = self.db.execute(
                "INSERT INTO jobs(name,show,priority,command,frame_start,frame_end,chunk,max_retries,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (name, show, priority, command, frame_start, frame_end, chunk, max_retries, now))
            jid = cur.lastrowid
            for dep in set(depends_on):
                self.db.execute("INSERT INTO job_deps VALUES(?,?)", (jid, dep))
            self.db.executemany("INSERT INTO tasks(job_id,frame_start,frame_end) VALUES(?,?,?)",
                                [(jid, s, e) for s, e in ranges])
            edges = {}
            for r in self._q("SELECT job_id, depends_on FROM job_deps"):
                edges.setdefault(r["job_id"], []).append(r["depends_on"])
            if has_cycle(edges):
                raise BadRequest("dependency cycle")
            # inherit failure from dependencies that are already dead
            if self._q("SELECT 1 FROM job_deps d JOIN jobs p ON p.id=d.depends_on "
                       "WHERE d.job_id=? AND p.status IN ('failed','cancelled')", (jid,)):
                self._cancel(jid, "dependency failed or cancelled", now)
        return self.get_job(jid)

    def _blocked_by(self, jid):
        return [r["depends_on"] for r in self._q(
            "SELECT d.depends_on FROM job_deps d JOIN jobs p ON p.id=d.depends_on "
            "WHERE d.job_id=? AND p.status!='done'", (jid,))]

    def get_job(self, jid):
        j = self._one("SELECT * FROM jobs WHERE id=?", (jid,))
        if not j:
            raise NotFound(f"job {jid}")
        counts = {r["status"]: r["n"] for r in self._q(
            "SELECT status, COUNT(*) n FROM tasks WHERE job_id=? GROUP BY status", (jid,))}
        j["tasks"] = {s: counts.get(s, 0) for s in ("pending", "running", "done", "failed", "cancelled")}
        j["depends_on"] = [r["depends_on"] for r in self._q("SELECT depends_on FROM job_deps WHERE job_id=?", (jid,))]
        j["blocked_by"] = self._blocked_by(jid) if j["status"] in ("queued", "running") else []
        return j

    def list_jobs(self, limit=200):
        ids = [r["id"] for r in self._q("SELECT id FROM jobs ORDER BY id DESC LIMIT ?", (limit,))]
        return [self.get_job(i) for i in ids]

    def cancel_job(self, jid, now=None):
        with self.lock, self.db:
            j = self.get_job(jid)
            if j["status"] in ("done", "failed", "cancelled"):
                raise Conflict(f"job already {j['status']}")
            self._cancel(jid, "cancelled by user", now or time.time())
        return self.get_job(jid)

    def _cancel(self, jid, note, now):
        self.db.execute("UPDATE tasks SET status='cancelled', finished_at=? WHERE job_id=? AND status='pending'", (now, jid))
        # Running tasks are left to finish; their completion will be discarded by _refresh_job.
        self.db.execute("UPDATE jobs SET status='cancelled', finished_at=?, note=? WHERE id=?", (now, note, jid))
        self._cascade(jid, now)

    def _cascade(self, jid, now):
        for r in self._q("SELECT job_id FROM job_deps WHERE depends_on=?", (jid,)):
            child = self._one("SELECT status FROM jobs WHERE id=?", (r["job_id"],))
            if child and child["status"] in ("queued", "running"):
                self._cancel(r["job_id"], f"dependency {jid} did not finish", now)

    def retry_failed(self, jid, now=None):
        """Reset failed frames of a failed job so they run again (e.g. after fixing a bad asset)."""
        with self.lock, self.db:
            j = self.get_job(jid)
            if j["status"] != "failed":
                raise Conflict("only failed jobs can be retried")
            self.db.execute("UPDATE tasks SET status='pending', attempts=0, exit_code=NULL, finished_at=NULL "
                            "WHERE job_id=? AND status='failed'", (jid,))
            self.db.execute("UPDATE jobs SET status='queued', finished_at=NULL, note=NULL WHERE id=?", (jid,))
        return self.get_job(jid)

    def _refresh_job(self, jid, now):
        j = self._one("SELECT status FROM jobs WHERE id=?", (jid,))
        if j["status"] == "cancelled":
            return
        c = {r["status"]: r["n"] for r in self._q(
            "SELECT status, COUNT(*) n FROM tasks WHERE job_id=? GROUP BY status", (jid,))}
        if c.get("pending", 0) == 0 and c.get("running", 0) == 0:
            status = "failed" if c.get("failed", 0) else "done"
            self.db.execute("UPDATE jobs SET status=?, finished_at=? WHERE id=?", (status, now, jid))
            if status == "failed":
                self._cascade(jid, now)
        elif c.get("running", 0):
            self.db.execute("UPDATE jobs SET status='running' WHERE id=?", (jid,))

    # ---- workers -------------------------------------------------------
    def register_worker(self, hostname, now=None):
        now = now or time.time()
        wid = uuid.uuid4().hex[:12]
        with self.lock, self.db:
            self.db.execute("INSERT INTO workers VALUES(?,?,?,?,?,NULL)", (wid, hostname, "idle", now, now))
        return wid

    def heartbeat(self, wid, now=None):
        now = now or time.time()
        with self.lock, self.db:
            w = self._one("SELECT status FROM workers WHERE id=?", (wid,))
            if not w:
                raise NotFound("worker")
            if w["status"] == "dead":
                raise Conflict("worker was declared dead; re-register")
            self.db.execute("UPDATE workers SET last_heartbeat=? WHERE id=?", (now, wid))

    def list_workers(self):
        return self._q("SELECT * FROM workers ORDER BY registered_at")

    def reap_dead_workers(self, now=None):
        """Mark workers with stale heartbeats dead and requeue their running tasks.
        A lost worker is not the task's fault, so the attempt is refunded."""
        now = now or time.time()
        requeued = []
        with self.lock, self.db:
            stale = self._q("SELECT id, current_task FROM workers WHERE status!='dead' AND last_heartbeat<?",
                            (now - self.heartbeat_timeout,))
            for w in stale:
                self.db.execute("UPDATE workers SET status='dead', current_task=NULL WHERE id=?", (w["id"],))
                self.counters["workers_lost"] += 1
                for t in self._q("SELECT id, job_id FROM tasks WHERE worker_id=? AND status='running'", (w["id"],)):
                    self.db.execute("UPDATE tasks SET status='pending', worker_id=NULL, started_at=NULL, "
                                    "attempts=MAX(attempts-1,0) WHERE id=?", (t["id"],))
                    self._log(t["id"], f"[coordinator] worker {w['id']} lost, task requeued", now)
                    self.counters["tasks_requeued_dead_worker"] += 1
                    requeued.append(t["id"])
        return requeued

    # ---- dispatch ------------------------------------------------------
    def poll(self, wid, now=None):
        """Worker asks for work. Returns a task dict or None."""
        now = now or time.time()
        with self.lock, self.db:
            w = self._one("SELECT * FROM workers WHERE id=?", (wid,))
            if not w:
                raise NotFound("worker")
            if w["status"] == "dead":
                raise Conflict("worker was declared dead; re-register")
            self.db.execute("UPDATE workers SET last_heartbeat=? WHERE id=?", (now, wid))
            if w["current_task"] is not None:
                return None
            cands = [Candidate(r["task_id"], r["job_id"], r["show"], r["priority"], r["created_at"]) for r in self._q(
                "SELECT t.id task_id, t.job_id, j.show, j.priority, j.created_at FROM tasks t "
                "JOIN jobs j ON j.id=t.job_id "
                "WHERE t.status='pending' AND j.status IN ('queued','running') "
                "AND t.id=(SELECT MIN(id) FROM tasks WHERE job_id=j.id AND status='pending') "
                "AND NOT EXISTS (SELECT 1 FROM job_deps d JOIN jobs p ON p.id=d.depends_on "
                "                WHERE d.job_id=j.id AND p.status!='done')")]
            running = {r["show"]: r["n"] for r in self._q(
                "SELECT j.show, COUNT(*) n FROM tasks t JOIN jobs j ON j.id=t.job_id "
                "WHERE t.status='running' GROUP BY j.show")}
            pol = {r["name"]: ShowPolicy(r["weight"], r["max_running"]) for r in self.list_shows()}
            c = pick_next(cands, running, pol)
            if not c:
                return None
            self.db.execute("UPDATE tasks SET status='running', worker_id=?, started_at=?, attempts=attempts+1 WHERE id=?",
                            (wid, now, c.task_id))
            self.db.execute("UPDATE workers SET status='busy', current_task=? WHERE id=?", (c.task_id, wid))
            self.db.execute("UPDATE jobs SET status='running' WHERE id=?", (c.job_id,))
            t = self._one("SELECT t.id, t.job_id, t.frame_start, t.frame_end, t.attempts, j.command, j.name job_name, j.show "
                          "FROM tasks t JOIN jobs j ON j.id=t.job_id WHERE t.id=?", (c.task_id,))
            self._log(c.task_id, f"[coordinator] dispatched to worker {wid} (attempt {t['attempts']})", now)
            return t

    def complete(self, wid, task_id, exit_code, now=None):
        now = now or time.time()
        with self.lock, self.db:
            t = self._one("SELECT t.*, j.max_retries FROM tasks t JOIN jobs j ON j.id=t.job_id WHERE t.id=?", (task_id,))
            if not t:
                raise NotFound("task")
            if t["status"] != "running" or t["worker_id"] != wid:
                raise Conflict("task is not running on this worker (it may have been requeued)")
            self.db.execute("UPDATE workers SET status='idle', current_task=NULL, last_heartbeat=? WHERE id=?", (now, wid))
            job = self._one("SELECT status FROM jobs WHERE id=?", (t["job_id"],))
            if job["status"] == "cancelled":
                self.db.execute("UPDATE tasks SET status='cancelled', finished_at=?, exit_code=? WHERE id=?",
                                (now, exit_code, task_id))
                return "cancelled"
            if exit_code == 0:
                self.db.execute("UPDATE tasks SET status='done', finished_at=?, exit_code=0 WHERE id=?", (now, task_id))
                self.counters["tasks_completed"] += 1
                result = "done"
            else:
                self.counters["task_failures"] += 1
                if t["attempts"] <= t["max_retries"]:
                    self.db.execute("UPDATE tasks SET status='pending', worker_id=NULL, exit_code=? WHERE id=?",
                                    (exit_code, task_id))
                    self.counters["task_retries"] += 1
                    self._log(task_id, f"[coordinator] exit {exit_code}, retrying "
                                       f"({t['attempts']}/{t['max_retries'] + 1} attempts used)", now)
                    result = "retry"
                else:
                    self.db.execute("UPDATE tasks SET status='failed', finished_at=?, exit_code=? WHERE id=?",
                                    (now, exit_code, task_id))
                    self._log(task_id, f"[coordinator] exit {exit_code}, giving up", now)
                    result = "failed"
            self._refresh_job(t["job_id"], now)
            return result

    # ---- logs / views --------------------------------------------------
    def _log(self, task_id, line, now):
        self.db.execute("INSERT INTO logs(task_id,ts,line) VALUES(?,?,?)", (task_id, now, line))

    def append_logs(self, wid, task_id, lines, now=None):
        now = now or time.time()
        with self.lock, self.db:
            t = self._one("SELECT status, worker_id FROM tasks WHERE id=?", (task_id,))
            if not t:
                raise NotFound("task")
            if t["worker_id"] != wid:
                raise Conflict("task not owned by this worker")
            self.db.executemany("INSERT INTO logs(task_id,ts,line) VALUES(?,?,?)",
                                [(task_id, now, ln[:2000]) for ln in lines[:500]])

    def get_logs(self, task_id, after=0, limit=1000):
        return self._q("SELECT id, ts, line FROM logs WHERE task_id=? AND id>? ORDER BY id LIMIT ?",
                       (task_id, after, limit))

    def list_tasks(self, status=None, job_id=None, limit=200):
        sql, args = "SELECT t.*, j.name job_name, j.show FROM tasks t JOIN jobs j ON j.id=t.job_id WHERE 1=1", []
        if status:
            sql += " AND t.status=?"; args.append(status)
        if job_id:
            sql += " AND t.job_id=?"; args.append(job_id)
        return self._q(sql + " ORDER BY t.id DESC LIMIT ?", (*args, limit))

    def stats(self):
        ws = self._q("SELECT status, COUNT(*) n FROM workers GROUP BY status")
        wc = {s: 0 for s in ("idle", "busy", "dead")}
        wc.update({r["status"]: r["n"] for r in ws})
        alive = wc["idle"] + wc["busy"]
        tc = {s: 0 for s in ("pending", "running", "done", "failed", "cancelled")}
        tc.update({r["status"]: r["n"] for r in self._q("SELECT status, COUNT(*) n FROM tasks GROUP BY status")})
        shows = self._q(
            "SELECT s.name, s.weight, s.max_running, "
            " COALESCE(SUM(t.status='running'),0) running, COALESCE(SUM(t.status='pending'),0) pending, "
            " COALESCE(SUM(t.status='done'),0) done, COALESCE(SUM(t.status='failed'),0) failed "
            "FROM shows s LEFT JOIN jobs j ON j.show=s.name LEFT JOIN tasks t ON t.job_id=j.id GROUP BY s.name ORDER BY s.name")
        return {"workers": wc, "utilization": (wc["busy"] / alive) if alive else 0.0,
                "tasks": tc, "shows": shows, "counters": dict(self.counters)}

    def metrics_text(self):
        s = self.stats()
        out = []

        def metric(name, help_, typ, samples):
            out.append(f"# HELP {name} {help_}\n# TYPE {name} {typ}")
            for labels, v in samples:
                lab = "{" + ",".join(f'{k}="{val}"' for k, val in labels.items()) + "}" if labels else ""
                out.append(f"{name}{lab} {v}")

        metric("farmhand_workers", "Workers by state", "gauge", [({"state": k}, v) for k, v in s["workers"].items()])
        metric("farmhand_farm_utilization", "Busy workers / alive workers", "gauge", [({}, round(s["utilization"], 4))])
        metric("farmhand_tasks", "Tasks by status", "gauge", [({"status": k}, v) for k, v in s["tasks"].items()])
        metric("farmhand_show_running_tasks", "Running tasks per show", "gauge",
               [({"show": r["name"]}, r["running"]) for r in s["shows"]])
        metric("farmhand_show_pending_tasks", "Pending tasks per show", "gauge",
               [({"show": r["name"]}, r["pending"]) for r in s["shows"]])
        for k, help_ in [("task_failures", "Task executions that exited non-zero"),
                         ("task_retries", "Task retries scheduled"),
                         ("tasks_requeued_dead_worker", "Tasks requeued after worker loss"),
                         ("workers_lost", "Workers declared dead"),
                         ("tasks_completed", "Tasks completed successfully")]:
            metric(f"farmhand_{k}_total", help_, "counter", [({}, s["counters"][k])])
        return "\n".join(out) + "\n"
