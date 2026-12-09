"""Worker agent: register, heartbeat, pull a task, run it, stream logs, report."""
import argparse
import os
import shlex
import socket
import subprocess
import sys
import threading
import time

import httpx

# The coordinator supplies command lines, so the worker only runs executables it
# has been explicitly told to trust (comma separated, "python" by default).
DEFAULT_ALLOWED = "python"


class Worker:
    def __init__(self, url, hostname=None, poll_interval=1.0, heartbeat_interval=3.0, allowed=DEFAULT_ALLOWED):
        self.http = httpx.Client(base_url=url, timeout=10)
        self.hostname = hostname or socket.gethostname()
        self.poll_interval = poll_interval
        self.heartbeat_interval = heartbeat_interval
        self.allowed = {a.strip() for a in allowed.split(",") if a.strip()}
        self.id = None
        self.stop = threading.Event()

    def register(self):
        while not self.stop.is_set():
            try:
                self.id = self.http.post("/workers/register", json={"hostname": self.hostname}).json()["worker_id"]
                print(f"[worker] registered as {self.id}", flush=True)
                return
            except httpx.HTTPError:
                time.sleep(1)

    def _heartbeat_loop(self):
        while not self.stop.wait(self.heartbeat_interval):
            try:
                r = self.http.post(f"/workers/{self.id}/heartbeat")
                if r.status_code in (404, 409):
                    self.register()
            except httpx.HTTPError:
                pass

    def build_argv(self, template, start, end):
        argv = shlex.split(template.format(start=start, end=end), posix=(os.name != "nt"))
        if not argv or os.path.basename(argv[0]) not in self.allowed:
            raise PermissionError(f"executable not allowed: {argv[:1]}")
        if argv[0] == "python":
            argv[0] = sys.executable
        return argv

    def run_task(self, t):
        tid = t["id"]
        print(f"[worker] task {tid} job={t['job_name']} frames {t['frame_start']}-{t['frame_end']}", flush=True)
        buf, last = [], time.time()

        def flush():
            nonlocal buf, last
            if buf:
                try:
                    self.http.post(f"/tasks/{tid}/logs", json={"worker_id": self.id, "lines": buf})
                except httpx.HTTPError:
                    pass
            buf, last = [], time.time()

        try:
            argv = self.build_argv(t["command"], t["frame_start"], t["frame_end"])
            proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
            for line in proc.stdout:
                buf.append(line.rstrip())
                if len(buf) >= 20 or time.time() - last > 0.5:
                    flush()
            code = proc.wait()
        except (PermissionError, OSError, ValueError) as e:
            buf.append(f"[worker] cannot run command: {e}")
            code = 127
        flush()
        try:
            self.http.post(f"/tasks/{tid}/complete", json={"worker_id": self.id, "exit_code": code})
        except httpx.HTTPError as e:
            print(f"[worker] failed to report task {tid}: {e}", flush=True)

    def run(self):
        self.register()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        while not self.stop.is_set():
            try:
                r = self.http.post(f"/workers/{self.id}/poll")
                if r.status_code in (404, 409):
                    self.register()
                    continue
                task = r.json()["task"]
            except httpx.HTTPError:
                time.sleep(self.poll_interval)
                continue
            if task:
                self.run_task(task)
            else:
                time.sleep(self.poll_interval)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default=os.environ.get("FARMHAND_URL", "http://localhost:8000"))
    p.add_argument("--hostname", default=os.environ.get("FARMHAND_HOSTNAME"))
    p.add_argument("--allow", default=os.environ.get("FARMHAND_ALLOWED", DEFAULT_ALLOWED))
    a = p.parse_args()
    try:
        Worker(a.url, a.hostname, allowed=a.allow).run()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
