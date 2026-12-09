"""Submit a realistic mix of jobs: two shows, a dependency chain, a flaky job and a broken one."""
import os
import sys

import httpx

url = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("FARMHAND_URL", "http://localhost:8000")
c = httpx.Client(base_url=url, timeout=10)
R = "python -m farmhand.fake_render --start {start} --end {end}"

c.put("/shows", json={"name": "orchard", "weight": 2})
c.put("/shows", json={"name": "midnight", "weight": 1, "max_running": 3})


def submit(**kw):
    r = c.post("/jobs", json=kw)
    r.raise_for_status()
    j = r.json()
    print(f"job {j['id']:>2} {j['name']:<22} show={j['show']:<9} tasks={j['tasks']['pending']}")
    return j["id"]


sim = submit(name="orchard_sh010_sim", show="orchard", priority=70, frame_start=1, frame_end=24, chunk=4,
             command=R + " --seconds 0.3")
submit(name="orchard_sh010_comp", show="orchard", priority=70, frame_start=1, frame_end=24, chunk=6,
       command=R + " --seconds 0.2", depends_on=[sim])
submit(name="midnight_sh200_beauty", show="midnight", priority=50, frame_start=1001, frame_end=1040, chunk=5,
       command=R + " --seconds 0.4 --flaky 0.3", max_retries=3)
submit(name="midnight_sh210_broken", show="midnight", priority=80, frame_start=1, frame_end=12, chunk=3,
       command=R + " --seconds 0.2 --fail-frames 7", max_retries=1)
submit(name="orchard_sh020_fx", show="orchard", priority=30, frame_start=1, frame_end=30, chunk=5,
       command=R + " --seconds 0.3")
