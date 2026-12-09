"""Stand-in for a renderer: prints per-frame progress, sometimes fails.

  python -m farmhand.fake_render --start 1 --end 5 --seconds 0.3 --fail-frames 3
"""
import argparse
import random
import sys
import time


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=int, required=True)
    p.add_argument("--end", type=int, required=True)
    p.add_argument("--seconds", type=float, default=0.5, help="time per frame")
    p.add_argument("--fail-frames", default="", help="comma list of frames that always fail")
    p.add_argument("--flaky", type=float, default=0.0, help="random failure probability per task")
    a = p.parse_args(argv)
    bad = {int(x) for x in a.fail_frames.split(",") if x}
    if a.flaky and random.random() < a.flaky:
        print("transient error: license server timeout", flush=True)
        return 2
    for f in range(a.start, a.end + 1):
        print(f"frame {f}: loading scene", flush=True)
        time.sleep(a.seconds)
        if f in bad:
            print(f"frame {f}: ERROR missing texture asset", file=sys.stderr, flush=True)
            return 1
        print(f"frame {f}: done", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
