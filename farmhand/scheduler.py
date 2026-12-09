"""Pure scheduling policy. No I/O, so it is trivially unit-testable.

Policy: fair-share across shows, priority within a show.

1. Shows at their hard `max_running` cap are skipped.
2. Among the remaining shows, pick the one with the lowest
   running / weight ratio (the show that is furthest below its share).
3. Inside that show pick the highest-priority job, then the oldest job,
   then the lowest task id (so frames render roughly in order).
"""
from dataclasses import dataclass
from typing import Iterable, Mapping, Optional


@dataclass(frozen=True)
class ShowPolicy:
    weight: float = 1.0
    max_running: Optional[int] = None  # hard cap on concurrent tasks


@dataclass(frozen=True)
class Candidate:
    task_id: int
    job_id: int
    show: str
    priority: int
    job_created: float


DEFAULT_POLICY = ShowPolicy()


def pick_next(
    candidates: Iterable[Candidate],
    running_by_show: Mapping[str, int],
    policies: Mapping[str, ShowPolicy],
) -> Optional[Candidate]:
    best_by_show: dict[str, Candidate] = {}
    for c in candidates:
        pol = policies.get(c.show, DEFAULT_POLICY)
        if pol.max_running is not None and running_by_show.get(c.show, 0) >= pol.max_running:
            continue
        cur = best_by_show.get(c.show)
        if cur is None or _within_show_key(c) < _within_show_key(cur):
            best_by_show[c.show] = c
    if not best_by_show:
        return None

    def show_key(c: Candidate):
        w = max(policies.get(c.show, DEFAULT_POLICY).weight, 1e-9)
        return (running_by_show.get(c.show, 0) / w, c.show)

    return min(best_by_show.values(), key=show_key)


def _within_show_key(c: Candidate):
    return (-c.priority, c.job_created, c.task_id)


def split_frames(start: int, end: int, chunk: int) -> list[tuple[int, int]]:
    """Split an inclusive frame range into chunks of at most `chunk` frames."""
    if end < start:
        raise ValueError("end frame before start frame")
    if chunk < 1:
        raise ValueError("chunk must be >= 1")
    return [(s, min(s + chunk - 1, end)) for s in range(start, end + 1, chunk)]


def has_cycle(edges: Mapping[int, Iterable[int]]) -> bool:
    """Detect a cycle in a job -> dependencies graph."""
    state: dict[int, int] = {}

    def visit(n: int) -> bool:
        if state.get(n) == 1:
            return True
        if state.get(n) == 2:
            return False
        state[n] = 1
        if any(visit(m) for m in edges.get(n, ())):
            return True
        state[n] = 2
        return False

    return any(visit(n) for n in list(edges))
