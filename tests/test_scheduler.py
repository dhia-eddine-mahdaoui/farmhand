import pytest

from farmhand.scheduler import Candidate, ShowPolicy, has_cycle, pick_next, split_frames


def c(tid, show, prio=50, created=0.0, job=None):
    return Candidate(tid, job or tid, show, prio, created)


def test_split_frames_exact_and_remainder():
    assert split_frames(1, 10, 5) == [(1, 5), (6, 10)]
    assert split_frames(1, 11, 5) == [(1, 5), (6, 10), (11, 11)]
    assert split_frames(7, 7, 3) == [(7, 7)]


def test_split_frames_rejects_bad_input():
    with pytest.raises(ValueError):
        split_frames(5, 1, 1)
    with pytest.raises(ValueError):
        split_frames(1, 5, 0)


def test_priority_wins_within_show():
    got = pick_next([c(1, "a", 10), c(2, "a", 90), c(3, "a", 50)], {}, {})
    assert got.task_id == 2


def test_oldest_job_breaks_priority_tie():
    got = pick_next([c(1, "a", 50, created=5), c(2, "a", 50, created=1)], {}, {})
    assert got.task_id == 2


def test_fair_share_prefers_show_furthest_below_share():
    cands = [c(1, "a", 99), c(2, "b", 1)]
    # show a already has 3 running, b none: b goes first despite lower priority
    assert pick_next(cands, {"a": 3}, {}).task_id == 2


def test_weights_scale_share():
    pol = {"big": ShowPolicy(weight=3), "small": ShowPolicy(weight=1)}
    cands = [c(1, "big"), c(2, "small")]
    # big: 2/3=0.67, small: 1/1=1.0 -> big is still under-served
    assert pick_next(cands, {"big": 2, "small": 1}, pol).show == "big"
    # big: 3/3=1.0 ties small 1/1=1.0 -> alphabetical tie-break is deterministic
    assert pick_next(cands, {"big": 3, "small": 1}, pol).show == "big"
    assert pick_next(cands, {"big": 4, "small": 1}, pol).show == "small"


def test_long_run_converges_to_weights():
    pol = {"a": ShowPolicy(weight=2), "b": ShowPolicy(weight=1)}
    running = {"a": 0, "b": 0}
    for i in range(30):
        got = pick_next([c(i * 2, "a"), c(i * 2 + 1, "b")], running, pol)
        running[got.show] += 1
    assert running == {"a": 20, "b": 10}


def test_hard_cap_skips_show():
    pol = {"a": ShowPolicy(max_running=2)}
    cands = [c(1, "a", 99), c(2, "b", 1)]
    assert pick_next(cands, {"a": 2}, pol).show == "b"
    assert pick_next([c(1, "a")], {"a": 2}, pol) is None


def test_empty():
    assert pick_next([], {}, {}) is None


def test_cycle_detection():
    assert has_cycle({1: [2], 2: [3], 3: [1]})
    assert not has_cycle({1: [2], 2: [3], 3: []})
    assert has_cycle({1: [1]})
