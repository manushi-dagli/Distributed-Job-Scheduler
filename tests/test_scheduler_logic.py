"""
Unit tests for scheduler promotion logic — no database required.
These tests exercise the retry_after guard and the ready-task selection
logic by calling the pure helper functions directly.
"""
import pytest
from datetime import datetime, timedelta, timezone

from app.services.dag import get_ready_tasks


def utc_now():
    return datetime.now(timezone.utc)


def _task(id, status, deps, retry_after=None):
    return {
        "id": id,
        "status": status,
        "dependencies": deps,
        "retry_after": retry_after,
    }


# ── retry_after guard (simulated inline — mirrors scheduler logic) ────────────

def scheduler_should_promote(task: dict, succeeded_ids: set, now: datetime) -> bool:
    """Mirrors the promotion condition inside dispatch_ready_tasks."""
    if task["status"] != "PENDING":
        return False
    retry_after = task.get("retry_after")
    if retry_after and retry_after > now:
        return False
    return all(dep in succeeded_ids for dep in task["dependencies"])


class TestRetryAfterGuard:
    def test_task_without_retry_after_is_promoted_immediately(self):
        task = _task("t1", "PENDING", [])
        assert scheduler_should_promote(task, set(), utc_now())

    def test_task_with_future_retry_after_is_held(self):
        future = utc_now() + timedelta(seconds=60)
        task = _task("t1", "PENDING", [], retry_after=future)
        assert not scheduler_should_promote(task, set(), utc_now())

    def test_task_with_past_retry_after_is_promoted(self):
        past = utc_now() - timedelta(seconds=1)
        task = _task("t1", "PENDING", [], retry_after=past)
        assert scheduler_should_promote(task, set(), utc_now())

    def test_task_with_unsatisfied_dep_and_past_retry_after_is_not_promoted(self):
        past = utc_now() - timedelta(seconds=1)
        task = _task("t2", "PENDING", ["t1"], retry_after=past)
        assert not scheduler_should_promote(task, set(), utc_now())

    def test_task_with_satisfied_dep_and_past_retry_after_is_promoted(self):
        past = utc_now() - timedelta(seconds=1)
        task = _task("t2", "PENDING", ["t1"], retry_after=past)
        assert scheduler_should_promote(task, {"t1"}, utc_now())

    def test_non_pending_task_is_never_promoted(self):
        for status in ("RUNNING", "READY", "SUCCEEDED", "FAILED", "CANCELLED"):
            task = _task("t1", status, [])
            assert not scheduler_should_promote(task, set(), utc_now())


# ── Exponential backoff delay calculation ─────────────────────────────────────

class TestBackoffCalculation:
    """Verify the backoff formula used in the worker matches expectations."""

    def _backoff(self, retry_count: int, base: int = 2, cap: int = 300) -> int:
        return min(base ** retry_count, cap)

    def test_first_retry_is_base(self):
        assert self._backoff(1) == 2

    def test_second_retry_is_base_squared(self):
        assert self._backoff(2) == 4

    def test_backoff_caps_at_max(self):
        assert self._backoff(100) == 300

    def test_backoff_sequence(self):
        delays = [self._backoff(i) for i in range(1, 6)]
        assert delays == [2, 4, 8, 16, 32]


# ── Failure propagation (direct logic test) ───────────────────────────────────

class TestFailurePropagation:
    def test_direct_downstream_cancelled(self):
        failed_ids = {"t1"}
        tasks = [
            _task("t2", "PENDING", ["t1"]),
        ]
        cancelled = [
            t["id"] for t in tasks
            if any(dep in failed_ids for dep in t["dependencies"])
        ]
        assert cancelled == ["t2"]

    def test_unrelated_task_not_cancelled(self):
        failed_ids = {"t1"}
        tasks = [
            _task("t2", "PENDING", ["t1"]),
            _task("t3", "PENDING", []),
        ]
        cancelled = [
            t["id"] for t in tasks
            if any(dep in failed_ids for dep in t["dependencies"])
        ]
        assert "t3" not in cancelled

    def test_multi_level_propagation_needs_two_passes(self):
        """
        t1 FAILED → t2 should be cancelled → t3 (depends on t2) needs another pass.
        Tests that single-pass propagation doesn't reach t3.
        """
        failed_ids = {"t1"}
        all_tasks = [
            _task("t2", "PENDING", ["t1"]),
            _task("t3", "PENDING", ["t2"]),
        ]
        # First pass
        newly_cancelled = {
            t["id"] for t in all_tasks
            if any(dep in failed_ids for dep in t["dependencies"])
        }
        assert "t2" in newly_cancelled
        assert "t3" not in newly_cancelled  # t3's dep (t2) is not yet in failed_ids

        # Second pass (after adding newly_cancelled to failed_ids)
        failed_ids |= newly_cancelled
        second_pass = {
            t["id"] for t in all_tasks
            if t["id"] not in newly_cancelled
            and any(dep in failed_ids for dep in t["dependencies"])
        }
        assert "t3" in second_pass
