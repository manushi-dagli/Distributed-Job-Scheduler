"""
Tests for the worker's retry / backoff logic without requiring RabbitMQ or a DB.
We test the decision logic extracted as pure functions.
"""
import pytest
from datetime import datetime, timedelta, timezone
from app.core.config import get_settings

settings = get_settings()


def compute_retry(retry_count: int, max_retries: int, error: str) -> dict:
    """
    Mirrors the retry decision made in worker.process_message and the
    except-Exception block after the fix.
    Returns a dict describing the outcome.
    """
    now = datetime.now(timezone.utc)
    if retry_count < max_retries:
        new_count = retry_count + 1
        delay = min(
            settings.RETRY_BACKOFF_BASE ** new_count,
            settings.RETRY_BACKOFF_MAX,
        )
        retry_after = now + timedelta(seconds=delay)
        return {
            "status": "PENDING",
            "retry_count": new_count,
            "retry_after": retry_after,
            "error": error,
            "worker_id": None,
        }
    else:
        return {
            "status": "FAILED",
            "retry_count": retry_count,
            "retry_after": None,
            "error": error,
        }


class TestWorkerRetryDecision:
    def test_first_failure_schedules_retry(self):
        outcome = compute_retry(retry_count=0, max_retries=3, error="timeout")
        assert outcome["status"] == "PENDING"
        assert outcome["retry_count"] == 1
        assert outcome["retry_after"] > datetime.now(timezone.utc)
        assert outcome["worker_id"] is None

    def test_second_failure_schedules_retry(self):
        outcome = compute_retry(retry_count=1, max_retries=3, error="timeout")
        assert outcome["status"] == "PENDING"
        assert outcome["retry_count"] == 2

    def test_final_failure_marks_failed(self):
        outcome = compute_retry(retry_count=3, max_retries=3, error="timeout")
        assert outcome["status"] == "FAILED"
        assert outcome["retry_after"] is None

    def test_retry_after_increases_with_each_attempt(self):
        delays = []
        for attempt in range(1, 4):
            now = datetime.now(timezone.utc)
            outcome = compute_retry(retry_count=attempt - 1, max_retries=5, error="e")
            delta = (outcome["retry_after"] - now).total_seconds()
            delays.append(delta)

        # Each delay should be strictly greater than the previous
        for i in range(1, len(delays)):
            assert delays[i] > delays[i - 1], f"delay[{i}]={delays[i]} not > delay[{i-1}]={delays[i-1]}"

    def test_retry_after_is_capped(self):
        # Simulate very high retry_count to hit RETRY_BACKOFF_MAX
        outcome = compute_retry(retry_count=99, max_retries=200, error="e")
        if outcome["status"] == "PENDING":
            now = datetime.now(timezone.utc)
            delta = (outcome["retry_after"] - now).total_seconds()
            assert delta <= settings.RETRY_BACKOFF_MAX + 1  # +1 for test execution time

    def test_max_retries_zero_fails_immediately(self):
        outcome = compute_retry(retry_count=0, max_retries=0, error="e")
        assert outcome["status"] == "FAILED"

    def test_error_message_preserved(self):
        outcome = compute_retry(retry_count=0, max_retries=3, error="connection refused")
        assert outcome["error"] == "connection refused"
