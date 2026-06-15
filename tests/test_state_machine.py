import pytest
from app.models.task import TaskStatus
from app.services.state_machine import is_transition_valid, is_terminal


class TestStateMachine:
    def test_pending_to_ready(self):
        assert is_transition_valid(TaskStatus.PENDING, TaskStatus.READY)

    def test_ready_to_running(self):
        assert is_transition_valid(TaskStatus.READY, TaskStatus.RUNNING)

    def test_running_to_succeeded(self):
        assert is_transition_valid(TaskStatus.RUNNING, TaskStatus.SUCCEEDED)

    def test_running_to_retrying(self):
        assert is_transition_valid(TaskStatus.RUNNING, TaskStatus.RETRYING)

    def test_running_to_failed(self):
        assert is_transition_valid(TaskStatus.RUNNING, TaskStatus.FAILED)

    def test_running_to_pending_on_crash_recovery(self):
        assert is_transition_valid(TaskStatus.RUNNING, TaskStatus.PENDING)

    def test_succeeded_is_terminal(self):
        assert is_terminal(TaskStatus.SUCCEEDED)
        assert not is_transition_valid(TaskStatus.SUCCEEDED, TaskStatus.PENDING)

    def test_failed_is_terminal(self):
        assert is_terminal(TaskStatus.FAILED)
        assert not is_transition_valid(TaskStatus.FAILED, TaskStatus.READY)

    def test_cancelled_is_terminal(self):
        assert is_terminal(TaskStatus.CANCELLED)

    def test_invalid_transition(self):
        assert not is_transition_valid(TaskStatus.PENDING, TaskStatus.RUNNING)
        assert not is_transition_valid(TaskStatus.SUCCEEDED, TaskStatus.FAILED)
