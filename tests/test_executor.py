import pytest
from app.worker.executor import execute_command


@pytest.mark.asyncio
async def test_echo_command():
    result, error = await execute_command("echo", {"message": "hello"})
    assert error is None
    assert result == {"echo": "hello"}


@pytest.mark.asyncio
async def test_sleep_command():
    result, error = await execute_command("sleep", {"seconds": 0.01})
    assert error is None
    assert result["slept"] == pytest.approx(0.01)


@pytest.mark.asyncio
async def test_fail_command():
    result, error = await execute_command("fail", {"reason": "test failure"})
    assert result is None
    assert "test failure" in error


@pytest.mark.asyncio
async def test_unknown_command():
    result, error = await execute_command("does_not_exist", {})
    assert result is None
    assert "Unknown command" in error
