"""
Command executor: maps command names to async handler functions.
In a real deployment, register handlers here or dynamically discover them.
"""
import asyncio
import logging
from typing import Any

logger = logging.getLogger(__name__)

# Registry: command name -> async callable(args: dict) -> Any
_REGISTRY: dict[str, Any] = {}


def register(command: str):
    """Decorator to register a command handler."""
    def decorator(fn):
        _REGISTRY[command] = fn
        return fn
    return decorator


# ── Built-in example handlers ─────────────────────────────────────────────────

@register("echo")
async def _echo(args: dict) -> Any:
    message = args.get("message", "")
    return {"echo": message}


@register("sleep")
async def _sleep(args: dict) -> Any:
    seconds = float(args.get("seconds", 1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


@register("fail")
async def _fail(args: dict) -> Any:
    raise RuntimeError(args.get("reason", "Intentional failure for testing"))


@register("shell")
async def _shell(args: dict) -> Any:
    """Run a whitelisted shell command (extend whitelist for your use case)."""
    cmd = args.get("cmd", "")
    WHITELIST = {"echo", "ls", "pwd", "date", "hostname"}
    base = cmd.split()[0] if cmd else ""
    if base not in WHITELIST:
        raise ValueError(f"Shell command '{base}' is not whitelisted")
    proc = await asyncio.create_subprocess_shell(
        cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(stderr.decode().strip())
    return {"stdout": stdout.decode().strip()}


# ── Executor ──────────────────────────────────────────────────────────────────

async def execute_command(command: str, args: dict) -> tuple[Any, str | None]:
    """
    Dispatch to the registered handler.
    Returns (result, error_string). error_string is None on success.
    """
    handler = _REGISTRY.get(command)
    if handler is None:
        return None, f"Unknown command: '{command}'"

    try:
        result = await handler(args)
        return result, None
    except Exception as exc:
        logger.exception("Command '%s' raised an exception", command)
        return None, str(exc)
