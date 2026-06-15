"""Entry point for standalone worker processes."""
import asyncio
import logging
from app.worker.worker import run_worker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
)

if __name__ == "__main__":
    asyncio.run(run_worker())
