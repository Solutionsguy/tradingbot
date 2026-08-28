"""
engine/runner.py
Bot lifecycle manager: starts/stops individual bots as asyncio tasks.
"""

import asyncio
import logging
from typing import Optional

from engine import bot1_breakout, bot2_scalper, bot3_dom, bot4_volatility, bot5_fvg
from engine.state import global_state

logger = logging.getLogger(__name__)

BOT_MODULES = {
    1: bot1_breakout,
    2: bot2_scalper,
    3: bot3_dom,
    4: bot4_volatility,
    5: bot5_fvg,
}


class BotRunner:
    def __init__(self, config: dict):
        self.config = config
        self._tasks: dict[int, asyncio.Task]  = {}
        self._stops: dict[int, asyncio.Event] = {}

    # ── Start / Stop ────────────────────────────────────────────────

    async def start_bot(self, bot_id: int):
        """Start a single bot by ID. No-op if already running."""
        if bot_id in self._tasks and not self._tasks[bot_id].done():
            logger.info(f"Bot {bot_id} already running.")
            return

        if not self.config.get(f"bot{bot_id}", {}).get("enabled", True):
            logger.info(f"Bot {bot_id} is disabled in config.")
            return

        stop_event = asyncio.Event()
        self._stops[bot_id] = stop_event
        module     = BOT_MODULES[bot_id]

        task = asyncio.create_task(
            module.run(self.config, stop_event),
            name=f"bot{bot_id}",
        )
        self._tasks[bot_id] = task
        task.add_done_callback(lambda t: self._on_bot_done(bot_id, t))
        logger.info(f"Bot {bot_id} task created.")

    async def stop_bot(self, bot_id: int):
        """Gracefully stop a single bot by signalling its stop event."""
        if bot_id in self._stops:
            self._stops[bot_id].set()
        if bot_id in self._tasks:
            task = self._tasks[bot_id]
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=10)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
            logger.info(f"Bot {bot_id} stopped.")

    async def start_all(self):
        """Start all enabled bots."""
        for bot_id in BOT_MODULES:
            await self.start_bot(bot_id)

    async def stop_all(self):
        """Stop all running bots."""
        for bot_id in list(self._tasks.keys()):
            await self.stop_bot(bot_id)

    # ── Status ──────────────────────────────────────────────────────

    def get_status(self) -> dict:
        """Return per-bot running state."""
        return {
            bot_id: {
                "running": bot_id in self._tasks and not self._tasks[bot_id].done(),
                "state": global_state.get_bot(bot_id).to_dict(),
            }
            for bot_id in BOT_MODULES
        }

    # ── Internal ────────────────────────────────────────────────────

    def _on_bot_done(self, bot_id: int, task: asyncio.Task):
        if task.cancelled():
            logger.info(f"Bot {bot_id} was cancelled.")
        elif task.exception():
            logger.error(f"Bot {bot_id} raised an exception: {task.exception()}")
            global_state.update_bot(bot_id, status="ERROR", last_error=str(task.exception()))
        else:
            logger.info(f"Bot {bot_id} finished cleanly.")
