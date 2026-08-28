"""
engine/state.py
Thread-safe global state manager for all five bots.
"""

import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional


# ---------------------------------------------------------------------------
# Bot State
# ---------------------------------------------------------------------------

@dataclass
class BotState:
    bot_id: int
    name: str
    status: str = "IDLE"
    current_step: int = 1
    current_stake: float = 0.50
    total_pnl: float = 0.0
    open_trades: int = 0
    win_count: int = 0
    loss_count: int = 0
    last_signal: str = "—"
    last_error: str = ""
    halt_until: Optional[float] = None
    last_update: str = ""
    circuit_breaker_hits: int = 0
    anti_martingale_size: float = 0.50
    velocity_stats: Optional[dict] = field(default_factory=lambda: {
        "current_velocity": 0.0,
        "normal_baseline": 0.0,
        "status": "INITIALIZING",
        "highest_velocity": None,
        "lowest_velocity": None,
        "recent_spikes": []
    })

    def win_rate(self) -> float:
        total = self.win_count + self.loss_count
        return round((self.win_count / total) * 100, 1) if total > 0 else 0.0

    def is_halted(self) -> bool:
        if self.halt_until is None:
            return False
        return datetime.now(timezone.utc).timestamp() < self.halt_until

    def to_dict(self) -> dict:
        d = {
            "bot_id": self.bot_id,
            "name": self.name,
            "status": self.status,
            "current_step": self.current_step,
            "current_stake": round(self.current_stake, 2),
            "total_pnl": round(self.total_pnl, 2),
            "open_trades": self.open_trades,
            "win_count": self.win_count,
            "loss_count": self.loss_count,
            "win_rate": self.win_rate(),
            "last_signal": self.last_signal,
            "last_error": self.last_error,
            "halt_until": self.halt_until,
            "last_update": self.last_update,
            "circuit_breaker_hits": self.circuit_breaker_hits,
            "anti_martingale_size": round(self.anti_martingale_size, 2),
        }
        if self.velocity_stats:
            d["velocity_stats"] = self.velocity_stats
        return d


# ---------------------------------------------------------------------------
# Global State Singleton
# ---------------------------------------------------------------------------

class GlobalState:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._initialized = True
        self._rlock = threading.RLock()

        self.bots: dict[int, BotState] = {
            1: BotState(bot_id=1, name="Breakout Trend", current_stake=0.50),
            2: BotState(bot_id=2, name="Capped Scalper", current_stake=0.50),
            3: BotState(bot_id=3, name="DOM Hybrid", current_stake=0.50),
            4: BotState(bot_id=4, name="Volatility Flow", current_stake=0.25),
            5: BotState(bot_id=5, name="FVG Sweep", current_stake=0.25),
        }

        # Shared live account feed snapshot
        self.account_info: dict = {
            "balance": 100.0,
            "equity": 100.0,
            "margin": 0.0,
            "free_margin": 100.0,
            "margin_level": 0.0,
            "floating_profit": 0.0,
            "currency": "USD"
        }
        self.live_positions: list = []

        # Activity ring buffer (last 200 entries per bot)
        self.activity_log: list[dict] = []
        self._max_activities = 200

    def get_bot(self, bot_id: int) -> BotState:
        with self._rlock:
            return self.bots[bot_id]

    def update_bot(self, bot_id: int, **kwargs):
        with self._rlock:
            state = self.bots[bot_id]
            for k, v in kwargs.items():
                if hasattr(state, k):
                    setattr(state, k, v)
            state.last_update = datetime.now(timezone.utc).isoformat()

    def set_status(self, bot_id: int, status: str):
        self.update_bot(bot_id, status=status)

    def record_win(self, bot_id: int, pnl: float):
        with self._rlock:
            s = self.bots[bot_id]
            s.win_count += 1
            s.total_pnl += pnl
            s.last_update = datetime.now(timezone.utc).isoformat()

    def record_loss(self, bot_id: int, pnl: float):
        with self._rlock:
            s = self.bots[bot_id]
            s.loss_count += 1
            s.total_pnl += pnl
            s.last_update = datetime.now(timezone.utc).isoformat()

    def total_pnl(self) -> float:
        with self._rlock:
            return round(sum(b.total_pnl for b in self.bots.values()), 2)

    def total_trades(self) -> int:
        with self._rlock:
            return sum(b.win_count + b.loss_count for b in self.bots.values())

    def update_account(self, balance: float, equity: float):
        with self._rlock:
            self.account_info["balance"] = balance
            self.account_info["equity"] = equity

    def update_live_feed(self, account_info: dict, live_positions: list):
        with self._rlock:
            self.account_info = account_info
            self.live_positions = live_positions

    def log_activity(self, bot_id: int, level: str, category: str, message: str, details: dict = None):
        """Log a bot activity entry in Broker Server Time. Categories: DATA, SIGNAL, FILTER, TRADE, ERROR, INFO."""
        from engine.core import get_broker_time
        with self._rlock:
            entry = {
                "ts": get_broker_time().strftime("%H:%M:%S"),
                "bot": bot_id,
                "level": level,       # INFO, WARN, ERROR
                "cat": category,       # DATA, SIGNAL, FILTER, TRADE, ERROR, INFO
                "msg": message,
            }
            if details:
                entry["d"] = details
            self.activity_log.append(entry)
            if len(self.activity_log) > self._max_activities:
                self.activity_log = self.activity_log[-self._max_activities:]

    def get_activities(self, bot_id: int = None, limit: int = 50) -> list[dict]:
        with self._rlock:
            if bot_id:
                filtered = [a for a in self.activity_log if a["bot"] == bot_id]
            else:
                filtered = self.activity_log
            return filtered[-limit:]

    def clear_activities(self):
        """Wipe the in-memory activity log (used on session reset)."""
        with self._rlock:
            self.activity_log = []

    def snapshot(self) -> dict:
        from engine.core import get_broker_time, get_trading_mode
        with self._rlock:
            b_now = get_broker_time()
            return {
                "timestamp": b_now.isoformat(),
                "broker_time": b_now.strftime("%H:%M:%S"),
                "account": self.account_info,
                "live_positions": self.live_positions,
                "total_pnl": self.total_pnl(),
                "total_trades": self.total_trades(),
                "bots": {bid: b.to_dict() for bid, b in self.bots.items()},
                "trading_mode": get_trading_mode(),
            }


global_state = GlobalState()
