"""
engine/paper.py
Paper trading engine — simulates order execution, P&L, and position management
locally without any MT5 connection. Used on Linux servers and for backtesting.
"""

import logging
import time
import threading
from datetime import datetime, timezone
from typing import Optional

logger = logging.getLogger(__name__)


MAGIC_BOT_MAP = {
    202601: (1, "Bot 1: Breakout Trend"),
    202602: (2, "Bot 2: Capped Scalper"),
    202603: (3, "Bot 3: DOM Hybrid"),
    202604: (4, "Bot 4: Volatility Flow"),
}


class PaperPosition:
    def __init__(self, ticket: int, symbol: str, direction: str,
                 volume: float, entry_price: float, sl: float, tp: float,
                 comment: str = "", magic: int = 202600):
        self.ticket = ticket
        self.symbol = symbol
        self.type = direction  # "BUY" or "SELL"
        self.volume = volume
        self.price_open = entry_price
        self.price_current = entry_price
        self.sl = sl
        self.tp = tp
        self.profit = 0.0
        self.swap = 0.0
        self.comment = comment
        self.magic = magic
        self.time = int(time.time())

    def to_dict(self):
        bot_id, bot_name = MAGIC_BOT_MAP.get(self.magic, (0, "Manual / Unknown"))
        if bot_id == 0:
            if self.comment.startswith("B1"):
                bot_id, bot_name = (1, "Bot 1: Breakout Trend")
            elif self.comment.startswith("B2"):
                bot_id, bot_name = (2, "Bot 2: Capped Scalper")
            elif self.comment.startswith("B3"):
                bot_id, bot_name = (3, "Bot 3: DOM Hybrid")
            elif self.comment.startswith("B4"):
                bot_id, bot_name = (4, "Bot 4: Volatility Flow")

        return {
            "ticket": self.ticket,
            "bot_id": bot_id,
            "bot_name": bot_name,
            "time": datetime.fromtimestamp(self.time, tz=timezone.utc).strftime("%H:%M:%S"),
            "symbol": self.symbol,
            "type": self.type,
            "volume": round(self.volume, 2),
            "price_open": round(self.price_open, 2),
            "price_current": round(self.price_current, 2),
            "sl": round(self.sl, 2),
            "tp": round(self.tp, 2),
            "profit": round(self.profit, 2),
            "swap": round(self.swap, 2),
            "comment": self.comment,
            "magic": self.magic,
        }


class PaperEngine:
    """
    Thread-safe simulated trading engine.
    Tracks virtual positions, balance, equity, and simulates SL/TP hits.
    """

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

        # Simulated account
        self.balance = 100.0
        self.equity = 100.0
        self.margin = 0.0
        self.margin_free = 100.0
        self.currency = "USD"

        # Position tracking
        self._positions: dict[int, PaperPosition] = {}
        self._next_ticket = 100001
        self._trade_history: list[dict] = []

        # Simulated spread (in price points)
        self._simulated_spread = 0.30  # ~3 pips for XAUUSD

        # Active symbol for simulated price feed
        self._current_price = 2350.0  # Default gold price

        # Price evolution state (creates realistic trends instead of static noise)
        self._momentum = 0.0
        self._last_evolve_time = time.time()
        self._ohlcv_cache = None  # Persistent OHLCV history
        self._tick_cache = []     # Persistent tick history

    def update_price(self, price: float):
        """Update simulated market price and recalculate P&L."""
        with self._rlock:
            self._current_price = price
            self._recalculate()

    def _evolve_price(self):
        """Evolve the simulated price using momentum-based random walk.
        Creates realistic trends that bots can detect and trade."""
        import numpy as np
        now = time.time()
        elapsed = now - self._last_evolve_time
        if elapsed < 0.5:
            return  # Don't evolve too frequently
        self._last_evolve_time = now

        # Momentum with mean reversion (creates trends that eventually reverse)
        self._momentum = 0.85 * self._momentum + np.random.normal(0, 0.6)
        # Occasional larger moves (volatility spikes)
        if np.random.random() < 0.05:
            self._momentum += np.random.choice([-1, 1]) * np.random.uniform(1.0, 3.0)
        # Apply price change
        self._current_price += self._momentum + np.random.normal(0, 0.2)
        # Keep price in reasonable range
        self._current_price = max(1800.0, min(3000.0, self._current_price))
        self._recalculate()

    def _recalculate(self):
        """Recalculate P&L for all open positions based on current price."""
        total_floating = 0.0
        for pos in self._positions.values():
            if pos.type == "BUY":
                pos.price_current = self._current_price
                pos.profit = (pos.price_current - pos.price_open) * pos.volume * 100
            else:  # SELL
                pos.price_current = self._current_price
                pos.profit = (pos.price_open - pos.price_current) * pos.volume * 100
            total_floating += pos.profit

            # Check SL/TP hits
            self._check_exit(pos)

        self.margin = sum(p.volume * self._current_price * 0.01 for p in self._positions.values())  # 1% margin
        self.equity = self.balance + total_floating
        self.margin_free = self.equity - self.margin

    def _check_exit(self, pos: PaperPosition):
        """Check if position hit SL or TP."""
        if pos.type == "BUY":
            if pos.sl > 0 and pos.price_current <= pos.sl:
                self._close_position(pos, pos.sl, "SL_HIT")
            elif pos.tp > 0 and pos.price_current >= pos.tp:
                self._close_position(pos, pos.tp, "TP_HIT")
        else:  # SELL
            if pos.sl > 0 and pos.price_current >= pos.sl:
                self._close_position(pos, pos.sl, "SL_HIT")
            elif pos.tp > 0 and pos.price_current <= pos.tp:
                self._close_position(pos, pos.tp, "TP_HIT")

    def _close_position(self, pos: PaperPosition, exit_price: float, reason: str):
        """Close a position and record the trade."""
        if pos.type == "BUY":
            pnl = (exit_price - pos.price_open) * pos.volume * 100
        else:
            pnl = (pos.price_open - exit_price) * pos.volume * 100

        self.balance += pnl
        self._trade_history.append({
            "ticket": pos.ticket,
            "symbol": pos.symbol,
            "type": pos.type,
            "volume": pos.volume,
            "entry": pos.price_open,
            "exit": exit_price,
            "pnl": pnl,
            "reason": reason,
            "comment": pos.comment,
            "time": datetime.now(timezone.utc).isoformat(),
        })

        logger.info(f"[PAPER] Position {pos.ticket} closed: {pos.type} {pos.volume} @ {exit_price:.2f} | PnL=${pnl:.2f} | {reason}")

        if pos.ticket in self._positions:
            del self._positions[pos.ticket]

    # ── Public API (mirrors MT5 API) ────────────────────────────────────

    def get_account_info(self) -> dict:
        with self._rlock:
            self._recalculate()
            margin_lvl = (self.equity / self.margin * 100) if self.margin > 0 else 0.0
            return {
                "balance": round(self.balance, 2),
                "equity": round(self.equity, 2),
                "margin": round(self.margin, 2),
                "free_margin": round(self.margin_free, 2),
                "margin_level": round(margin_lvl, 1),
                "floating_profit": round(self.equity - self.balance, 2),
                "currency": self.currency,
            }

    def get_positions(self, symbol: str = "") -> list[PaperPosition]:
        with self._rlock:
            if symbol:
                return [p for p in self._positions.values() if p.symbol == symbol]
            return list(self._positions.values())

    def place_order(self, symbol: str, direction: str, volume: float,
                    sl: float, tp: float, comment: str = "", magic: int = 202600) -> Optional[int]:
        with self._rlock:
            ticket = self._next_ticket
            self._next_ticket += 1

            entry_price = self._current_price + (self._simulated_spread / 2 if direction == "BUY" else -self._simulated_spread / 2)

            pos = PaperPosition(ticket, symbol, direction, volume, entry_price, sl, tp, comment, magic)
            self._positions[ticket] = pos

            logger.info(f"[PAPER] Order placed: {direction} {volume} lots @ {entry_price:.2f} SL={sl:.2f} TP={tp:.2f} | {comment}")
            return ticket

    def close_position(self, ticket: int) -> bool:
        with self._rlock:
            pos = self._positions.get(ticket)
            if not pos:
                return False
            self._close_position(pos, self._current_price, "MANUAL_CLOSE")
            return True

    def close_position_partial(self, ticket: int, close_volume: float) -> bool:
        """Close a partial volume of a position."""
        with self._rlock:
            pos = self._positions.get(ticket)
            if not pos:
                return False

            close_vol = min(close_volume, pos.volume)
            if close_vol <= 0:
                return False

            # Calculate partial PnL
            if pos.type == "BUY":
                pnl = (self._current_price - pos.price_open) * close_vol * 100
            else:
                pnl = (pos.price_open - self._current_price) * close_vol * 100

            self.balance += pnl
            pos.volume = round(pos.volume - close_vol, 2)

            self._trade_history.append({
                "ticket": pos.ticket,
                "symbol": pos.symbol,
                "type": pos.type,
                "volume": close_vol,
                "entry": pos.price_open,
                "exit": self._current_price,
                "pnl": pnl,
                "reason": "PARTIAL_TP",
                "comment": pos.comment,
                "time": datetime.now(timezone.utc).isoformat(),
            })

            logger.info(f"[PAPER] Partial close: {ticket} volume={close_vol:.2f} remaining={pos.volume:.2f} PnL=${pnl:.2f}")

            # Remove position if fully closed
            if pos.volume <= 0.001:
                del self._positions[ticket]

            return True

    def modify_sl(self, ticket: int, new_sl: float) -> bool:
        with self._rlock:
            pos = self._positions.get(ticket)
            if not pos:
                return False
            pos.sl = new_sl
            return True

    def get_closed_trade_pnl(self, ticket: int) -> float:
        with self._rlock:
            for t in reversed(self._trade_history):
                if t.get("ticket") == ticket:
                    return float(t.get("pnl", 0.0))
            return 0.0

    def get_closed_trade_detail(self, ticket: int) -> dict:
        with self._rlock:
            for t in reversed(self._trade_history):
                if t.get("ticket") == ticket:
                    pnl = float(t.get("pnl", 0.0))
                    price = float(t.get("exit", 0.0))
                    reason = t.get("reason", "CLOSED")
                    return {"pnl": pnl, "exit_price": price, "reason": reason}
            return {"pnl": 0.0, "exit_price": 0.0, "reason": "CLOSED"}

    def get_spread_pips(self, symbol: str) -> float:
        """Return simulated spread in pips."""
        return self._simulated_spread * 10  # Convert to pips (0.1 price = 1 pip for XAUUSD)

    def get_tick_data(self, symbol: str, n: int = 100) -> list:
        """Return simulated tick data with momentum-based directional movement."""
        import numpy as np
        with self._rlock:
            self._evolve_price()
            ticks = []
            now = int(time.time() * 1000)
            price = self._current_price
            # Use current momentum to create directional tick runs
            for i in range(n):
                # Ticks follow momentum with some noise (creates detectable runs)
                tick_change = self._momentum * 0.05 + np.random.normal(0, 0.08)
                price += tick_change
                ts = now - (n - i) * 50  # 50ms intervals
                bid = price - self._simulated_spread / 2
                ask = price + self._simulated_spread / 2
                ticks.append((ts, bid, ask, 0, 0, 0, 0, 0, 0))
            return ticks

    def get_ohlcv(self, symbol: str, timeframe: int, n: int = 200) -> list:
        """Return simulated OHLCV data with persistent trending behavior."""
        import numpy as np
        with self._rlock:
            self._evolve_price()
            now = int(time.time())
            tf_seconds = {1: 60, 5: 300, 15: 900, 30: 1800, 60: 3600, 240: 14400, 1440: 86400}
            step = tf_seconds.get(timeframe, 900)

            # Build or extend persistent OHLCV cache
            if self._ohlcv_cache is None or len(self._ohlcv_cache) < n:
                # Generate initial history with trending random walk
                prices = [self._current_price]
                momentum = 0.0
                for _ in range(n - 1):
                    # Momentum creates real trends (breakouts, pullbacks)
                    momentum = 0.8 * momentum + np.random.normal(0, 0.8)
                    if np.random.random() < 0.03:  # Occasional trend shifts
                        momentum += np.random.choice([-1, 1]) * np.random.uniform(1.5, 4.0)
                    prices.append(prices[-1] + momentum + np.random.normal(0, 0.3))

                result = np.zeros(n, dtype=[
                    ('time', 'i8'), ('open', 'f8'), ('high', 'f8'),
                    ('low', 'f8'), ('close', 'f8'), ('tick_volume', 'i4'),
                    ('spread', 'i4'), ('real_volume', 'i4')
                ])
                for i in range(n):
                    o = prices[i]
                    bar_vol = abs(np.random.normal(0, 1.5))
                    h = o + bar_vol
                    l = o - bar_vol * 0.8
                    c = prices[i + 1] if i + 1 < n else o + np.random.normal(0, 0.5)
                    h = max(h, o, c)
                    l = min(l, o, c)
                    result[i] = (now - (n - i) * step, o, h, l, c, np.random.randint(50, 500), 30, 0)
                self._ohlcv_cache = result
            else:
                # Update the last bar with current price and shift history
                cache = self._ohlcv_cache
                last_time = cache[-1]['time']
                if now - last_time >= step:
                    # Shift left and add a new bar
                    cache[:-1] = cache[1:]
                    prev_close = float(cache[-2]['close'])
                    o = prev_close
                    c = self._current_price
                    bar_vol = abs(np.random.normal(0, 1.5))
                    h = max(o, c) + bar_vol * 0.3
                    l = min(o, c) - bar_vol * 0.3
                    cache[-1] = (now, o, h, l, c, np.random.randint(50, 500), 30, 0)
                else:
                    # Update current bar's close/high/low
                    cur = cache[-1]
                    c = self._current_price
                    h = max(float(cur['high']), c)
                    l = min(float(cur['low']), c)
                    cache[-1]['close'] = c
                    cache[-1]['high'] = h
                    cache[-1]['low'] = l

            return self._ohlcv_cache[-n:] if len(self._ohlcv_cache) >= n else self._ohlcv_cache

    def get_book(self, symbol: str) -> list:
        """Return simulated order book (random depth)."""
        import numpy as np
        with self._rlock:
            base = self._current_price
            book = []
            for i in range(5):
                bid_vol = np.random.randint(100, 500)
                ask_vol = np.random.randint(100, 500)
                book.append(type('BookEntry', (), {
                    'type': 1,  # BOOK_TYPE_BUY
                    'price': round(base - (i + 1) * 0.1, 2),
                    'volume': bid_vol,
                })())
                book.append(type('BookEntry', (), {
                    'type': 2,  # BOOK_TYPE_SELL
                    'price': round(base + (i + 1) * 0.1, 2),
                    'volume': ask_vol,
                })())
            return book

    def get_history_deals(self, hours: int = 24) -> list:
        """Return simulated trade history."""
        return self._trade_history[-100:]

    def reset(self):
        """Reset paper engine to fresh state."""
        with self._rlock:
            self.balance = 100.0
            self.equity = 100.0
            self.margin = 0.0
            self.margin_free = 100.0
            self._positions.clear()
            self._next_ticket = 100001
            self._trade_history.clear()
            logger.info("[PAPER] Engine reset to fresh state.")


# Singleton
paper_engine = PaperEngine()
