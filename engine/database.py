"""
engine/database.py
SQLite async database: trade log, bot events, and deep historical streak analytics.
"""

import aiosqlite
import logging
import os
import json
from datetime import datetime, timezone
from typing import Optional

logger = logging.getLogger(__name__)
DB_PATH = os.path.join(os.path.dirname(__file__), "..", "logs", "trades.db")


async def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id       INTEGER NOT NULL,
                timestamp    TEXT    NOT NULL,
                symbol       TEXT    NOT NULL,
                direction    TEXT    NOT NULL,
                entry_price  REAL,
                exit_price   REAL DEFAULT 0,
                volume       REAL,
                sl           REAL,
                tp           REAL,
                pnl          REAL DEFAULT 0,
                status       TEXT DEFAULT 'OPEN',
                step_number  INTEGER DEFAULT 1,
                balance_after REAL DEFAULT 0,
                close_reason TEXT DEFAULT '',
                notes        TEXT
            )
        """)
        # Auto-migrate missing columns for existing SQLite tables
        cursor = await db.execute("PRAGMA table_info(trades)")
        columns = [row[1] for row in await cursor.fetchall()]
        if "balance_after" not in columns:
            await db.execute("ALTER TABLE trades ADD COLUMN balance_after REAL DEFAULT 0")
        if "close_reason" not in columns:
            await db.execute("ALTER TABLE trades ADD COLUMN close_reason TEXT DEFAULT ''")
        if "exit_time" not in columns:
            await db.execute("ALTER TABLE trades ADD COLUMN exit_time TEXT DEFAULT ''")

        await db.execute("""
            CREATE TABLE IF NOT EXISTS bot_events (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id     INTEGER NOT NULL,
                timestamp  TEXT    NOT NULL,
                event_type TEXT    NOT NULL,
                details    TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS backtest_results (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id           INTEGER NOT NULL,
                symbol           TEXT,
                start_date       TEXT,
                end_date         TEXT,
                run_at           TEXT,
                initial_balance  REAL,
                final_balance    REAL,
                net_pnl          REAL,
                total_return_pct REAL,
                total_trades     INTEGER,
                win_rate         REAL,
                max_drawdown_pct REAL,
                sharpe_ratio     REAL,
                profit_factor    REAL,
                summary_json     TEXT
            )
        """)
        await db.commit()
    logger.info("Database initialised at %s", DB_PATH)
    await sync_global_state_from_db()


async def sync_global_state_from_db():
    """Populates in-memory global_state BotState objects with current active session totals from SQLite."""
    try:
        from engine.state import global_state
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            cursor = await db.execute("""
                SELECT bot_id,
                       SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END) as wins,
                       SUM(CASE WHEN pnl < 0 THEN 1 ELSE 0 END) as losses,
                       SUM(COALESCE(pnl, 0)) as total_pnl,
                       SUM(CASE WHEN status = 'OPEN' THEN 1 ELSE 0 END) as open_trades
                FROM trades
                WHERE (session_id IS NULL OR session_id = 0)
                GROUP BY bot_id
            """)
            rows = await cursor.fetchall()
            for r in rows:
                bid = r["bot_id"]
                if bid in global_state.bots:
                    b_state = global_state.bots[bid]
                    b_state.win_count = int(r["wins"] or 0)
                    b_state.loss_count = int(r["losses"] or 0)
                    b_state.total_pnl = round(float(r["total_pnl"] or 0.0), 2)
                    b_state.open_trades = int(r["open_trades"] or 0)
    except Exception as e:
        logger.warning("Could not sync global state from db: %s", e)


async def log_trade(
    bot_id: int,
    symbol: str,
    direction: str,
    entry_price: float,
    exit_price: float,
    volume: float,
    sl: float,
    tp: float,
    pnl: float,
    status: str,
    step_number: int,
    notes: str = "",
    balance_after: float = 0.0,
    session_id: int = 0,
) -> Optional[int]:
    from engine.core import get_broker_time
    # New trades belong to the active session unless an explicit one is given.
    if session_id == 0:
        try:
            from engine.core import get_active_session_id
            session_id = get_active_session_id()
        except Exception:
            session_id = 0
    ts = get_broker_time().strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        # Auto-migrate session_id column if missing
        try:
            await db.execute("ALTER TABLE trades ADD COLUMN session_id INTEGER DEFAULT 0")
            await db.commit()
        except Exception:
            pass

        cursor = await db.execute(
            """INSERT INTO trades
               (bot_id, timestamp, symbol, direction, entry_price, exit_price,
                volume, sl, tp, pnl, status, step_number, notes, balance_after, session_id)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (bot_id, ts, symbol, direction, entry_price, exit_price,
             volume, sl, tp, pnl, status, step_number, notes, balance_after, session_id),
        )
        await db.commit()
        return cursor.lastrowid


async def update_trade(trade_id: int, pnl: float, status: str, exit_price: float = 0.0, balance_after: float = 0.0, close_reason: str = ""):
    from engine.core import get_broker_time
    exit_ts = get_broker_time().strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE trades SET pnl=?, status=?, exit_price=?, balance_after=?, close_reason=?, exit_time=? WHERE id=?",
            (pnl, status, exit_price, balance_after, close_reason, exit_ts, trade_id),
        )
        await db.commit()


async def update_trade_by_ticket(ticket: int, pnl: float, status: str, exit_price: float = 0.0, balance_after: float = 0.0, close_reason: str = "", bot_id: int = 0):
    """Update trade in DB by ticket matching notes or bot_id OPEN status."""
    from engine.core import get_broker_time
    exit_ts = get_broker_time().strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "SELECT id FROM trades WHERE notes LIKE ? AND status = 'OPEN' ORDER BY id DESC LIMIT 1",
(f"%{ticket}%",)
        )
        row = await cursor.fetchone()
        if not row and bot_id > 0:
            # Fallback used when the bot adopted a pre-existing position after a
            # restart (the ticket is not in notes). Only update if there is
            # exactly ONE open trade for this bot, otherwise storing could
            # overwrite the wrong trade's DB row.
            cursor = await db.execute(
                "SELECT COUNT(*) FROM trades WHERE bot_id = ? AND status = 'OPEN'",
                (bot_id,)
            )
            count_row = await cursor.fetchone()
            if count_row and count_row[0] == 1:
                cursor = await db.execute(
                    "SELECT id FROM trades WHERE bot_id = ? AND status = 'OPEN' ORDER BY id ASC",
                    (bot_id,)
                )
                row = await cursor.fetchone()

        if row:
            trade_id = row[0]
            await db.execute(
                "UPDATE trades SET pnl=?, status=?, exit_price=?, balance_after=?, close_reason=?, exit_time=? WHERE id=?",
                (pnl, status, exit_price, balance_after, close_reason, exit_ts, trade_id),
            )
            await db.commit()
            return trade_id
    return None


async def get_trades(bot_id: Optional[int] = None, limit: int = 100,
                     session_id: Optional[int] = None) -> list:
    from engine.core import calc_duration_str
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        try:
            await db.execute("ALTER TABLE trades ADD COLUMN session_id INTEGER DEFAULT 0")
            await db.commit()
        except Exception:
            pass

        conditions = []
        params: list = []
        if bot_id is not None and bot_id > 0:
            conditions.append("bot_id=?")
            params.append(bot_id)
        if session_id is not None:
            if session_id == 0:
                conditions.append("(session_id IS NULL OR session_id=0)")
            else:
                conditions.append("session_id=?")
                params.append(session_id)

        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.append(limit)
        cursor = await db.execute(
            f"SELECT * FROM trades {where} ORDER BY id DESC LIMIT ?", params
        )
        rows = await cursor.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            open_t = str(d.get("timestamp") or "")
            exit_t = str(d.get("exit_time") or "")
            d["open_time"] = open_t
            d["close_time"] = exit_t if exit_t else ("🟢 LIVE" if d.get("status") == "OPEN" else "—")
            d["duration"] = calc_duration_str(open_t, exit_t)
            result.append(d)
        return result


async def get_losing_streak_analytics(bot_id: Optional[int] = None, initial_balance: float = 100.0) -> dict:
    """
    Computes rigorous losing streak analytics:
    - Distribution & frequency of losing streaks (e.g. 1 loss: 12 times, 2 in a row: 4 times, 5 in a row: 1 time)
    - Maximum losing streak length
    - Current active losing streak
    - Cumulative balance progression per trade run
    """
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        if bot_id is not None and bot_id > 0:
            cursor = await db.execute(
                "SELECT id, bot_id, timestamp, direction, pnl, status, step_number, volume FROM trades WHERE bot_id=? AND status IN ('WIN', 'LOSS') ORDER BY id ASC",
                (bot_id,)
            )
        else:
            cursor = await db.execute(
                "SELECT id, bot_id, timestamp, direction, pnl, status, step_number, volume FROM trades WHERE status IN ('WIN', 'LOSS') ORDER BY id ASC"
            )
        rows = await cursor.fetchall()
        trades = [dict(r) for r in rows]

    if not trades:
        return {
            "total_trades": 0,
            "max_losing_streak": 0,
            "current_losing_streak": 0,
            "avg_losing_streak": 0.0,
            "streak_frequency": {},  # { "1": count, "2": count, ... }
            "cumulative_balance_curve": [{"t": "Start", "balance": initial_balance}],
            "loss_runs": []  # [{start_id, end_id, length, total_loss}]
        }

    running_bal = initial_balance
    bal_curve = [{"t": "Start", "balance": round(running_bal, 2)}]

    streak_freq = {}
    loss_runs = []
    
    current_streak = 0
    current_run_loss = 0.0
    run_start_t = None
    max_streak = 0

    all_streaks_list = []

    for t in trades:
        pnl = float(t["pnl"])
        running_bal += pnl
        bal_curve.append({
            "id": t["id"],
            "t": t["timestamp"][:19],
            "bot_id": t["bot_id"],
            "pnl": round(pnl, 2),
            "balance": round(running_bal, 2)
        })

        if t["status"] == "LOSS" or pnl < 0:
            current_streak += 1
            current_run_loss += abs(pnl)
            if current_streak == 1:
                run_start_t = t["timestamp"]
            if current_streak > max_streak:
                max_streak = current_streak
        else:
            # Win occurred – close ongoing losing streak if any
            if current_streak > 0:
                s_key = str(current_streak)
                streak_freq[s_key] = streak_freq.get(s_key, 0) + 1
                all_streaks_list.append(current_streak)
                loss_runs.append({
                    "length": current_streak,
                    "total_loss": round(current_run_loss, 2),
                    "start_time": run_start_t,
                    "end_time": t["timestamp"]
                })
                current_streak = 0
                current_run_loss = 0.0
                run_start_t = None

    # If currently in a losing streak
    if current_streak > 0:
        s_key = str(current_streak)
        streak_freq[s_key] = streak_freq.get(s_key, 0) + 1
        all_streaks_list.append(current_streak)

    avg_streak = round(sum(all_streaks_list) / len(all_streaks_list), 2) if all_streaks_list else 0.0

    return {
        "total_trades": len(trades),
        "max_losing_streak": max_streak,
        "current_losing_streak": current_streak,
        "avg_losing_streak": avg_streak,
        "streak_frequency": streak_freq,
        "cumulative_balance_curve": bal_curve,
        "loss_runs": loss_runs[-10:] # last 10 loss runs
    }


async def get_session_analytics(session_id: Optional[int] = None) -> dict:
    """
    Computes rigorous per-bot session analytics:
    - Total trades, wins, losses, win rate, loss rate
    - Realized P&L, gross profit, gross loss, profit factor
    - Average win, average loss, payoff ratio, expectancy
    - Max winning streak, max losing streak, current streak
    - Largest single win, largest single loss, total volume
    - Available sessions list with timestamps & trade summaries
    """
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        try:
            await db.execute("ALTER TABLE trades ADD COLUMN session_id INTEGER DEFAULT 0")
            await db.commit()
        except Exception:
            pass

        # Query trades based on session_id
        if session_id is None or session_id == 0:
            cursor = await db.execute(
                "SELECT * FROM trades WHERE (session_id IS NULL OR session_id=0) ORDER BY id ASC"
            )
        elif session_id == -1: # All historical sessions combined
            cursor = await db.execute("SELECT * FROM trades ORDER BY id ASC")
        else:
            cursor = await db.execute(
                "SELECT * FROM trades WHERE session_id=? ORDER BY id ASC",
                (session_id,)
            )
        rows = await cursor.fetchall()
        trades = [dict(r) for r in rows]

        # Get detailed session list
        cursor = await db.execute(
            """SELECT COALESCE(session_id, 0) as s_id, 
                      COUNT(*) as count, 
                      SUM(CASE WHEN status IN ('WIN', 'LOSS') THEN pnl ELSE 0 END) as total_pnl,
                      SUM(CASE WHEN status='WIN' OR pnl > 0 THEN 1 ELSE 0 END) as win_count,
                      MIN(timestamp) as start_t,
                      MAX(timestamp) as end_t
               FROM trades 
               GROUP BY s_id 
               ORDER BY s_id DESC"""
        )
        s_rows = await cursor.fetchall()
        
    sessions_meta = []
    for r in s_rows:
        sid = r["s_id"]
        c = r["count"]
        pnl_val = round(float(r["total_pnl"] or 0), 2)
        win_c = r["win_count"]
        wr = round((win_c / c * 100), 1) if c > 0 else 0.0
        
        if sid == 0:
            label = f"🟢 Current Live Session ({c} trades | ${pnl_val:+.2f})"
        else:
            try:
                dt_str = datetime.fromtimestamp(sid, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            except Exception:
                dt_str = f"Session #{sid}"
            label = f"📦 {dt_str} ({c} trades | ${pnl_val:+.2f})"
            
        sessions_meta.append({
            "id": sid,
            "label": label,
            "trade_count": c,
            "net_pnl": pnl_val,
            "win_rate": wr,
            "start_time": r["start_t"] or "",
            "end_time": r["end_t"] or ""
        })

    bot_meta = {
        1: {"name": "Breakout Trend", "tag": "Pure Trend", "desc": "Donchian Structural Breakout"},
        2: {"name": "Capped Scalper", "tag": "Tick Scalper", "desc": "Micro-Tick Velocity Scalper"},
        3: {"name": "DOM Hybrid", "tag": "Level 2 DOM", "desc": "Order Book Liquidity Wall Hybrid"},
        4: {"name": "Volatility Flow", "tag": "24H Dynamic ATR", "desc": "Multi-Timeframe Volatility Flow"},
        5: {"name": "FVG Sweep", "tag": "H4 FVG Liquidity", "desc": "Fair Value Gap Institutional Retest"},
    }

    per_bot = {}
    tot_session_gross_profit = 0.0

    for bid in range(1, 6):
        bot_trades = [t for t in trades if t.get("bot_id") == bid]
        closed = [t for t in bot_trades if t.get("status") not in ("OPEN", "ORPHAN")]
        wins = [t for t in closed if t.get("status") == "WIN" or (t.get("pnl") or 0) > 0]
        losses = [t for t in closed if t.get("status") == "LOSS" or (t.get("pnl") or 0) < 0]
        breakevens = [t for t in closed if (t.get("pnl") or 0) == 0 and t.get("status") not in ("WIN", "LOSS")]
        open_t = [t for t in bot_trades if t.get("status") == "OPEN"]

        gross_profit = sum(float(t.get("pnl") or 0) for t in wins)
        gross_loss = abs(sum(float(t.get("pnl") or 0) for t in losses))
        total_pnl = sum(float(t.get("pnl") or 0) for t in closed)
        total_vol = sum(float(t.get("volume") or 0) for t in bot_trades)

        tot_session_gross_profit += gross_profit
        win_rate = round(len(wins) / len(closed) * 100, 1) if closed else 0.0
        loss_rate = round(len(losses) / len(closed) * 100, 1) if closed else 0.0
        profit_factor = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (round(gross_profit, 2) if gross_profit > 0 else 0.0)

        avg_win = round(gross_profit / len(wins), 2) if wins else 0.0
        avg_loss = round(gross_loss / len(losses), 2) if losses else 0.0
        payoff_ratio = round(avg_win / avg_loss, 2) if avg_loss > 0 else 0.0
        expectancy = round((win_rate / 100.0 * avg_win) - ((1.0 - win_rate / 100.0) * avg_loss), 2) if closed else 0.0

        # Streaks
        max_w_streak = 0
        max_l_streak = 0
        cur_w_streak = 0
        cur_l_streak = 0
        current_streak_type = "NONE"
        current_streak_count = 0

        for t in closed:
            p = float(t.get("pnl") or 0)
            if p > 0 or t.get("status") == "WIN":
                cur_w_streak += 1
                cur_l_streak = 0
                if cur_w_streak > max_w_streak: max_w_streak = cur_w_streak
                current_streak_type = "WIN"
                current_streak_count = cur_w_streak
            elif p < 0 or t.get("status") == "LOSS":
                cur_l_streak += 1
                cur_w_streak = 0
                if cur_l_streak > max_l_streak: max_l_streak = cur_l_streak
                current_streak_type = "LOSS"
                current_streak_count = cur_l_streak

        largest_win = round(max((float(t.get("pnl") or 0) for t in wins), default=0.0), 2)
        largest_loss = round(min((float(t.get("pnl") or 0) for t in losses), default=0.0), 2)

        bot_info = bot_meta.get(bid, {"name": f"Bot {bid}", "tag": "Strategy", "desc": ""})

        per_bot[bid] = {
            "bot_id": bid,
            "bot_name": bot_info["name"],
            "strategy_tag": bot_info["tag"],
            "description": bot_info["desc"],
            "total_trades": len(bot_trades),
            "closed_trades": len(closed),
            "open_trades": len(open_t),
            "wins": len(wins),
            "losses": len(losses),
            "breakevens": len(breakevens),
            "win_rate": win_rate,
            "loss_rate": loss_rate,
            "gross_profit": round(gross_profit, 2),
            "gross_loss": round(gross_loss, 2),
            "net_pnl": round(total_pnl, 2),
            "profit_factor": profit_factor,
            "avg_win": avg_win,
            "avg_loss": avg_loss,
            "payoff_ratio": payoff_ratio,
            "expectancy": expectancy,
            "max_win_streak": max_w_streak,
            "max_loss_streak": max_l_streak,
            "current_streak_type": current_streak_type,
            "current_streak_count": current_streak_count,
            "largest_win": largest_win,
            "largest_loss": largest_loss,
            "total_volume": round(total_vol, 2),
        }

    # Overall portfolio totals for this session
    total_closed = [t for t in trades if t.get("status") not in ("OPEN", "ORPHAN")]
    tot_wins = [t for t in total_closed if t.get("status") == "WIN" or (t.get("pnl") or 0) > 0]
    tot_losses = [t for t in total_closed if t.get("status") == "LOSS" or (t.get("pnl") or 0) < 0]
    tot_gross_p = sum(float(t.get("pnl") or 0) for t in tot_wins)
    tot_gross_l = abs(sum(float(t.get("pnl") or 0) for t in tot_losses))
    tot_pnl = sum(float(t.get("pnl") or 0) for t in total_closed)
    tot_vol = sum(float(t.get("volume") or 0) for t in trades)

    summary = {
        "session_id": session_id if session_id is not None else 0,
        "available_sessions": [s["id"] for s in sessions_meta],
        "sessions_meta": sessions_meta,
        "total_trades": len(trades),
        "closed_trades": len(total_closed),
        "open_trades": len([t for t in trades if t.get("status") == "OPEN"]),
        "wins": len(tot_wins),
        "losses": len(tot_losses),
        "win_rate": round(len(tot_wins) / len(total_closed) * 100, 1) if total_closed else 0.0,
        "gross_profit": round(tot_gross_p, 2),
        "gross_loss": round(tot_gross_l, 2),
        "net_pnl": round(tot_pnl, 2),
        "profit_factor": round(tot_gross_p / tot_gross_l, 2) if tot_gross_l > 0 else (round(tot_gross_p, 2) if tot_gross_p > 0 else 0.0),
        "total_volume": round(tot_vol, 2),
        "bots": per_bot,
    }
    return summary


async def log_event(bot_id: int, event_type: str, details: str = ""):
    ts = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO bot_events (bot_id, timestamp, event_type, details) VALUES (?,?,?,?)",
            (bot_id, ts, event_type, details),
        )
        await db.commit()
