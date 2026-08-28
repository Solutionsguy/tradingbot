"""
main.py
FastAPI server: REST API + WebSocket real-time dashboard backend with streak analytics.
Run with:  python main.py
"""

import asyncio
import json
import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, List, Dict, Any

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from engine.core import connect_mt5, shutdown_mt5, get_account_info, get_live_positions_detail, try_reconnect
from engine.database import init_db, get_trades, get_losing_streak_analytics
from engine.runner import BotRunner
from engine.state import global_state

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)

CONFIG_PATH = Path(__file__).parent / "config.json"
CONFIG_LOCK = threading.Lock()  # Prevents race conditions on config writes


def load_config() -> dict:
    with open(CONFIG_PATH, "r", encoding="utf-8-sig") as f:
        return json.load(f)


config = load_config()
runner: BotRunner = BotRunner(config)






# ── WebSocket manager ──────────────────────────────────────────────────────
class ConnectionManager:
    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, data: dict):
        dead = []
        for ws in self.active:
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


async def broadcast_loop():
    global config
    while True:
        try:
            acct = get_account_info()
            positions = get_live_positions_detail()
            global_state.update_live_feed(acct, positions)
            
            # Auto-reconnect MT5
            try_reconnect(config)
            snapshot = global_state.snapshot()
            
            active_id  = config.get("active_account", "demo1")
            accounts   = config.get("accounts", [])
            active_acct = next((a for a in accounts if a["id"] == active_id), {})
            snapshot["active_account"] = active_acct
            snapshot["accounts"] = [{"id": a["id"], "label": a["label"], "type": a["type"]}
                                     for a in accounts]
            
            # MT5 connection status + trading mode
            from engine.core import get_trading_mode
            mode = get_trading_mode()
            snapshot["trading_mode"] = mode
            if mode == "paper":
                snapshot["mt5_connected"] = False
                snapshot["mt5_reason"] = "PAPER mode"
            else:
                try:
                    import MetaTrader5 as mt5
                    info = mt5.account_info()
                    snapshot["mt5_connected"] = info is not None
                    if info:
                        snapshot["mt5_login"] = info.login
                        snapshot["mt5_server"] = info.server
                except Exception:
                    snapshot["mt5_connected"] = False
            
            await manager.broadcast(snapshot)
        except Exception as exc:
            logger.warning(f"Broadcast error: {exc}")
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    
    # Set active session id (new trades log to this session)
    from engine.core import set_active_session_id
    set_active_session_id(config.get("global", {}).get("active_session_id", 0))

    # Connect MT5 BEFORE starting bots (avoids paper-mode race condition)
    try:
        connected = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(None, connect_mt5, config),
            timeout=15.0,
        )
        if connected:
            logger.info("MT5 successfully connected to broker account.")
        else:
            logger.warning("MT5 terminal not responding – running in PAPER mode.")
    except asyncio.TimeoutError:
        logger.warning("MT5 connection timed out after 15s – running in PAPER mode.")
    except Exception as exc:
        logger.warning(f"MT5 connection error: {exc} – running in PAPER mode.")

    await runner.start_all()
    broadcast_task = asyncio.create_task(broadcast_loop(), name="broadcast")
    logger.info("Server ready → http://localhost:%d", config["server"]["port"])
    yield
    broadcast_task.cancel()
    await runner.stop_all()
    shutdown_mt5()
    logger.info("Server shut down.")


app = FastAPI(title="XAU/USD Trading Engine", lifespan=lifespan)

DASHBOARD_DIR = Path(__file__).parent / "dashboard"
app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR)), name="static")


# ── Standard routes ────────────────────────────────────────────────────────

@app.get("/", include_in_schema=False)
async def serve_dashboard():
    return FileResponse(str(DASHBOARD_DIR / "index.html"))


@app.get("/api/status")
async def api_status():
    return JSONResponse(global_state.snapshot())


@app.get("/api/trades")
async def api_trades(bot_id: int = None, limit: int = 200, session_id: int = None):
    trades = await get_trades(bot_id=bot_id, limit=limit, session_id=session_id)
    return JSONResponse({"trades": trades})


@app.get("/api/analytics/streaks")
async def api_losing_streaks(bot_id: int = None, initial_balance: float = 100.0):
    """Returns granular streak distribution, loss frequency, and cumulative balance run curve."""
    analytics = await get_losing_streak_analytics(bot_id=bot_id, initial_balance=initial_balance)
    return JSONResponse(analytics)


@app.get("/api/analytics/session")
async def api_session_analytics(session_id: Optional[int] = None):
    """Returns comprehensive per-bot, per-session metrics (trades, wins, losses, profit/loss, PF, expectancy, streaks)."""
    from engine.database import get_session_analytics
    analytics = await get_session_analytics(session_id=session_id)
    return JSONResponse(analytics)


@app.post("/api/bot/{bot_id}/start")
async def api_start_bot(bot_id: int):
    if bot_id not in range(1, 6):
        raise HTTPException(status_code=404, detail="Bot ID must be 1-5")
    await runner.start_bot(bot_id)
    return {"ok": True, "bot_id": bot_id, "action": "start"}


@app.post("/api/bot/{bot_id}/stop")
async def api_stop_bot(bot_id: int):
    if bot_id not in range(1, 6):
        raise HTTPException(status_code=404, detail="Bot ID must be 1-5")
    await runner.stop_bot(bot_id)
    return {"ok": True, "bot_id": bot_id, "action": "stop"}


@app.post("/api/trade/close")
async def api_close_trade(body: dict):
    """Manually close a running trade by ticket ID, bot ID, or close all."""
    from engine.core import close_position, get_open_positions, check_trade_detail, get_account_info
    from engine.database import update_trade_by_ticket
    ticket = body.get("ticket")
    bot_id = body.get("bot_id")
    close_all = body.get("close_all", False)

    if close_all:
        positions = get_open_positions()
        closed_count = 0
        for p in positions:
            p_ticket = p.ticket
            if close_position(p_ticket):
                closed_count += 1
                await asyncio.sleep(1.5)  # Wait for MT5 to settle deal in history
                detail = check_trade_detail(p_ticket)
                acct = get_account_info()
                bal = acct.get("balance", 0.0) if isinstance(acct, dict) else 0.0
                status_str = "WIN" if detail["pnl"] >= 0 else "LOSS"
                await update_trade_by_ticket(p_ticket, detail["pnl"], status_str, exit_price=detail["exit_price"], balance_after=bal, close_reason="MANUAL CLOSE ✋")
        return {"ok": True, "message": f"Successfully closed all {closed_count} running positions."}

    if bot_id:
        positions = get_open_positions()
        magic_map = {1: 202601, 2: 202602, 3: 202603, 4: 202604, 5: 202605}
        target_magic = magic_map.get(int(bot_id), 0)
        closed = 0
        for p in positions:
            p_magic = getattr(p, "magic", 0)
            p_comment = str(getattr(p, "comment", ""))
            if p_magic == target_magic or p_comment.startswith(f"B{bot_id}"):
                p_ticket = p.ticket
                if close_position(p_ticket):
                    closed += 1
                    await asyncio.sleep(1.5)  # Wait for MT5 to settle deal in history
                    detail = check_trade_detail(p_ticket)
                    acct = get_account_info()
                    bal = acct.get("balance", 0.0) if isinstance(acct, dict) else 0.0
                    status_str = "WIN" if detail["pnl"] >= 0 else "LOSS"
                    await update_trade_by_ticket(p_ticket, detail["pnl"], status_str, exit_price=detail["exit_price"], balance_after=bal, close_reason="MANUAL CLOSE ✋", bot_id=int(bot_id))
        return {"ok": True, "message": f"Successfully closed {closed} trade(s) for Bot {bot_id}."}

    if ticket:
        p_ticket = int(ticket)
        success = close_position(p_ticket)
        if success:
            await asyncio.sleep(1.5)  # Wait for MT5 to settle deal in history
            detail = check_trade_detail(p_ticket)
            acct = get_account_info()
            bal = acct.get("balance", 0.0) if isinstance(acct, dict) else 0.0
            status_str = "WIN" if detail["pnl"] >= 0 else "LOSS"
            await update_trade_by_ticket(p_ticket, detail["pnl"], status_str, exit_price=detail["exit_price"], balance_after=bal, close_reason="MANUAL CLOSE ✋")
            return {"ok": True, "message": f"Position #{ticket} manually closed ({status_str} ${detail['pnl']:.2f})."}
        else:
            raise HTTPException(status_code=400, detail=f"Failed to close position #{ticket}.")

    raise HTTPException(status_code=400, detail="Must provide 'ticket', 'bot_id', or 'close_all'.")


@app.get("/api/config")
async def api_get_config():
    return JSONResponse(
        load_config(),
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Expires": "0"
        }
    )


@app.post("/api/config/global")
async def api_update_global_config(body: dict):
    global config
    try:
        with CONFIG_LOCK:
            config["global"].update(body)
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(config, f, indent=2)
        runner.config = config
        return {"ok": True, "message": "Global configuration saved successfully."}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/config/bot/{bot_id}")
async def api_update_bot_config(bot_id: int, body: dict):
    global config
    if bot_id not in range(1, 6):
        raise HTTPException(status_code=404, detail="Bot ID must be 1-5")
    try:
        with CONFIG_LOCK:
            bot_key = f"bot{bot_id}"
            config[bot_key].update(body)
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(config, f, indent=2)
        runner.config = config
        return {"ok": True, "message": f"Bot {bot_id} settings saved successfully."}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/mt5/status")
async def api_mt5_status():
    """Check if MT5 terminal is currently connected."""
    from engine.core import MT5_AVAILABLE, get_trading_mode
    mode = get_trading_mode()

    if mode == "paper":
        return {
            "connected": False,
            "mode": "paper",
            "reason": "Running in PAPER trading mode (no real execution)",
        }

    if not MT5_AVAILABLE:
        return {"connected": False, "mode": "none", "reason": "MetaTrader5 library not installed"}
    try:
        import MetaTrader5 as mt5
        info = mt5.account_info()
        if info:
            return {
                "connected": True,
                "mode": "mt5",
                "login": info.login,
                "server": info.server,
                "name": info.name,
                "balance": round(info.balance, 2),
                "currency": info.currency,
                "trade_mode": "DEMO" if info.trade_mode == 0 else "LIVE",
            }
        return {"connected": False, "mode": "mt5", "reason": "Terminal not logged in"}
    except Exception as exc:
        return {"connected": False, "mode": "mt5", "reason": str(exc)}


@app.post("/api/account/switch")
async def api_switch_account(body: dict):
    global config
    account_id = body.get("account_id")
    accounts = config.get("accounts", [])
    target = next((a for a in accounts if a["id"] == account_id), None)
    if not target:
        raise HTTPException(status_code=404, detail=f"Account '{account_id}' not found.")

    await runner.stop_all()

    with CONFIG_LOCK:
        config["active_account"] = account_id
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(config, f, indent=2)

    shutdown_mt5()
    try:
        connected = await asyncio.wait_for(
            asyncio.get_event_loop().run_in_executor(None, connect_mt5, config),
            timeout=15.0,
        )
    except Exception:
        connected = False

    await runner.start_all()

    return {
        "ok": True,
        "active_account": account_id,
        "label": target["label"],
        "type": target["type"],
        "mt5_connected": connected,
    }


@app.post("/api/account/update")
async def api_update_account(body: dict):
    global config
    account_id = body.get("id")
    accounts = config.get("accounts", [])
    idx = next((i for i, a in enumerate(accounts) if a["id"] == account_id), None)
    if idx is None:
        raise HTTPException(status_code=404, detail="Account not found.")
    with CONFIG_LOCK:
        accounts[idx].update(body)
        config["accounts"] = accounts
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(config, f, indent=2)
    return {"ok": True, "message": "Account credentials saved."}


# ── Backtesting ────────────────────────────────────────────────────────────

class BacktestRequest(BaseModel):
    bot_id:          int
    symbol:          str = "XAUUSD"
    date_from:       str
    date_to:         str
    initial_balance: float = 100.0
    timeframe:       str = "M15"   # M1, M5, M15, M30, H1, H4, D1
    overrides:       dict = {}     # Custom parameter overrides
    monte_carlo:     bool = False  # Run Monte Carlo simulation
    mc_simulations:  int = 1000    # Number of MC simulations

@app.post("/api/backtest/run")
async def api_run_backtest(body: BacktestRequest):
    from engine.backtest import run_backtest
    try:
        date_from = datetime.strptime(body.date_from, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        date_to   = datetime.strptime(body.date_to,   "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError:
        raise HTTPException(status_code=400, detail="Dates must be YYYY-MM-DD format.")

    if date_from >= date_to:
        raise HTTPException(status_code=400, detail="date_from must be before date_to.")

    try:
        result = await asyncio.get_event_loop().run_in_executor(
            None,
            run_backtest,
            body.bot_id,
            body.symbol,
            date_from,
            date_to,
            config,
            body.initial_balance,
            body.timeframe,
            body.overrides,
            body.monte_carlo,
            body.mc_simulations,
        )
        return JSONResponse(result.to_dict())
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except Exception as exc:
        logger.exception("Backtest error")
        raise HTTPException(status_code=500, detail=str(exc))




@app.post("/api/backtest/multi-period")
async def api_multi_period_backtest(bot_id: int, symbol: str = "XAUUSD",
                                     initial_balance: float = 100.0):
    """Run backtest across multiple time periods for comparison."""
    from engine.backtest import run_multi_period
    periods = [
        ("Last 3 Months", datetime(2026, 5, 24, tzinfo=timezone.utc), datetime(2026, 8, 24, tzinfo=timezone.utc)),
        ("Last 6 Months", datetime(2026, 2, 24, tzinfo=timezone.utc), datetime(2026, 8, 24, tzinfo=timezone.utc)),
        ("Last 1 Year", datetime(2025, 8, 24, tzinfo=timezone.utc), datetime(2026, 8, 24, tzinfo=timezone.utc)),
        ("Last 2 Years", datetime(2024, 8, 24, tzinfo=timezone.utc), datetime(2026, 8, 24, tzinfo=timezone.utc)),
        ("All Available", datetime(2022, 1, 1, tzinfo=timezone.utc), datetime(2026, 8, 24, tzinfo=timezone.utc)),
    ]
    try:
        results = await asyncio.get_event_loop().run_in_executor(
            None, run_multi_period, bot_id, symbol, config, periods, initial_balance
        )
        return JSONResponse([r.to_dict() for r in results])
    except Exception as exc:
        logger.exception("Multi-period backtest error")
        raise HTTPException(status_code=500, detail=str(exc))



# ── Activity Feed Endpoint ──────────────────────────────────────────────
@app.get("/api/bot/activity")
async def api_bot_activity(bot_id: int = None, limit: int = 80):
    """Return recent bot activity log entries."""
    from engine.state import global_state
    return {"activities": global_state.get_activities(bot_id, limit)}

# ── WebSocket ──────────────────────────────────────────────────────────────


# -- Data Availability Check -------------------------------------------------

@app.get("/api/data/availability")
async def api_data_availability(symbol: str = "XAUUSD"):
    """Check how much historical data MT5 has for each timeframe."""
    from engine.backtest import check_data_availability
    try:
        avail = check_data_availability(symbol)
        return JSONResponse(avail)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=500)


# -- Paper Trading Reset --------------------------------------------------

@app.post("/api/paper/reset")
async def api_paper_reset():
    "Reset paper trading engine to fresh state."
    from engine.paper import paper_engine
    paper_engine.reset()
    for bot_id in range(1, 6):
        global_state.bots[bot_id].total_pnl = 0.0
        global_state.bots[bot_id].win_count = 0
        global_state.bots[bot_id].loss_count = 0
        global_state.bots[bot_id].current_step = 1
        global_state.bots[bot_id].open_trades = 0
    return {"ok": True, "message": "Paper trading engine reset to fresh state."}


# -- Session Reset -----------------------------------------------------------

@app.post("/api/session/reset")
async def api_session_reset():
    """
    Archive ALL current trades in DB (both OPEN and CLOSED) by tagging them with a unique session_id,
    then reset all in-memory bot stats and start a fresh session ID.
    """
    import sqlite3, time as _time
    session_id = int(_time.time())
    db_path = str(Path(__file__).parent / "logs" / "trades.db")
    try:
        conn = sqlite3.connect(db_path)
        c = conn.cursor()
        try:
            c.execute("ALTER TABLE trades ADD COLUMN session_id INTEGER DEFAULT 0")
        except Exception:
            pass
        # Tag ALL trades (both OPEN and CLOSED) that currently belong to the unarchived session
        c.execute(
            "UPDATE trades SET session_id=? WHERE (session_id IS NULL OR session_id=0)",
            (session_id,)
        )
        tagged = c.rowcount
        conn.commit()
        conn.close()
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)

    # Set new active session ID in config
    global config
    with CONFIG_LOCK:
        config.setdefault("global", {})["active_session_id"] = session_id + 1
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(config, f, indent=2)
    from engine.core import set_active_session_id
    set_active_session_id(session_id + 1)

    # Reset in-memory stats for all bots
    for bot_id in range(1, 6):
        b = global_state.bots[bot_id]
        b.total_pnl = 0.0
        b.win_count = 0
        b.loss_count = 0
        b.current_step = 1
        b.circuit_breaker_hits = 0

    global_state.clear_activities()
    return {"ok": True, "session_id": session_id, "trades_archived": tagged,
            "message": f"Session reset. {tagged} trades archived with session ID {session_id}."}


@app.post("/api/session/purge")
async def api_session_purge():
    """Permanently delete all old archived trades from DB for a complete fresh start."""
    import sqlite3
    db_path = str(Path(__file__).parent / "logs" / "trades.db")
    try:
        conn = sqlite3.connect(db_path)
        c = conn.cursor()
        c.execute("DELETE FROM trades")
        deleted = c.rowcount
        conn.commit()
        conn.close()
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)

    for bot_id in range(1, 6):
        b = global_state.bots[bot_id]
        b.total_pnl = 0.0
        b.win_count = 0
        b.loss_count = 0
        b.current_step = 1
        b.circuit_breaker_hits = 0

    global_state.clear_activities()
    return {"ok": True, "deleted": deleted, "message": f"Purged {deleted} trades from database."}


# -- Session Report Download -------------------------------------------------

@app.get("/api/session/report")
async def api_session_report(session_id: int = 0, fmt: str = "csv"):
    """
    Generate and download a comprehensive, hyper-detailed session performance report.
    Includes global settings, per-bot strategy parameters, quantitative metrics, and full trade log.
    session_id=0  → current (unarchived) session.
    fmt=csv       → downloads a CSV file.
    """
    import sqlite3, csv, io, time as _time
    from fastapi.responses import StreamingResponse
    from engine.core import get_broker_time, calc_duration_str, get_trading_mode

    db_path = str(Path(__file__).parent / "logs" / "trades.db")
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    try:
        c.execute("ALTER TABLE trades ADD COLUMN session_id INTEGER DEFAULT 0")
        conn.commit()
    except Exception:
        pass

    if session_id == 0:
        c.execute("SELECT * FROM trades WHERE (session_id IS NULL OR session_id=0) ORDER BY id")
    else:
        c.execute("SELECT * FROM trades WHERE session_id=? ORDER BY id", (session_id,))
    rows = [dict(r) for r in c.fetchall()]
    conn.close()

    if not rows:
        return JSONResponse({"error": "No trades found for this session."}, status_code=404)

    output = io.StringIO()
    w = csv.writer(output)

    ts_label = get_broker_time().strftime("%Y-%m-%d %H:%M:%S Broker Server Time")
    sid_label = "Current Active Session" if session_id == 0 else str(session_id)
    trading_mode = get_trading_mode().upper()

    # ── SECTION 1: REPORT HEADER & GLOBAL CONFIGURATION ──────────────────────
    gcfg = config.get("global", {})
    w.writerow(["===================================================================================================="])
    w.writerow(["                                XAU/USD MULTI-BOT TRADING ENGINE REPORT                              "])
    w.writerow(["===================================================================================================="])
    w.writerow(["Generated At:", ts_label])
    w.writerow(["Session ID:", sid_label])
    w.writerow(["Execution Mode:", trading_mode])
    w.writerow(["Trading Symbol:", gcfg.get("symbol", "XAUUSD")])
    w.writerow(["Account Equity Cap ($):", gcfg.get("Account_Cap", 100)])
    w.writerow(["Global Spread Limit (Pips):", gcfg.get("Spread_Cap_Pips", 5)])
    w.writerow(["Enforce Trading Hours:", "YES" if gcfg.get("Time_Filter_Enable") else "NO (24/7 Unrestricted)"])
    w.writerow(["Trading Window (Broker Hours):", f"{gcfg.get('Start_Hour_UTC', 10)}:00 to {gcfg.get('End_Hour_UTC', 23)}:00 EET/UTC+3"])
    w.writerow(["Anti-Cannibalism Guard:", "ENABLED" if gcfg.get("anti_cannibalism_enable", True) else "DISABLED"])
    w.writerow(["Anti-Cannibalism Min Distance (Pts):", gcfg.get("anti_cannibalism_distance_pts", 3.0)])
    w.writerow(["Basket Target Profit Guard:", "ENABLED" if gcfg.get("basket_tp_enable", False) else "DISABLED"])
    w.writerow(["Basket Target Profit ($):", gcfg.get("basket_tp_target_usd", 15.0)])
    w.writerow(["Trailing Basket Profit Lock:", "ENABLED" if gcfg.get("basket_trail_enable", False) else "DISABLED"])
    w.writerow(["Trailing Lock Ratio (%):", gcfg.get("basket_trail_lock_pct", 70.0)])
    w.writerow(["Trailing Lock Distance ($):", gcfg.get("basket_trail_distance_usd", 5.0)])
    w.writerow([])

    # ── SECTION 2: PER-BOT STRATEGY SPECIFICATIONS & CONFIGURATION MATRIX ────
    BOT_INFO = {
        1: {
            "name": "Bot 1: Breakout Trend",
            "key": "bot1",
            "desc": "Donchian Structural Breakout (HH/LL envelope) with M15 ATR risk buffer, ADX trend filter, and M15 EMA Trend Gate."
        },
        2: {
            "name": "Bot 2: Capped Scalper",
            "key": "bot2",
            "desc": "High-frequency tick-velocity scalper. Detects sharp tick bursts exceeding threshold baseline."
        },
        3: {
            "name": "Bot 3: DOM Hybrid",
            "key": "bot3",
            "desc": "Level-2 DOM order book liquidity wall & bid/ask imbalance analyzer with tick-flow momentum fallback."
        },
        4: {
            "name": "Bot 4: Volatility Flow",
            "key": "bot4",
            "desc": "Multi-Timeframe M5/M15 trend alignment engine gated by M15 ATR volatility threshold."
        },
        5: {
            "name": "Bot 5: FVG Sweep",
            "key": "bot5",
            "desc": "H4 EMA-50 trend-gated M15 Fair Value Gap liquidity sweep with ATR-based SL buffer and dynamic trailing stop."
        }
    }

    w.writerow(["===================================================================================================="])
    w.writerow(["                             SECTION 2: BOT STRATEGY CONFIGURATION MATRIX                           "])
    w.writerow(["===================================================================================================="])
    w.writerow([
        "Bot ID", "Bot Name", "Enabled", "Base Stake ($)", "Target R:R", "Use Martingale",
        "Martingale Mult", "Max Recovery Steps", "Discrete Lots Enabled", "Discrete Lot Sequence",
        "Breakeven Enabled", "BE Trigger (RR)", "BE Buffer (Pips)", "Trailing Stop Enabled",
        "Trailing ATR Mult", "Partial TP Enabled", "Partial TP Trigger (RR)", "Partial TP Vol (%)",
        "Max Spread (Pips)", "Cooldown (Sec)", "Strategy Technical Parameters & Logic"
    ])

    for bot_id in range(1, 6):
        b_meta = BOT_INFO[bot_id]
        b_key  = b_meta["key"]
        b_cfg  = config.get(b_key, {})

        # Build technical params string
        tech_params = []
        if bot_id == 1:
            tech_params.append(f"BreakoutPeriod={b_cfg.get('Bot1_Breakout_Period', 10)}")
            tech_params.append(f"ATRPeriod={b_cfg.get('Bot1_ATR_Period', 14)}")
            tech_params.append(f"ADXFilter={'ON' if b_cfg.get('adx_filter_enable', True) else 'OFF'}")
            tech_params.append(f"ADXThresh={b_cfg.get('adx_threshold', 22.0)}")
            tech_params.append(f"MTFTrendGate={'ON' if b_cfg.get('mtf_trend_gate_enable', True) else 'OFF'}")
            tech_params.append(f"M15EMAPeriod={b_cfg.get('mtf_ema_period', 50)}")
        elif bot_id == 2:
            tech_params.append(f"TickVelocityThreshold={b_cfg.get('Bot2_Tick_Velocity_Threshold', 8)}")
        elif bot_id == 3:
            tech_params.append(f"ImbalanceRatio={b_cfg.get('Bot3_DOM_Imbalance_Ratio', 1.8)}")
            tech_params.append(f"DepthLevels={b_cfg.get('Bot3_Depth_Levels_Scanned', 5)}")
            tech_params.append(f"WallMinVolume={b_cfg.get('Bot3_Wall_Min_Volume', 120)}")
        elif bot_id == 4:
            tech_params.append(f"ATRFilterThresh={b_cfg.get('Bot4_ATR_Filter_Threshold', 1.8)}")
            tech_params.append(f"MaxEquityDrawdownPct={b_cfg.get('Bot4_Max_Equity_Drawdown_Pct', 20)}")
        elif bot_id == 5:
            tech_params.append(f"H4EMAPeriod={b_cfg.get('Bot5_H4_EMA_Period', 50)}")
            tech_params.append(f"ATRSLBuffer={b_cfg.get('Bot5_ATR_SL_Buffer', 0.5)}")

        w.writerow([
            bot_id,
            b_meta["name"],
            "YES" if b_cfg.get("enabled", True) else "NO",
            f"${b_cfg.get('base_stake', 5.0):.2f}",
            f"{b_cfg.get('target_rr', 2.0):.2f}",
            "YES" if b_cfg.get("use_martingale", True) else "NO",
            f"{b_cfg.get('martingale_multiplier', 1.2):.2f}",
            b_cfg.get("max_recovery_steps", 5),
            "YES" if b_cfg.get("use_discrete_lot_steps", True) else "NO",
            str(b_cfg.get("discrete_lot_sequence", [0.01, 0.02, 0.03, 0.05, 0.08])),
            "YES" if b_cfg.get("breakeven_enable", False) else "NO",
            f"{b_cfg.get('breakeven_trigger_rr', 1.0):.2f}",
            f"{b_cfg.get('breakeven_buffer_pips', 0.5):.2f}",
            "YES" if b_cfg.get("trailing_stop_enable", False) else "NO",
            f"{b_cfg.get('trailing_atr_multiplier', 1.5):.2f}",
            "YES" if b_cfg.get("partial_tp_enable", False) else "NO",
            f"{b_cfg.get('partial_tp_rr', 1.8):.2f}",
            f"{b_cfg.get('partial_tp_pct', 50):.1f}%",
            f"{b_cfg.get('max_spread_pips', 10):.1f}",
            f"{b_cfg.get('cooldown_seconds', 5)}s",
            " | ".join(tech_params)
        ])
    w.writerow([])

    # ── SECTION 3: OVERALL SESSION PERFORMANCE SUMMARY ──────────────────────
    closed = [r for r in rows if r["status"] not in ("OPEN", "ORPHAN")]
    open_trades = [r for r in rows if r["status"] == "OPEN"]
    wins   = [r for r in closed if r["status"] == "WIN" or (r.get("pnl") or 0) > 0]
    losses = [r for r in closed if r["status"] == "LOSS" or (r.get("pnl") or 0) < 0]
    total_pnl = sum(r["pnl"] or 0 for r in closed)
    gross_profit = sum(r["pnl"] for r in wins) if wins else 0.0
    gross_loss = abs(sum(r["pnl"] for r in losses)) if losses else 0.0
    profit_factor = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (round(gross_profit, 2) if gross_profit > 0 else 0.0)
    win_rate = round(len(wins) / len(closed) * 100, 1) if closed else 0.0
    avg_win = (gross_profit / len(wins)) if wins else 0.0
    avg_loss = (gross_loss / len(losses)) if losses else 0.0
    payoff_ratio = round(avg_win / avg_loss, 2) if avg_loss > 0 else 0.0
    expectancy = round((win_rate / 100.0 * avg_win) - ((1.0 - win_rate / 100.0) * avg_loss), 2) if closed else 0.0

    w.writerow(["===================================================================================================="])
    w.writerow(["                             SECTION 3: OVERALL SESSION PERFORMANCE METRICS                          "])
    w.writerow(["===================================================================================================="])
    w.writerow(["Total Logged Trades", len(rows)])
    w.writerow(["Closed Trades Analyzed", len(closed)])
    w.writerow(["Active Open Trades", len(open_trades)])
    w.writerow(["Winning Trades", len(wins)])
    w.writerow(["Losing Trades", len(losses)])
    w.writerow(["Session Win Rate", f"{win_rate}%"])
    w.writerow(["Total Net Realized P&L ($)", f"${total_pnl:.2f}"])
    w.writerow(["Gross Profit ($)", f"${gross_profit:.2f}"])
    w.writerow(["Gross Loss ($)", f"${gross_loss:.2f}"])
    w.writerow(["Profit Factor", profit_factor])
    w.writerow(["Average Win ($)", f"${avg_win:.2f}"])
    w.writerow(["Average Loss ($)", f"${avg_loss:.2f}"])
    w.writerow(["Payoff Ratio (Avg Win / Avg Loss)", payoff_ratio])
    w.writerow(["Trade Expectancy ($ per trade)", f"${expectancy:.2f}"])
    w.writerow([])

    # ── SECTION 4: PER-BOT PERFORMANCE ANALYSIS & ALGORITHMIC SUGGESTIONS ────
    w.writerow(["===================================================================================================="])
    w.writerow(["                       SECTION 4: PER-BOT STRATEGY BREAKDOWN & OPTIMIZATION SUGGESTIONS              "])
    w.writerow(["===================================================================================================="])

    for bot_id in range(1, 6):
        b_meta = BOT_INFO[bot_id]
        bot_trades = [r for r in closed if r["bot_id"] == bot_id]
        bot_wins   = [r for r in bot_trades if r["status"] == "WIN" or (r.get("pnl") or 0) > 0]
        bot_losses = [r for r in bot_trades if r["status"] == "LOSS" or (r.get("pnl") or 0) < 0]
        bot_pnl    = sum(r["pnl"] or 0 for r in bot_trades)
        bot_wr     = round(len(bot_wins) / len(bot_trades) * 100, 1) if bot_trades else 0.0
        bot_avg_w  = (sum(r["pnl"] or 0 for r in bot_wins) / len(bot_wins)) if bot_wins else 0.0
        bot_avg_l  = abs(sum(r["pnl"] or 0 for r in bot_losses) / len(bot_losses)) if bot_losses else 0.0

        best  = max(bot_trades, key=lambda r: r["pnl"] or 0) if bot_trades else None
        worst = min(bot_trades, key=lambda r: r["pnl"] or 0) if bot_trades else None

        # Granular Losing Streak Analytics
        streaks = []
        current_streak = 0
        streak_loss_pnl = 0.0
        for r in bot_trades:
            is_loss = (r["status"] == "LOSS" or (r.get("pnl") or 0.0) < 0.0)
            if is_loss:
                current_streak += 1
                streak_loss_pnl += (r["pnl"] or 0.0)
            else:
                if current_streak > 0:
                    streaks.append({"length": current_streak, "loss_pnl": streak_loss_pnl})
                current_streak = 0
                streak_loss_pnl = 0.0
        
        active_losing_streak = current_streak
        active_losing_streak_pnl = streak_loss_pnl
        if current_streak > 0:
            streaks.append({"length": current_streak, "loss_pnl": streak_loss_pnl})

        max_streak_len = max([s["length"] for s in streaks]) if streaks else 0
        max_streak_loss = min([s["loss_pnl"] for s in streaks]) if streaks else 0.0
        avg_streak_len = round(sum([s["length"] for s in streaks]) / len(streaks), 1) if streaks else 0.0
        
        freq = {}
        for s in streaks:
            length = s["length"]
            freq[length] = freq.get(length, 0) + 1
        freq_str = " | ".join([f"{k} Loss(es): {v}x" for k, v in sorted(freq.items())]) if freq else "None"

        suggestions = []
        if bot_trades:
            if bot_wr < 40.0:
                suggestions.append("Win rate below 40% — consider raising target_rr or turning ON ADX/MTF trend filters")
            if bot_wr > 65.0 and bot_avg_w < bot_avg_l:
                suggestions.append("High win rate but avg loss exceeds avg win — widen TP target or enable partial TP")
            if max_streak_len >= 3:
                suggestions.append(f"Encountered {max_streak_len} consecutive losses — review max_recovery_steps and lot sequence")
            if abs(max_streak_loss) > (gcfg.get("Account_Cap", 100) * 0.15):
                suggestions.append(f"Max streak loss (${abs(max_streak_loss):.2f}) exceeds 15% of Account Cap — consider lowering base stake")
            if not suggestions:
                suggestions.append("Bot strategy parameters are performing within optimal risk-reward bounds")
        else:
            suggestions.append("No closed trades recorded in this session for this bot")

        w.writerow([f"--- {b_meta['name']} ---"])
        w.writerow(["Strategy Logic:", b_meta["desc"]])
        w.writerow(["Closed Trades", len(bot_trades), "Wins", len(bot_wins), "Losses", len(bot_losses)])
        w.writerow(["Win Rate", f"{bot_wr}%", "Total Net Money Made (Realized P&L)", f"${bot_pnl:.2f}"])
        w.writerow(["Avg Win", f"${bot_avg_w:.2f}", "Avg Loss", f"${bot_avg_l:.2f}"])
        w.writerow(["Current Active Losing Streak", f"{active_losing_streak} trade(s) (Current Floating Loss: ${abs(active_losing_streak_pnl):.2f})"])
        w.writerow(["Max Losing Streak Encountered", f"{max_streak_len} consecutive losses"])
        w.writerow(["Total Loss in Max Losing Streak", f"${abs(max_streak_loss):.2f}"])
        w.writerow(["Average Losing Streak Length", f"{avg_streak_len} trade(s)"])
        w.writerow(["Streak Frequency Breakdown", freq_str])
        if best:
            w.writerow(["Best Trade", f"Trade #{best['id']} | {best['direction']} | Entry=${best['entry_price']} | P&L=+${best['pnl']:.2f}"])
        if worst:
            w.writerow(["Worst Trade", f"Trade #{worst['id']} | {worst['direction']} | Entry=${worst['entry_price']} | P&L=-${abs(worst['pnl']):.2f}"])
        w.writerow(["Algorithmic Optimization Suggestions:"])
        for s in suggestions:
            w.writerow(["", f"• {s}"])
        w.writerow([])

    # ── SECTION 5: MACHINE-READABLE FULL TRADE LOG ───────────────────────────
    w.writerow(["===================================================================================================="])
    w.writerow(["                             SECTION 5: MACHINE-READABLE FULL TRADE EXECUTION LOG                    "])
    w.writerow(["===================================================================================================="])
    w.writerow([
        "Trade ID", "Session ID", "Bot ID", "Bot Name", "Symbol", "Direction",
        "Volume (Lots)", "Recovery Step", "Entry Price", "Exit Price", "Stop Loss (SL)",
        "Take Profit (TP)", "Realized P&L ($)", "Balance After ($)", "Status",
        "Open Time (Broker)", "Close Time (Broker)", "Duration (Sec)", "Duration (Formatted)",
        "Close Reason / Notes"
    ])

    for r in rows:
        open_t = str(r.get("timestamp") or "")
        exit_t = str(r.get("exit_time") or "")
        close_lbl = exit_t if exit_t else ("🟢 LIVE" if r.get("status") == "OPEN" else "—")
        dur_lbl = calc_duration_str(open_t, exit_t)

        # Calculate exact duration in seconds for pandas/notebook analysis
        dur_secs = 0
        try:
            o_dt = datetime.strptime(open_t.replace("T", " ")[:19], "%Y-%m-%d %H:%M:%S")
            if exit_t and "LIVE" not in exit_t and exit_t != "—":
                c_dt = datetime.strptime(exit_t.replace("T", " ")[:19], "%Y-%m-%d %H:%M:%S")
            else:
                c_dt = get_broker_time().replace(tzinfo=None)
            dur_secs = max(0, int((c_dt - o_dt).total_seconds()))
        except Exception:
            dur_secs = 0

        bot_id = r.get("bot_id", 0)
        bot_name = BOT_INFO.get(bot_id, {}).get("name", f"Bot {bot_id}")
        reason_lbl = r.get("close_reason") or r.get("notes") or ""

        w.writerow([
            r["id"],
            r.get("session_id", session_id),
            bot_id,
            bot_name,
            r.get("symbol", "XAUUSD"),
            r.get("direction", ""),
            r.get("volume", 0.0),
            r.get("step_number") or r.get("step") or 1,
            r.get("entry_price") or "",
            r.get("exit_price") or "",
            r.get("sl") or "",
            r.get("tp") or "",
            r.get("pnl") or 0.0,
            r.get("balance_after") or 0.0,
            r.get("status", ""),
            open_t,
            close_lbl,
            dur_secs,
            dur_lbl,
            reason_lbl
        ])

    output.seek(0)
    filename = f"multi_bot_session_report_session_{session_id}_{int(_time.time())}.csv"
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'}
    )


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)


if __name__ == "__main__":
    uvicorn.run("main:app", host=config["server"]["host"],
                port=config["server"]["port"], reload=False, log_level="info")
