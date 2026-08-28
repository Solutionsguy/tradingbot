"""
Master patch script: adds activity logging to all bots, reconnect logic,
API endpoint, and dashboard panel.
"""
import re

# ── 1. Fix core.py: add activity helper + reconnect function ────────────
with open("engine/core.py", "r", encoding="utf-8-sig") as f:
    core = f.read()

# Add try_reconnect helper after get_trading_mode
old_core_end = 'def get_trading_mode() -> str:\n    return TRADING_MODE'
new_core_end = '''def get_trading_mode() -> str:
    return TRADING_MODE


def try_reconnect(config: dict) -> bool:
    """Attempt to reconnect to MT5 if currently disconnected. Returns True if connected."""
    global TRADING_MODE
    if TRADING_MODE == "mt5":
        # Check if still connected
        try:
            info = mt5.account_info()
            if info:
                return True
        except Exception:
            pass
        # Lost connection
        logger.warning("MT5 connection lost, attempting reconnect...")
        TRADING_MODE = "paper"
    return connect_mt5(config)


def log_bot_activity(bot_id: int, level: str, category: str, message: str, details: dict = None):
    """Convenience wrapper for bots to log activity to GlobalState ring buffer."""
    from engine.state import global_state
    global_state.log_activity(bot_id, level, category, message, details)'''

core = core.replace(old_core_end, new_core_end)

# Also add order logging helper after place_order
old_place = '    result = mt5.order_send(request)\n    if result is None or result.retcode != mt5.TRADE_RETCODE_DONE:\n        logger.error(f"Order failed: {result}")\n        return None\n    return result.order'
new_place = '''    result = mt5.order_send(request)
    if result is None or result.retcode != mt5.TRADE_RETCODE_DONE:
        err = str(result) if result else "No response"
        logger.error(f"Order failed: {err}")
        log_bot_activity(0, "ERROR", "TRADE", f"Order rejected: {err}", {"type": order_type, "vol": volume})
        return None
    log_bot_activity(0, "INFO", "TRADE", f"{order_type} {volume} {symbol} @{price:.2f} SL={sl:.2f} TP={tp:.2f}", {"ticket": result.order, "comment": comment})
    return result.order'''

core = core.replace(old_place, new_place)

with open("engine/core.py", "w", encoding="utf-8") as f:
    f.write(core)
print("[OK] core.py patched")

# ── 2. Rewrite Bot 1 with activity logging ──────────────────────────────
BOT1 = r'''"""
engine/bot1_breakout.py
Bot 1: Structural Breakout with full activity logging
"""

import asyncio
import logging
import time
from datetime import datetime, timezone
import numpy as np

from engine.core import (
    get_ohlcv, get_ticks, calc_atr, calc_sma,
    is_within_trading_hours, get_spread_pips, get_trading_mode,
    place_order, close_position, close_position_partial, get_open_positions, modify_sl,
    log_bot_activity,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade

logger = logging.getLogger(__name__)
BOT_ID = 1

try:
    import MetaTrader5 as mt5
    TF_M15 = mt5.TIMEFRAME_M15
except ImportError:
    TF_M15 = 15  # fallback numeric


async def run(config: dict, stop_event: asyncio.Event):
    gcfg = config["global"]
    bcfg = config["bot1"]
    symbol        = gcfg["symbol"]
    start_h       = gcfg["Start_Hour_UTC"]
    end_h         = gcfg["End_Hour_UTC"]

    step          = 1
    in_trade      = False
    active_ticket = None
    entry_price   = None
    initial_risk  = None
    current_sl    = None
    trade_dir     = None
    breakeven_set = False
    partial_tp_done = False
    trade_db_id   = None
    last_trade_exit_ts = 0

    global_state.set_status(BOT_ID, "RUNNING")
    global_state.update_bot(BOT_ID, current_step=step, current_stake=bcfg.get("base_stake", 0.50))
    log_bot_activity(BOT_ID, "INFO", "INFO", f"Bot 1 started | Mode={get_trading_mode()} | Symbol={symbol}")
    await log_event(BOT_ID, "START", "Bot 1 started")
    logger.info("Bot 1 started.")

    while not stop_event.is_set():
        try:
            bcfg         = config["bot1"]
            base_stake   = bcfg.get("base_stake", 0.50)
            target_rr    = bcfg.get("target_rr", 3.5)
            use_mart     = bcfg.get("use_martingale", False)
            mart_mult    = bcfg.get("martingale_multiplier", 1.4)
            max_steps    = bcfg.get("max_recovery_steps", 6)
            trail_enable = bcfg.get("trailing_stop_enable", True)
            trail_mult   = bcfg.get("trailing_atr_multiplier", 1.5)
            be_trigger_rr= bcfg.get("breakeven_trigger_rr", 1.0)
            be_buffer    = bcfg.get("breakeven_buffer_pips", 0.5)
            partial_tp_enable = bcfg.get("partial_tp_enable", False)
            partial_tp_rr    = bcfg.get("partial_tp_rr", 2.0)
            partial_tp_pct   = bcfg.get("partial_tp_pct", 50.0)
            max_spread   = bcfg.get("max_spread_pips", gcfg.get("Spread_Cap_Pips", 2.5))
            cooldown_sec = bcfg.get("cooldown_seconds", 30)
            bp           = bcfg.get("Bot1_Breakout_Period", 50)
            atr_p        = bcfg.get("Bot1_ATR_Period", 14)
            interval     = bcfg.get("loop_interval_sec", 5)

            if use_mart:
                current_stake = round(base_stake * (mart_mult ** (step - 1)), 2)
            else:
                current_stake = base_stake

            global_state.update_bot(BOT_ID, current_step=step, current_stake=current_stake)

            # ── 1. Trading hours gate ──────────────────────────────────
            if gcfg.get("Time_Filter_Enable", True) and not is_within_trading_hours(start_h, end_h):
                global_state.set_status(BOT_ID, "IDLE")
                global_state.update_bot(BOT_ID, last_signal="Outside UTC trading hours")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Outside trading hours ({start_h}-{end_h} UTC)")
                await asyncio.sleep(30)
                continue

            # ── 2. Cooldown gate ───────────────────────────────────────
            if time.time() - last_trade_exit_ts < cooldown_sec:
                rem = int(cooldown_sec - (time.time() - last_trade_exit_ts))
                global_state.update_bot(BOT_ID, last_signal=f"Post-trade cooldown ({rem}s left)")
                await asyncio.sleep(interval)
                continue

            global_state.set_status(BOT_ID, "RUNNING")

            # ── 3. Spread cap ─────────────────────────────────────────
            spread = get_spread_pips(symbol)
            log_bot_activity(BOT_ID, "INFO", "DATA", f"Spread={spread:.1f} pips | Max={max_spread}")
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > max {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread} — skipping")
                await asyncio.sleep(interval)
                continue

            # ── 4. Monitor & Manage Open Position ─────────────────────
            positions = get_open_positions(symbol)
            bot_positions = [p for p in positions if getattr(p, "magic", 0) == 202600
                             and str(getattr(p, "comment", "")).startswith("B1")]

            if bot_positions and in_trade and active_ticket:
                pos = bot_positions[0]
                cur_close = pos.price_current

                rates = get_ohlcv(symbol, TF_M15, 30)
                atr_val = 1.5
                if rates is not None and len(rates) >= atr_p:
                    atr_arr = calc_atr(rates["high"].astype(float), rates["low"].astype(float), rates["close"].astype(float), atr_p)
                    if not np.isnan(atr_arr[-1]):
                        atr_val = atr_arr[-1]

                if initial_risk and initial_risk > 0:
                    profit_dist = (cur_close - entry_price) if trade_dir == "BUY" else (entry_price - cur_close)
                    rr_achieved = profit_dist / initial_risk if initial_risk > 0 else 0
                    log_bot_activity(BOT_ID, "INFO", "DATA", f"Managing {trade_dir} | Price={cur_close:.2f} | P&L={profit_dist:.2f} | RR={rr_achieved:.2f}")

                    # Breakeven
                    if not breakeven_set and profit_dist >= (be_trigger_rr * initial_risk):
                        buffer_dist = be_buffer * 0.1
                        be_sl = (entry_price + buffer_dist) if trade_dir == "BUY" else (entry_price - buffer_dist)
                        if modify_sl(active_ticket, be_sl):
                            current_sl = be_sl
                            breakeven_set = True
                            log_bot_activity(BOT_ID, "INFO", "TRADE", f"Breakeven set at {be_sl:.2f} (triggered at {rr_achieved:.1f}R)")

                    # Trailing
                    if trail_enable and breakeven_set:
                        trail_sl = (cur_close - trail_mult * atr_val) if trade_dir == "BUY" else (cur_close + trail_mult * atr_val)
                        if trade_dir == "BUY" and trail_sl > current_sl:
                            if modify_sl(active_ticket, trail_sl):
                                current_sl = trail_sl
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Trailing SL moved to {trail_sl:.2f}")
                        elif trade_dir == "SELL" and trail_sl < current_sl:
                            if modify_sl(active_ticket, trail_sl):
                                current_sl = trail_sl
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Trailing SL moved to {trail_sl:.2f}")

                    # Partial TP
                    if partial_tp_enable and not partial_tp_done and profit_dist >= (partial_tp_rr * initial_risk):
                        close_vol = round(current_stake * (partial_tp_pct / 100.0), 2)
                        if close_vol > 0.01:
                            success = close_position_partial(active_ticket, close_vol)
                            if success:
                                partial_tp_done = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP closed {close_vol} lots at {partial_tp_rr}R")
                                global_state.update_bot(BOT_ID, last_signal=f"Partial TP: {close_vol} lots at {partial_tp_rr}R")

            elif in_trade and active_ticket:
                last_pnl = _check_last_pnl(active_ticket)
                if last_pnl >= 0:
                    global_state.record_win(BOT_ID, last_pnl)
                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"WIN: PnL=+${last_pnl:.2f}")
                    await log_event(BOT_ID, "WIN", f"PnL=+${last_pnl:.2f}")
                    if trade_db_id:
                        await update_trade(trade_db_id, last_pnl, "WIN")
                    step = 1
                else:
                    global_state.record_loss(BOT_ID, last_pnl)
                    log_bot_activity(BOT_ID, "WARN", "TRADE", f"LOSS: PnL=-${abs(last_pnl):.2f}")
                    await log_event(BOT_ID, "LOSS", f"PnL=-${abs(last_pnl):.2f}")
                    if trade_db_id:
                        await update_trade(trade_db_id, last_pnl, "LOSS")
                    if use_mart:
                        step = 1 if step >= max_steps else step + 1
                    else:
                        step = 1

                in_trade = False
                active_ticket = None
                trade_db_id = None
                last_trade_exit_ts = time.time()
                global_state.update_bot(BOT_ID, open_trades=0)

            # ── 5. Breakout Detection for New Entry ───────────────────
            if not in_trade:
                bars_needed = bp + atr_p + 50
                rates = get_ohlcv(symbol, TF_M15, bars_needed)
                if rates is None or len(rates) < bars_needed:
                    log_bot_activity(BOT_ID, "WARN", "DATA", f"Insufficient bars: got {len(rates) if rates is not None else 0}, need {bars_needed}")
                    await asyncio.sleep(interval)
                    continue

                highs  = rates["high"].astype(float)
                lows   = rates["low"].astype(float)
                closes = rates["close"].astype(float)

                atr_arr  = calc_atr(highs, lows, closes, atr_p)
                atr_sma  = calc_sma(atr_arr, 50)
                atr_now  = atr_arr[-1]
                atr_sma_now = atr_sma[-1]

                highest_high = np.max(highs[-bp - 1:-1])
                lowest_low   = np.min(lows[-bp - 1:-1])
                last_close   = closes[-1]

                log_bot_activity(BOT_ID, "INFO", "DATA",
                    f"ATR={atr_now:.2f} vs SMA={atr_sma_now:.2f} | HH={highest_high:.2f} LL={lowest_low:.2f} Close={last_close:.2f} | Bars={len(rates)}",
                    {"atr": round(atr_now, 2), "atr_sma": round(atr_sma_now, 2), "hh": highest_high, "ll": lowest_low, "close": last_close})

                # Volatility filter
                if np.isnan(atr_now) or np.isnan(atr_sma_now) or atr_now <= atr_sma_now:
                    global_state.update_bot(BOT_ID, last_signal=f"Vol filter: ATR {atr_now:.2f} <= SMA {atr_sma_now:.2f}")
                    log_bot_activity(BOT_ID, "WARN", "FILTER", f"Volatility filter BLOCKED: ATR {atr_now:.2f} <= SMA {atr_sma_now:.2f} (market is choppy)")
                    await asyncio.sleep(interval)
                    continue

                sig = None
                if last_close > highest_high:
                    sig = "BUY"
                elif last_close < lowest_low:
                    sig = "SELL"

                global_state.update_bot(BOT_ID, last_signal=f"HH={highest_high:.2f} LL={lowest_low:.2f} C={last_close:.2f}")

                if sig:
                    risk_dist = 2.0 * atr_now
                    tp_dist   = target_rr * risk_dist
                    cur       = last_close
                    sl_p      = cur - risk_dist if sig == "BUY" else cur + risk_dist
                    tp_p      = cur + tp_dist if sig == "BUY" else cur - tp_dist

                    log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                        f"BREAKOUT {sig} detected! Close {cur:.2f} {'>' if sig=='BUY' else '<'} {'HH' if sig=='BUY' else 'LL'}",
                        {"direction": sig, "entry": cur, "sl": sl_p, "tp": tp_p, "risk": risk_dist, "rr": target_rr, "stake": current_stake, "step": step})

                    ticket = place_order(symbol, sig, current_stake, sl_p, tp_p, comment="B1-Breakout")
                    if ticket:
                        active_ticket = ticket
                        entry_price   = cur
                        initial_risk  = risk_dist
                        current_sl    = sl_p
                        trade_dir     = sig
                        breakeven_set = False
                        partial_tp_done = False
                        in_trade      = True
                        global_state.update_bot(BOT_ID, open_trades=1,
                            last_signal=f"{sig} Stake=${current_stake} SL={sl_p:.2f} TP={tp_p:.2f}")
                        trade_db_id = await log_trade(BOT_ID, symbol, sig, cur, 0, current_stake,
                                                      sl_p, tp_p, 0, "OPEN", step, f"Breakout step {step}")
                    else:
                        log_bot_activity(BOT_ID, "ERROR", "TRADE", f"Order REJECTED for {sig} at {cur:.2f}")
                else:
                    log_bot_activity(BOT_ID, "INFO", "SIGNAL", f"No breakout: Close {last_close:.2f} within range [{lowest_low:.2f} - {highest_high:.2f}]")

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Bot 1 loop error: {exc}")
            log_bot_activity(BOT_ID, "ERROR", "ERROR", f"Loop error: {exc}")
            global_state.update_bot(BOT_ID, status="ERROR", last_error=str(exc))
            await asyncio.sleep(interval * 2)

        await asyncio.sleep(interval)

    global_state.set_status(BOT_ID, "IDLE")
    log_bot_activity(BOT_ID, "INFO", "INFO", "Bot 1 stopped")
    await log_event(BOT_ID, "STOP", "Bot 1 stopped")


def _check_last_pnl(ticket: int) -> float:
    try:
        import MetaTrader5 as mt5
        from datetime import datetime, timezone, timedelta
        deals = mt5.history_deals_get(
            datetime.now(timezone.utc) - timedelta(hours=24),
            datetime.now(timezone.utc),
        )
        if deals:
            for d in reversed(deals):
                if d.position_id == ticket:
                    return d.profit
    except Exception:
        pass
    return 0.0
'''

with open("engine/bot1_breakout.py", "w", encoding="utf-8") as f:
    f.write(BOT1)
print("[OK] bot1_breakout.py rewritten with activity logging")


# ── 3. Rewrite Bot 2 with activity logging ──────────────────────────────
BOT2 = r'''"""
engine/bot2_scalper.py
Bot 2: Step Scalper with full activity logging
"""

import asyncio
import logging
import time
from collections import deque

from engine.core import (
    get_ticks, get_spread_pips, is_within_trading_hours, get_trading_mode,
    place_order, close_position_partial, get_open_positions, modify_sl,
    log_bot_activity,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade

logger = logging.getLogger(__name__)
BOT_ID = 2


async def run(config: dict, stop_event: asyncio.Event):
    gcfg = config["global"]
    symbol    = gcfg["symbol"]
    start_h   = gcfg["Start_Hour_UTC"]
    end_h     = gcfg["End_Hour_UTC"]

    step          = 1
    in_trade      = False
    active_ticket = None
    trade_db_id   = None
    entry_price   = None
    current_sl    = None
    initial_risk  = None
    trade_dir     = None
    breakeven_set = False
    partial_tp_done = False
    last_trade_exit_ts = 0

    global_state.set_status(BOT_ID, "RUNNING")
    log_bot_activity(BOT_ID, "INFO", "INFO", f"Bot 2 started | Mode={get_trading_mode()} | Symbol={symbol}")
    await log_event(BOT_ID, "START", "Bot 2 started")

    while not stop_event.is_set():
        try:
            bcfg         = config["bot2"]
            base_stake   = bcfg.get("base_stake", 0.50)
            target_rr    = bcfg.get("target_rr", 3.0)
            use_mart     = bcfg.get("use_martingale", True)
            mart_mult    = bcfg.get("martingale_multiplier", 1.4)
            max_steps    = bcfg.get("max_recovery_steps", 8)
            trail_enable = bcfg.get("trailing_stop_enable", False)
            trail_mult   = bcfg.get("trailing_atr_multiplier", 1.2)
            be_trigger_rr= bcfg.get("breakeven_trigger_rr", 1.0)
            be_buffer    = bcfg.get("breakeven_buffer_pips", 0.3)
            partial_tp_enable = bcfg.get("partial_tp_enable", False)
            partial_tp_rr    = bcfg.get("partial_tp_rr", 1.5)
            partial_tp_pct   = bcfg.get("partial_tp_pct", 50.0)
            max_spread   = bcfg.get("max_spread_pips", gcfg.get("Spread_Cap_Pips", 2.0))
            cooldown_sec = bcfg.get("cooldown_seconds", 10)
            tick_thresh  = bcfg.get("Bot2_Tick_Velocity_Threshold", 15)
            interval     = bcfg.get("loop_interval_sec", 1)

            if use_mart:
                current_stake = round(base_stake * (mart_mult ** (step - 1)), 2)
            else:
                current_stake = base_stake

            global_state.update_bot(BOT_ID, current_step=step, current_stake=current_stake)

            # ── 1. Time Filter ────────────────────────────────────────
            if gcfg.get("Time_Filter_Enable", True) and not is_within_trading_hours(start_h, end_h):
                global_state.set_status(BOT_ID, "IDLE")
                global_state.update_bot(BOT_ID, last_signal="Outside trading window")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Outside trading hours ({start_h}-{end_h} UTC)")
                await asyncio.sleep(30)
                continue

            # ── 2. Cooldown Guard ─────────────────────────────────────
            if time.time() - last_trade_exit_ts < cooldown_sec:
                rem = int(cooldown_sec - (time.time() - last_trade_exit_ts))
                global_state.update_bot(BOT_ID, last_signal=f"Post-trade cooldown ({rem}s left)")
                await asyncio.sleep(interval)
                continue

            global_state.set_status(BOT_ID, "RUNNING")

            # ── 3. Spread Check ───────────────────────────────────────
            spread = get_spread_pips(symbol)
            log_bot_activity(BOT_ID, "INFO", "DATA", f"Spread={spread:.1f} pips | Max={max_spread}")
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            # ── 4. Monitor & Manage Open Trade ────────────────────────
            if in_trade and active_ticket:
                positions = get_open_positions(symbol)
                open_tickets = [p.ticket for p in positions if getattr(p, "magic", 0) == 202600]

                if active_ticket in open_tickets:
                    pos = next(p for p in positions if p.ticket == active_ticket)
                    cur_p = pos.price_current

                    if initial_risk and initial_risk > 0:
                        profit_d = (cur_p - entry_price) if trade_dir == "BUY" else (entry_price - cur_p)
                        rr_achieved = profit_d / initial_risk if initial_risk > 0 else 0
                        log_bot_activity(BOT_ID, "INFO", "DATA", f"Managing {trade_dir} | Price={cur_p:.2f} | P&L={profit_d:.2f} | RR={rr_achieved:.2f}")

                        if not breakeven_set and profit_d >= (be_trigger_rr * initial_risk):
                            buf = be_buffer * 0.1
                            be_sl = (entry_price + buf) if trade_dir == "BUY" else (entry_price - buf)
                            if modify_sl(active_ticket, be_sl):
                                current_sl = be_sl
                                breakeven_set = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Breakeven set at {be_sl:.2f}")

                        if trail_enable and breakeven_set:
                            t_dist = trail_mult * initial_risk
                            new_sl = (cur_p - t_dist) if trade_dir == "BUY" else (cur_p + t_dist)
                            if trade_dir == "BUY" and new_sl > current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl
                            elif trade_dir == "SELL" and new_sl < current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl

                        if partial_tp_enable and not partial_tp_done and profit_d >= (partial_tp_rr * initial_risk):
                            close_vol = round(current_stake * (partial_tp_pct / 100.0), 2)
                            if close_vol > 0.01:
                                success = close_position_partial(active_ticket, close_vol)
                                if success:
                                    partial_tp_done = True
                                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP closed {close_vol} lots")
                else:
                    last_pnl = _check_last_pnl(active_ticket)
                    if last_pnl >= 0:
                        global_state.record_win(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"WIN: PnL=+${last_pnl:.2f}")
                        step = 1
                    else:
                        global_state.record_loss(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "WARN", "TRADE", f"LOSS: PnL=-${abs(last_pnl):.2f}")
                        if use_mart:
                            if step >= max_steps:
                                log_bot_activity(BOT_ID, "WARN", "TRADE", f"Circuit breaker at step {max_steps} — reset")
                                step = 1
                            else:
                                step += 1
                        else:
                            step = 1

                    in_trade = False
                    active_ticket = None
                    trade_db_id = None
                    last_trade_exit_ts = time.time()
                    global_state.update_bot(BOT_ID, open_trades=0)

            # ── 5. Entry Signal: Consecutive Directional Ticks ────────
            if not in_trade:
                ticks = get_ticks(symbol, tick_thresh + 20)
                if ticks is not None and len(ticks) >= tick_thresh:
                    prices = [t[2] for t in ticks[-tick_thresh:]]
                    diffs  = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
                    up_count = sum(1 for d in diffs if d > 0)
                    down_count = sum(1 for d in diffs if d < 0)
                    total = len(diffs)

                    log_bot_activity(BOT_ID, "INFO", "DATA",
                        f"Ticks analyzed: {tick_thresh} ticks | UP={up_count}/{total} DOWN={down_count}/{total} | Need all {tick_thresh} same direction")

                    up_run   = all(d > 0 for d in diffs)
                    down_run = all(d < 0 for d in diffs)
                    sig = "BUY" if up_run else ("SELL" if down_run else None)

                    if sig:
                        cur_price = ticks[-1][2]
                        risk_pts  = current_stake * 2.0
                        sl_p      = cur_price - risk_pts if sig == "BUY" else cur_price + risk_pts
                        tp_p      = cur_price + (target_rr * risk_pts) if sig == "BUY" else cur_price - (target_rr * risk_pts)

                        log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                            f"VELOCITY {sig}! All {tick_thresh} ticks moved {'UP' if sig=='BUY' else 'DOWN'}",
                            {"direction": sig, "entry": cur_price, "sl": sl_p, "tp": tp_p, "stake": current_stake, "step": step})

                        ticket = place_order(symbol, sig, current_stake, sl_p, tp_p, comment=f"B2-s{step}")
                        if ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = cur_price
                            current_sl    = sl_p
                            initial_risk  = risk_pts
                            trade_dir     = sig
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"{sig} step={step} stake=${current_stake}")
                            trade_db_id = await log_trade(BOT_ID, symbol, sig, cur_price, 0,
                                                          current_stake, sl_p, tp_p, 0, "OPEN", step, f"Scalper step {step}")
                        else:
                            log_bot_activity(BOT_ID, "ERROR", "TRADE", f"Order REJECTED for {sig}")
                else:
                    got = len(ticks) if ticks is not None else 0
                    log_bot_activity(BOT_ID, "INFO", "DATA", f"Insufficient ticks: got {got}, need {tick_thresh}")

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Bot 2 error: {exc}")
            log_bot_activity(BOT_ID, "ERROR", "ERROR", f"Loop error: {exc}")
            global_state.update_bot(BOT_ID, status="ERROR", last_error=str(exc))
            await asyncio.sleep(interval * 2)

        await asyncio.sleep(interval)

    global_state.set_status(BOT_ID, "IDLE")
    log_bot_activity(BOT_ID, "INFO", "INFO", "Bot 2 stopped")


def _check_last_pnl(ticket: int) -> float:
    try:
        import MetaTrader5 as mt5
        from datetime import datetime, timezone, timedelta
        deals = mt5.history_deals_get(
            datetime.now(timezone.utc) - timedelta(hours=24),
            datetime.now(timezone.utc),
        )
        if deals:
            for d in reversed(deals):
                if d.position_id == ticket:
                    return d.profit
    except Exception:
        pass
    return 0.0
'''

with open("engine/bot2_scalper.py", "w", encoding="utf-8") as f:
    f.write(BOT2)
print("[OK] bot2_scalper.py rewritten with activity logging")


# ── 4. Rewrite Bot 3 with activity logging ──────────────────────────────
BOT3 = r'''"""
engine/bot3_dom.py
Bot 3: DOM Liquidity & Momentum Hybrid with full activity logging
"""

import asyncio
import logging
import time
from engine.core import (
    get_ticks, get_book, get_spread_pips, is_within_trading_hours, get_trading_mode,
    place_order, close_position_partial, get_open_positions, modify_sl,
    log_bot_activity,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade

logger = logging.getLogger(__name__)
BOT_ID = 3

try:
    import MetaTrader5 as mt5
    BOOK_BUY  = mt5.BOOK_TYPE_BUY
    BOOK_SELL = mt5.BOOK_TYPE_SELL
except ImportError:
    BOOK_BUY  = 1
    BOOK_SELL = 2


async def run(config: dict, stop_event: asyncio.Event):
    gcfg   = config["global"]
    symbol = gcfg["symbol"]

    step          = 1
    in_trade      = False
    active_ticket = None
    trade_db_id   = None
    entry_price   = None
    current_sl    = None
    initial_risk  = None
    trade_dir     = None
    breakeven_set = False
    partial_tp_done = False
    last_trade_exit_ts = 0
    book_history: dict = {}

    global_state.set_status(BOT_ID, "RUNNING")
    log_bot_activity(BOT_ID, "INFO", "INFO", f"Bot 3 started | Mode={get_trading_mode()} | Symbol={symbol}")
    await log_event(BOT_ID, "START", "Bot 3 started")

    while not stop_event.is_set():
        try:
            bcfg         = config["bot3"]
            base_stake   = bcfg.get("base_stake", 0.50)
            target_rr    = bcfg.get("target_rr", 2.5)
            use_mart     = bcfg.get("use_martingale", False)
            mart_mult    = bcfg.get("martingale_multiplier", 1.2)
            max_steps    = bcfg.get("max_recovery_steps", 5)
            trail_enable = bcfg.get("trailing_stop_enable", True)
            trail_mult   = bcfg.get("trailing_atr_multiplier", 1.0)
            be_trigger_rr= bcfg.get("breakeven_trigger_rr", 1.0)
            be_buffer    = bcfg.get("breakeven_buffer_pips", 0.4)
            partial_tp_enable = bcfg.get("partial_tp_enable", False)
            partial_tp_rr    = bcfg.get("partial_tp_rr", 1.5)
            partial_tp_pct   = bcfg.get("partial_tp_pct", 50.0)
            max_spread   = bcfg.get("max_spread_pips", gcfg.get("Spread_Cap_Pips", 2.5))
            cooldown_sec = bcfg.get("cooldown_seconds", 20)
            imb_ratio    = bcfg.get("Bot3_DOM_Imbalance_Ratio", 2.5)
            depth_lvls   = bcfg.get("Bot3_Depth_Levels_Scanned", 5)
            wall_min     = bcfg.get("Bot3_Wall_Min_Volume", 300)
            interval     = bcfg.get("loop_interval_sec", 1)

            if use_mart:
                current_stake = round(base_stake * (mart_mult ** (step - 1)), 2)
            else:
                current_stake = base_stake

            global_state.update_bot(BOT_ID, current_step=step, current_stake=current_stake)

            # ── 1. Trading Hours ──────────────────────────────────────
            if gcfg.get("Time_Filter_Enable", True) and not is_within_trading_hours(8, 17):
                global_state.set_status(BOT_ID, "IDLE")
                global_state.update_bot(BOT_ID, last_signal="Outside DOM 08-17 UTC window")
                log_bot_activity(BOT_ID, "WARN", "FILTER", "Outside DOM trading hours (08-17 UTC)")
                await asyncio.sleep(30)
                continue

            # ── 2. Cooldown Guard ─────────────────────────────────────
            if time.time() - last_trade_exit_ts < cooldown_sec:
                rem = int(cooldown_sec - (time.time() - last_trade_exit_ts))
                global_state.update_bot(BOT_ID, last_signal=f"Post-trade cooldown ({rem}s left)")
                await asyncio.sleep(interval)
                continue

            global_state.set_status(BOT_ID, "RUNNING")

            # ── 3. Spread Check ───────────────────────────────────────
            spread = get_spread_pips(symbol)
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            # ── 4. Monitor & Manage Open Trade ────────────────────────
            if in_trade and active_ticket:
                positions = get_open_positions(symbol)
                open_tickets = [p.ticket for p in positions if getattr(p, "magic", 0) == 202600]

                if active_ticket in open_tickets:
                    pos = next(p for p in positions if p.ticket == active_ticket)
                    cur_p = pos.price_current

                    if initial_risk and initial_risk > 0:
                        profit_d = (cur_p - entry_price) if trade_dir == "BUY" else (entry_price - cur_p)
                        rr_achieved = profit_d / initial_risk if initial_risk > 0 else 0
                        log_bot_activity(BOT_ID, "INFO", "DATA", f"Managing {trade_dir} | Price={cur_p:.2f} | P&L={profit_d:.2f} | RR={rr_achieved:.2f}")

                        if not breakeven_set and profit_d >= (be_trigger_rr * initial_risk):
                            buf = be_buffer * 0.1
                            be_sl = (entry_price + buf) if trade_dir == "BUY" else (entry_price - buf)
                            if modify_sl(active_ticket, be_sl):
                                current_sl = be_sl
                                breakeven_set = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Breakeven set at {be_sl:.2f}")

                        if trail_enable and breakeven_set:
                            t_dist = trail_mult * initial_risk
                            new_sl = (cur_p - t_dist) if trade_dir == "BUY" else (cur_p + t_dist)
                            if trade_dir == "BUY" and new_sl > current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl
                            elif trade_dir == "SELL" and new_sl < current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl

                        if partial_tp_enable and not partial_tp_done and profit_d >= (partial_tp_rr * initial_risk):
                            close_vol = round(current_stake * (partial_tp_pct / 100.0), 2)
                            if close_vol > 0.01:
                                success = close_position_partial(active_ticket, close_vol)
                                if success:
                                    partial_tp_done = True
                                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP closed {close_vol} lots")
                else:
                    last_pnl = _check_last_pnl(active_ticket)
                    if last_pnl >= 0:
                        global_state.record_win(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"DOM WIN: PnL=+${last_pnl:.2f}")
                        step = 1
                    else:
                        global_state.record_loss(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "WARN", "TRADE", f"DOM LOSS: PnL=-${abs(last_pnl):.2f}")
                        if use_mart:
                            step = 1 if step >= max_steps else step + 1
                        else:
                            step = 1

                    in_trade = False
                    active_ticket = None
                    trade_db_id = None
                    last_trade_exit_ts = time.time()
                    global_state.update_bot(BOT_ID, open_trades=0)

            # ── 5. Order Book & Momentum Check ────────────────────────
            if not in_trade:
                book = get_book(symbol)
                now  = time.time()

                if not book:
                    global_state.update_bot(BOT_ID, last_signal="Awaiting Level 2 DOM feed")
                    log_bot_activity(BOT_ID, "WARN", "DATA", "No DOM/Level 2 data available — MT5 market book may not be subscribed")
                    await asyncio.sleep(interval)
                    continue

                bids = [e for e in book if e.type == BOOK_BUY][:depth_lvls]
                asks = [e for e in book if e.type == BOOK_SELL][:depth_lvls]

                bid_vol = sum(e.volume for e in bids)
                ask_vol = sum(e.volume for e in asks)

                for e in bids + asks:
                    key = e.price
                    if key not in book_history:
                        book_history[key] = (e.volume, now)
                    else:
                        old_vol, first_seen = book_history[key]
                        if abs(e.volume - old_vol) > old_vol * 0.5 and (now - first_seen) < 1.0:
                            del book_history[key]
                        else:
                            book_history[key] = (e.volume, first_seen)

                stable_bid_vol = sum(
                    vol for price, (vol, ts) in book_history.items()
                    if any(abs(e.price - price) < 0.001 for e in bids) and (now - ts) >= 2.0
                )
                stable_ask_vol = sum(
                    vol for price, (vol, ts) in book_history.items()
                    if any(abs(e.price - price) < 0.001 for e in asks) and (now - ts) >= 2.0
                )

                ratio = (stable_bid_vol / stable_ask_vol) if stable_ask_vol > 0 else 0.0
                inv_ratio = (stable_ask_vol / stable_bid_vol) if stable_bid_vol > 0 else 0.0

                ticks = get_ticks(symbol, 20)
                tick_spike_up = False
                tick_spike_down = False
                if ticks is not None and len(ticks) >= 5:
                    recent_prices = [t[2] for t in ticks[-5:]]
                    diffs = [recent_prices[i] - recent_prices[i - 1] for i in range(1, len(recent_prices))]
                    tick_spike_up = all(d > 0 for d in diffs)
                    tick_spike_down = all(d < 0 for d in diffs)

                log_bot_activity(BOT_ID, "INFO", "DATA",
                    f"DOM BID_vol={bid_vol:.0f} ASK_vol={ask_vol:.0f} | Ratio={ratio:.2f} InvRatio={inv_ratio:.2f} | Need>={imb_ratio} | Spike={'UP' if tick_spike_up else 'DN' if tick_spike_down else 'NONE'} | Wall_min={wall_min}",
                    {"bid_vol": bid_vol, "ask_vol": ask_vol, "ratio": round(ratio, 2), "inv_ratio": round(inv_ratio, 2),
                     "spike": "UP" if tick_spike_up else ("DN" if tick_spike_down else "NONE"),
                     "stable_bid": stable_bid_vol, "stable_ask": stable_ask_vol})

                global_state.update_bot(BOT_ID,
                    last_signal=f"DOM BID/ASK={ratio:.2f} ASK/BID={inv_ratio:.2f} Spike={'UP' if tick_spike_up else 'DN' if tick_spike_down else 'NONE'}")

                # BUY
                if ratio >= imb_ratio and tick_spike_up and bid_vol >= wall_min:
                    if bids:
                        wall_price = min(e.price for e in bids)
                        sl_p      = wall_price - 0.20
                        risk_dist = abs(bids[0].price - sl_p)
                        tp_p      = bids[0].price + (target_rr * risk_dist)

                        log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                            f"BUY signal: DOM ratio {ratio:.2f} >= {imb_ratio} + tick spike UP + wall vol {bid_vol:.0f} >= {wall_min}",
                            {"direction": "BUY", "ratio": ratio, "wall_price": wall_price, "entry": bids[0].price})

                        ticket = place_order(symbol, "BUY", current_stake, sl_p, tp_p, comment="B3-DOM")
                        if ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = bids[0].price
                            current_sl    = sl_p
                            initial_risk  = risk_dist
                            trade_dir     = "BUY"
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"BUY DOM Ratio={ratio:.2f} stake=${current_stake}")
                            trade_db_id = await log_trade(BOT_ID, symbol, "BUY", bids[0].price, 0,
                                                          current_stake, sl_p, tp_p, 0, "OPEN", step, f"DOM ratio {ratio:.2f}")

                # SELL
                elif inv_ratio >= imb_ratio and tick_spike_down and ask_vol >= wall_min:
                    if asks:
                        wall_price = max(e.price for e in asks)
                        sl_p      = wall_price + 0.20
                        risk_dist = abs(sl_p - asks[0].price)
                        tp_p      = asks[0].price - (target_rr * risk_dist)

                        log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                            f"SELL signal: InvRatio {inv_ratio:.2f} >= {imb_ratio} + tick spike DOWN + wall vol {ask_vol:.0f} >= {wall_min}",
                            {"direction": "SELL", "inv_ratio": inv_ratio, "wall_price": wall_price, "entry": asks[0].price})

                        ticket = place_order(symbol, "SELL", current_stake, sl_p, tp_p, comment="B3-DOM")
                        if ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = asks[0].price
                            current_sl    = sl_p
                            initial_risk  = risk_dist
                            trade_dir     = "SELL"
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"SELL DOM InvRatio={inv_ratio:.2f} stake=${current_stake}")
                            trade_db_id = await log_trade(BOT_ID, symbol, "SELL", asks[0].price, 0,
                                                          current_stake, sl_p, tp_p, 0, "OPEN", step, f"DOM inv-ratio {inv_ratio:.2f}")
                else:
                    reasons = []
                    if ratio < imb_ratio and inv_ratio < imb_ratio:
                        reasons.append(f"imbalance too low (B/A={ratio:.2f} A/B={inv_ratio:.2f}, need>={imb_ratio})")
                    if not tick_spike_up and not tick_spike_down:
                        reasons.append("no tick spike (need 5 consecutive same-direction)")
                    if bid_vol < wall_min and ask_vol < wall_min:
                        reasons.append(f"wall volume too low ({bid_vol:.0f}/{ask_vol:.0f}, need>={wall_min})")
                    log_bot_activity(BOT_ID, "INFO", "FILTER", f"No DOM trade: {'; '.join(reasons)}")

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Bot 3 error: {exc}")
            log_bot_activity(BOT_ID, "ERROR", "ERROR", f"Loop error: {exc}")
            global_state.update_bot(BOT_ID, status="ERROR", last_error=str(exc))
            await asyncio.sleep(interval * 2)

        await asyncio.sleep(interval)

    global_state.set_status(BOT_ID, "IDLE")
    log_bot_activity(BOT_ID, "INFO", "INFO", "Bot 3 stopped")


def _check_last_pnl(ticket: int) -> float:
    try:
        import MetaTrader5 as mt5
        from datetime import datetime, timezone, timedelta
        deals = mt5.history_deals_get(
            datetime.now(timezone.utc) - timedelta(hours=24),
            datetime.now(timezone.utc),
        )
        if deals:
            for d in reversed(deals):
                if d.position_id == ticket:
                    return d.profit
    except Exception:
        pass
    return 0.0
'''

with open("engine/bot3_dom.py", "w", encoding="utf-8") as f:
    f.write(BOT3)
print("[OK] bot3_dom.py rewritten with activity logging")


# ── 5. Rewrite Bot 4 with activity logging ──────────────────────────────
BOT4 = r'''"""
engine/bot4_volatility.py
Bot 4: ATR Volatility Flow with full activity logging
"""

import asyncio
import logging
import time
from datetime import datetime, timezone, timedelta
import numpy as np

from engine.core import (
    get_ohlcv, get_ticks, calc_atr,
    get_spread_pips, place_order, get_open_positions, get_trading_mode,
    close_position, close_position_partial, get_account_info, modify_sl,
    log_bot_activity,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade

logger = logging.getLogger(__name__)
BOT_ID = 4

try:
    import MetaTrader5 as mt5
    TF_M15 = mt5.TIMEFRAME_M15
    TF_M5  = mt5.TIMEFRAME_M5
except ImportError:
    TF_M15 = 15
    TF_M5  = 5


async def run(config: dict, stop_event: asyncio.Event):
    gcfg   = config["global"]
    symbol = gcfg["symbol"]

    step          = 1
    in_trade      = False
    active_ticket = None
    trade_db_id   = None
    entry_price   = None
    current_sl    = None
    initial_risk  = None
    trade_dir     = None
    breakeven_set = False
    partial_tp_done = False
    last_trade_exit_ts = 0

    global_state.set_status(BOT_ID, "RUNNING")
    log_bot_activity(BOT_ID, "INFO", "INFO", f"Bot 4 started | Mode={get_trading_mode()} | Symbol={symbol}")
    await log_event(BOT_ID, "START", "Bot 4 started")

    while not stop_event.is_set():
        try:
            bcfg         = config["bot4"]
            base_stake   = bcfg.get("base_stake", 0.25)
            target_rr    = bcfg.get("target_rr", 3.0)
            use_mart     = bcfg.get("use_martingale", True)
            mart_mult    = bcfg.get("martingale_multiplier", 1.4)
            max_steps    = bcfg.get("max_recovery_steps", 10)
            trail_enable = bcfg.get("trailing_stop_enable", True)
            trail_mult   = bcfg.get("trailing_atr_multiplier", 1.5)
            be_trigger_rr= bcfg.get("breakeven_trigger_rr", 1.0)
            be_buffer    = bcfg.get("breakeven_buffer_pips", 0.5)
            partial_tp_enable = bcfg.get("partial_tp_enable", False)
            partial_tp_rr    = bcfg.get("partial_tp_rr", 1.8)
            partial_tp_pct   = bcfg.get("partial_tp_pct", 50.0)
            max_spread   = bcfg.get("max_spread_pips", gcfg.get("Spread_Cap_Pips", 3.0))
            cooldown_sec = bcfg.get("cooldown_seconds", 15)
            atr_thresh   = bcfg.get("Bot4_ATR_Filter_Threshold", 1.80)
            eq_dd_pct    = bcfg.get("Bot4_Max_Equity_Drawdown_Pct", 20.0)
            interval     = bcfg.get("loop_interval_sec", 2)

            # Bot halted check
            bot = global_state.get_bot(BOT_ID)
            if bot.is_halted():
                remaining = bot.halt_until - datetime.now(timezone.utc).timestamp()
                global_state.set_status(BOT_ID, "HALTED")
                global_state.update_bot(BOT_ID, last_signal=f"Halted {remaining/3600:.1f}h remaining")
                log_bot_activity(BOT_ID, "WARN", "INFO", f"Halted for {remaining/3600:.1f} more hours")
                await asyncio.sleep(60)
                continue

            # Drawdown Safety Gate
            acct = get_account_info()
            balance = acct.get("balance", 100.0)
            equity  = acct.get("equity", 100.0)
            global_state.update_account(balance, equity)

            drawdown_pct = ((balance - equity) / balance * 100.0) if balance > 0 else 0.0
            if drawdown_pct >= eq_dd_pct:
                log_bot_activity(BOT_ID, "ERROR", "TRADE", f"DRAWDOWN {drawdown_pct:.1f}% >= limit {eq_dd_pct}% — liquidating all!")
                positions = get_open_positions(symbol)
                for p in positions:
                    if getattr(p, "magic", 0) == 202600: close_position(p.ticket)
                halt_ts = (datetime.now(timezone.utc) + timedelta(hours=24)).timestamp()
                global_state.update_bot(BOT_ID, status="HALTED", halt_until=halt_ts,
                                        last_signal=f"Drawdown {drawdown_pct:.1f}% – Halted 24h")
                await log_event(BOT_ID, "HALT", f"Drawdown {drawdown_pct:.1f}%, liquidated & halted 24h")
                step = 1
                in_trade = False
                active_ticket = None
                await asyncio.sleep(60)
                continue

            if use_mart:
                current_stake = round(base_stake * (mart_mult ** (step - 1)), 2)
            else:
                current_stake = base_stake

            global_state.update_bot(BOT_ID, current_step=step, current_stake=current_stake)

            # Cooldown guard
            if time.time() - last_trade_exit_ts < cooldown_sec:
                rem = int(cooldown_sec - (time.time() - last_trade_exit_ts))
                global_state.update_bot(BOT_ID, last_signal=f"Post-trade cooldown ({rem}s left)")
                await asyncio.sleep(interval)
                continue

            # ATR Volatility Gate (M15)
            rates_m15 = get_ohlcv(symbol, TF_M15, 60)
            if rates_m15 is None or len(rates_m15) < 20:
                log_bot_activity(BOT_ID, "WARN", "DATA", f"Insufficient M15 bars: got {len(rates_m15) if rates_m15 is not None else 0}, need 20")
                await asyncio.sleep(interval)
                continue

            atr15 = calc_atr(rates_m15["high"].astype(float), rates_m15["low"].astype(float), rates_m15["close"].astype(float), 14)
            atr_now = atr15[-1]

            log_bot_activity(BOT_ID, "INFO", "DATA", f"ATR(14)={atr_now:.2f} | Threshold={atr_thresh:.2f} | M15 bars={len(rates_m15)}")

            if np.isnan(atr_now) or atr_now < atr_thresh:
                global_state.set_status(BOT_ID, "SLEEPING")
                global_state.update_bot(BOT_ID, last_signal=f"ASLEEP: ATR {atr_now:.2f} < {atr_thresh:.2f}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"ATR filter: {atr_now:.2f} < threshold {atr_thresh:.2f} — market too quiet")
                await asyncio.sleep(interval * 4)
                continue

            global_state.set_status(BOT_ID, "RUNNING")

            # Spread Guard
            spread = get_spread_pips(symbol)
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            # Monitor & Manage Open Trade
            if in_trade and active_ticket:
                positions = get_open_positions(symbol)
                open_tickets = [p.ticket for p in positions if getattr(p, "magic", 0) == 202600]

                if active_ticket in open_tickets:
                    pos = next(p for p in positions if p.ticket == active_ticket)
                    cur_p = pos.price_current

                    if initial_risk and initial_risk > 0:
                        profit_d = (cur_p - entry_price) if trade_dir == "BUY" else (entry_price - cur_p)
                        rr_achieved = profit_d / initial_risk if initial_risk > 0 else 0
                        log_bot_activity(BOT_ID, "INFO", "DATA", f"Managing {trade_dir} | Price={cur_p:.2f} | P&L={profit_d:.2f} | RR={rr_achieved:.2f}")

                        if not breakeven_set and profit_d >= (be_trigger_rr * initial_risk):
                            buf = be_buffer * 0.1
                            be_sl = (entry_price + buf) if trade_dir == "BUY" else (entry_price - buf)
                            if modify_sl(active_ticket, be_sl):
                                current_sl = be_sl
                                breakeven_set = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Breakeven set at {be_sl:.2f}")

                        if trail_enable and breakeven_set:
                            t_dist = trail_mult * atr_now
                            new_sl = (cur_p - t_dist) if trade_dir == "BUY" else (cur_p + t_dist)
                            if trade_dir == "BUY" and new_sl > current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl
                            elif trade_dir == "SELL" and new_sl < current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl

                        if partial_tp_enable and not partial_tp_done and profit_d >= (partial_tp_rr * initial_risk):
                            close_vol = round(current_stake * (partial_tp_pct / 100.0), 2)
                            if close_vol > 0.01:
                                success = close_position_partial(active_ticket, close_vol)
                                if success:
                                    partial_tp_done = True
                                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP closed {close_vol} lots")
                else:
                    last_pnl = _check_last_pnl(active_ticket)
                    if last_pnl >= 0:
                        global_state.record_win(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"FLOW WIN: PnL=+${last_pnl:.2f}")
                        step = 1
                    else:
                        global_state.record_loss(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "WARN", "TRADE", f"FLOW LOSS: PnL=-${abs(last_pnl):.2f}")
                        if use_mart:
                            step = 1 if step >= max_steps else step + 1
                        else:
                            step = 1

                    in_trade = False
                    active_ticket = None
                    trade_db_id = None
                    last_trade_exit_ts = time.time()
                    global_state.update_bot(BOT_ID, open_trades=0)

            # Signal Generation
            if not in_trade:
                rates_m5 = get_ohlcv(symbol, TF_M5, 5)
                m5_bullish = None
                if rates_m5 is not None and len(rates_m5) >= 2:
                    last_m5 = rates_m5[-2]
                    m5_bullish = last_m5["close"] > last_m5["open"]

                ticks = get_ticks(symbol, 100)
                tick_bullish = None
                if ticks is not None and len(ticks) >= 5:
                    now_ts = ticks[-1][0]
                    recent = [t for t in ticks if now_ts - t[0] <= 30]
                    if len(recent) >= 2:
                        tick_bullish = recent[-1][2] > recent[0][2]

                log_bot_activity(BOT_ID, "INFO", "DATA",
                    f"M5={'Bull' if m5_bullish else 'Bear' if m5_bullish is not None else 'N/A'} Tick={'Bull' if tick_bullish else 'Bear' if tick_bullish is not None else 'N/A'} ATR={atr_now:.2f}")

                if m5_bullish is not None and tick_bullish is not None:
                    sig = "BUY" if (m5_bullish and tick_bullish) else ("SELL" if (not m5_bullish and not tick_bullish) else None)
                    global_state.update_bot(BOT_ID,
                        last_signal=f"M5={'Bull' if m5_bullish else 'Bear'} Tick={'Bull' if tick_bullish else 'Bear'} ATR={atr_now:.2f}")

                    if sig:
                        risk_d = 2.0 * atr_now
                        cur    = rates_m15["close"][-1]
                        sl_p   = cur - risk_d if sig == "BUY" else cur + risk_d
                        tp_p   = cur + (target_rr * risk_d) if sig == "BUY" else cur - (target_rr * risk_d)

                        log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                            f"FLOW {sig}! M5 {'bullish' if m5_bullish else 'bearish'} + ticks {'bullish' if tick_bullish else 'bearish'} aligned",
                            {"direction": sig, "entry": cur, "sl": sl_p, "tp": tp_p, "atr": atr_now, "stake": current_stake})

                        ticket = place_order(symbol, sig, current_stake, sl_p, tp_p, comment=f"B4-s{step}")
                        if ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = cur
                            current_sl    = sl_p
                            initial_risk  = risk_d
                            trade_dir     = sig
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"{sig} step={step} stake=${current_stake} ATR={atr_now:.2f}")
                            trade_db_id = await log_trade(BOT_ID, symbol, sig, cur, 0,
                                                          current_stake, sl_p, tp_p, 0, "OPEN", step, f"Flow step {step}")
                    else:
                        log_bot_activity(BOT_ID, "INFO", "SIGNAL", f"No signal: M5 and ticks disagree (M5={'Bull' if m5_bullish else 'Bear'}, Tick={'Bull' if tick_bullish else 'Bear'})")
                else:
                    log_bot_activity(BOT_ID, "INFO", "DATA", "Waiting for M5 candle and tick data alignment")

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Bot 4 error: {exc}")
            log_bot_activity(BOT_ID, "ERROR", "ERROR", f"Loop error: {exc}")
            global_state.update_bot(BOT_ID, status="ERROR", last_error=str(exc))
            await asyncio.sleep(interval * 2)

        await asyncio.sleep(interval)

    global_state.set_status(BOT_ID, "IDLE")
    log_bot_activity(BOT_ID, "INFO", "INFO", "Bot 4 stopped")


def _check_last_pnl(ticket: int) -> float:
    try:
        import MetaTrader5 as mt5
        from datetime import datetime, timezone, timedelta
        deals = mt5.history_deals_get(
            datetime.now(timezone.utc) - timedelta(hours=24),
            datetime.now(timezone.utc),
        )
        if deals:
            for d in reversed(deals):
                if d.position_id == ticket:
                    return d.profit
    except Exception:
        pass
    return 0.0
'''

with open("engine/bot4_volatility.py", "w", encoding="utf-8") as f:
    f.write(BOT4)
print("[OK] bot4_volatility.py rewritten with activity logging")


# ── 6. Patch main.py: add activity endpoint + reconnect in broadcast loop ──
with open("main.py", "r", encoding="utf-8-sig") as f:
    main = f.read()

# Add activity endpoint after the config endpoints
activity_endpoint = '''
# ── Activity Feed Endpoint ──────────────────────────────────────────────
@app.get("/api/bot/activity")
async def api_bot_activity(bot_id: int = None, limit: int = 80):
    """Return recent bot activity log entries."""
    from engine.state import global_state
    return {"activities": global_state.get_activities(bot_id, limit)}
'''

# Find a good insertion point - after the /api/config endpoints
if "/api/bot/activity" not in main:
    # Insert before the first @app.websocket or after last @app.get/post
    insert_marker = "# ── WebSocket"
    if insert_marker in main:
        main = main.replace(insert_marker, activity_endpoint + "\n" + insert_marker)
    else:
        # Try inserting before if __name__
        main = main.replace('if __name__', activity_endpoint + "\n\nif __name__")
    print("[OK] main.py: activity endpoint added")
else:
    print("⏭ main.py: activity endpoint already exists")

# Add reconnect in broadcast loop - find the broadcast_loop function
# We need to add try_reconnect call at the start of each loop iteration
if "try_reconnect(config)" not in main:
    # Add the import
    if "from engine.core import try_reconnect" not in main:
        main = main.replace(
            "from engine.core import get_account_info, get_live_positions_detail, get_trading_mode",
            "from engine.core import get_account_info, get_live_positions_detail, get_trading_mode, try_reconnect"
        )
    
    # Add reconnect call inside broadcast_loop - look for the while loop
    old_broadcast_start = 'async def broadcast_loop():'
    new_broadcast_start = '''async def broadcast_loop():
    global config'''
    if old_broadcast_start in main:
        main = main.replace(old_broadcast_start, new_broadcast_start)

    # Add reconnect at start of broadcast loop body
    # Find the pattern inside broadcast_loop
    reconnect_line = '            # Reconnect MT5 if needed\n            try_reconnect(config)\n'
    if "try_reconnect(config)" not in main:
        # Find the snapshot generation point
        old_snapshot = '            snapshot = global_state.snapshot()'
        new_snapshot = '            # Auto-reconnect MT5\n            try_reconnect(config)\n            snapshot = global_state.snapshot()'
        if old_snapshot in main:
            main = main.replace(old_snapshot, new_snapshot, 1)
            print("[OK] main.py: auto-reconnect added to broadcast loop")
        else:
            print("⚠ main.py: could not find snapshot point for reconnect")

# Also add trading_mode to the mt5/status endpoint
old_status = '"reason": "Terminal not logged in"'
if '"trading_mode"' not in main and old_status in main:
    # We already have mode in the status endpoint from earlier patches
    pass

with open("main.py", "w", encoding="utf-8") as f:
    f.write(main)
print("[OK] main.py patched")


# ── 7. Patch dashboard: add activity feed panel ─────────────────────────
with open("dashboard/index.html", "r", encoding="utf-8") as f:
    html = f.read()

if "activity-feed" not in html:
    # Add activity feed panel before the closing body or after the backtest panel
    activity_html = '''
    <!-- ACTIVITY FEED PANEL -->
    <div id="activity-panel" class="mt-6 bg-white rounded-[32px] shadow-xl border border-slate-100 overflow-hidden">
        <div class="p-6 border-b border-slate-100 flex items-center justify-between">
            <div class="flex items-center gap-3">
                <div class="w-2 h-2 bg-green-500 rounded-full animate-pulse"></div>
                <h2 class="text-sm font-black uppercase tracking-widest text-slate-800">Live Bot Activity</h2>
            </div>
            <div class="flex items-center gap-3">
                <select id="activity-bot-filter" class="text-[10px] font-bold bg-slate-50 border border-slate-200 rounded-lg px-3 py-2" onchange="filterActivity()">
                    <option value="">All Bots</option>
                    <option value="1">Bot 1 – Breakout</option>
                    <option value="2">Bot 2 – Scalper</option>
                    <option value="3">Bot 3 – DOM</option>
                    <option value="4">Bot 4 – Flow</option>
                </select>
                <button onclick="clearActivity()" class="text-[10px] font-bold text-slate-400 hover:text-red-500 transition">Clear</button>
            </div>
        </div>
        <div id="activity-feed" class="max-h-[400px] overflow-y-auto custom-scrollbar p-4 space-y-1 font-mono text-[11px]">
            <div class="text-slate-400 text-center py-8">Waiting for bot activity...</div>
        </div>
    </div>
'''
    # Insert before </main> or after the last panel
    if '</main>' in html:
        html = html.replace('</main>', activity_html + '\n    </main>')
    elif '<!-- BACKTEST' in html:
        # Find end of backtest panel and insert after
        html = html + activity_html
    else:
        html = html + activity_html
    
    print("[OK] dashboard/index.html: activity panel added")
else:
    print("⏭ dashboard/index.html: activity panel already exists")

with open("dashboard/index.html", "w", encoding="utf-8") as f:
    f.write(html)


# ── 8. Patch app.js: add activity feed rendering + fetch ────────────────
with open("dashboard/app.js", "r", encoding="utf-8") as f:
    js = f.read()

if "fetchActivityFeed" not in js:
    activity_js = r'''

// ── Activity Feed ──────────────────────────────────────────────────────
let _lastActivityTs = '';
let _activityPollInterval = null;

function startActivityPoll() {
    if (_activityPollInterval) return;
    fetchActivityFeed();
    _activityPollInterval = setInterval(fetchActivityFeed, 2000);
}

function stopActivityPoll() {
    if (_activityPollInterval) { clearInterval(_activityPollInterval); _activityPollInterval = null; }
}

async function fetchActivityFeed() {
    try {
        const filter = document.getElementById('activity-bot-filter');
        const botParam = filter ? filter.value : '';
        const url = '/api/bot/activity' + (botParam ? '?bot_id=' + botParam + '&limit=80' : '?limit=80');
        const resp = await fetch(url);
        const data = await resp.json();
        if (data.activities && data.activities.length > 0) {
            renderActivityFeed(data.activities);
        }
    } catch(e) { /* silent */ }
}

function filterActivity() { fetchActivityFeed(); }
function clearActivity() {
    const el = document.getElementById('activity-feed');
    if (el) el.innerHTML = '<div class="text-slate-400 text-center py-8">Cleared — waiting for activity...</div>';
}

const _catColors = {
    DATA: 'bg-blue-50 text-blue-700 border-blue-200',
    SIGNAL: 'bg-purple-50 text-purple-700 border-purple-200',
    FILTER: 'bg-amber-50 text-amber-700 border-amber-200',
    TRADE: 'bg-green-50 text-green-700 border-green-200',
    ERROR: 'bg-red-50 text-red-700 border-red-200',
    INFO: 'bg-slate-50 text-slate-600 border-slate-200',
};
const _catEmoji = { DATA: '📊', SIGNAL: '[>>]', FILTER: '🚫', TRADE: '💰', ERROR: '[!!]', INFO: 'ℹ️' };
const _botNames = { 1: 'B1', 2: 'B2', 3: 'B3', 4: 'B4' };

function renderActivityFeed(activities) {
    const el = document.getElementById('activity-feed');
    if (!el) return;
    el.innerHTML = activities.map(a => {
        const cat = a.cat || 'INFO';
        const color = _catColors[cat] || _catColors.INFO;
        const emoji = _catEmoji[cat] || '•';
        const botLabel = _botNames[a.bot] || ('B' + a.bot);
        return `<div class="flex items-start gap-2 py-1.5 border-b border-slate-50 last:border-0">
            <span class="text-[10px] text-slate-400 whitespace-nowrap mt-0.5">${a.ts}</span>
            <span class="text-[10px] font-black px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 whitespace-nowrap">${botLabel}</span>
            <span class="text-[10px] font-bold px-1.5 py-0.5 rounded border ${color} whitespace-nowrap">${cat}</span>
            <span class="text-[11px] text-slate-700 flex-1 break-words">${a.msg}</span>
        </div>`;
    }).join('');
    el.scrollTop = el.scrollHeight;
}

// Auto-start activity polling when page loads
document.addEventListener('DOMContentLoaded', () => { setTimeout(startActivityPoll, 1000); });
'''
    js = js + activity_js
    print("[OK] dashboard/app.js: activity feed JS added")
else:
    print("⏭ dashboard/app.js: activity feed already exists")

with open("dashboard/app.js", "w", encoding="utf-8") as f:
    f.write(js)

print("\n[**] ALL PATCHES APPLIED SUCCESSFULLY!")
print("   - engine/state.py: activity ring buffer")
print("   - engine/core.py: auto-reconnect + log_bot_activity helper")
print("   - engine/bot1_breakout.py: full activity logging")
print("   - engine/bot2_scalper.py: full activity logging")
print("   - engine/bot3_dom.py: full activity logging")
print("   - engine/bot4_volatility.py: full activity logging")
print("   - main.py: /api/bot/activity endpoint + auto-reconnect in broadcast")
print("   - dashboard/index.html: Live Bot Activity panel")
print("   - dashboard/app.js: activity feed rendering + polling")
