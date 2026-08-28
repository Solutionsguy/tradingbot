"""
engine/bot1_breakout.py
Bot 1: Structural Breakout with full activity logging
"""

import asyncio
import logging
import time
from datetime import datetime, timezone
import numpy as np

from engine.core import (
    get_ohlcv, get_ticks, calc_atr, calc_sma, calc_lot_size,
    calc_adx, calc_ema, check_anti_cannibalism, check_basket_profit_guard,
    is_within_trading_hours, get_spread_pips, get_trading_mode,
    place_order, close_position, close_position_partial, get_open_positions, modify_sl,
    log_bot_activity, check_trade_pnl, check_trade_detail, get_account_info,
    get_total_bot_positions, check_account_cap,
    pips_to_price, calc_stake_usd, calc_sltp_with_buffer,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade, update_trade_by_ticket

logger = logging.getLogger(__name__)
BOT_ID = 1
MAGIC = 202601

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
            be_enable    = bcfg.get("breakeven_enable", True)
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

            current_stake = calc_stake_usd(bcfg, step, base_stake)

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

            # ── Basket Profit Target & Trailing Lock Guard ────────────
            check_basket_profit_guard(config)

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
            bot_positions = [p for p in positions if getattr(p, "magic", 0) == MAGIC
                             or str(getattr(p, "comment", "")).startswith("B1")]

            if bot_positions and not in_trade:
                active_ticket = bot_positions[0].ticket
                in_trade = True
                trade_dir = "BUY" if getattr(bot_positions[0], "type", 0) == 0 else "SELL"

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
                    if be_enable and not breakeven_set and profit_dist >= (be_trigger_rr * initial_risk):
                        buffer_dist = pips_to_price(symbol, be_buffer)
                        be_sl = (entry_price + buffer_dist) if trade_dir == "BUY" else (entry_price - buffer_dist)
                        if modify_sl(active_ticket, be_sl):
                            current_sl = be_sl
                            breakeven_set = True
                            log_bot_activity(BOT_ID, "INFO", "TRADE", f"Breakeven set at {be_sl:.2f} (triggered at {rr_achieved:.1f}R)")

                    # Trailing
                    if trail_enable and profit_dist > 0:
                        trail_sl = (cur_close - trail_mult * atr_val) if trade_dir == "BUY" else (cur_close + trail_mult * atr_val)
                        if trade_dir == "BUY" and (current_sl == 0 or trail_sl > current_sl):
                            if modify_sl(active_ticket, trail_sl):
                                current_sl = trail_sl
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Trailing SL moved to {trail_sl:.2f}")
                        elif trade_dir == "SELL" and current_sl > 0 and trail_sl < current_sl:
                            if modify_sl(active_ticket, trail_sl):
                                current_sl = trail_sl
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Trailing SL moved to {trail_sl:.2f}")

                    # Partial TP
                    if partial_tp_enable and not partial_tp_done and profit_dist >= (partial_tp_rr * initial_risk):
                        close_vol = round(pos.volume * (partial_tp_pct / 100.0), 2)
                        if close_vol > 0.01:
                            success = close_position_partial(active_ticket, close_vol)
                            if success:
                                partial_tp_done = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP closed {close_vol} lots at {partial_tp_rr}R")
                                global_state.update_bot(BOT_ID, last_signal=f"Partial TP: {close_vol} lots at {partial_tp_rr}R")

            elif in_trade and active_ticket:
                td = check_trade_detail(active_ticket)
                last_pnl = td["pnl"]
                exit_price = td["exit_price"]
                reason = td["reason"]
                acct_bal = get_account_info().get("balance", 0.0)

                if last_pnl >= 0:
                    global_state.record_win(BOT_ID, last_pnl)
                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"WIN: PnL=+${last_pnl:.2f} ({reason})")
                    await log_event(BOT_ID, "WIN", f"PnL=+${last_pnl:.2f} | Reason: {reason}")
                    if trade_db_id:
                        await update_trade(trade_db_id, last_pnl, "WIN", exit_price=exit_price, balance_after=acct_bal, close_reason=reason)
                    else:
                        await update_trade_by_ticket(active_ticket, last_pnl, "WIN", exit_price=exit_price, balance_after=acct_bal, close_reason=reason, bot_id=BOT_ID)
                    step = 1
                else:
                    global_state.record_loss(BOT_ID, last_pnl)
                    log_bot_activity(BOT_ID, "WARN", "TRADE", f"LOSS: PnL=-${abs(last_pnl):.2f} ({reason})")
                    await log_event(BOT_ID, "LOSS", f"PnL=-${abs(last_pnl):.2f} | Reason: {reason}")
                    if trade_db_id:
                        await update_trade(trade_db_id, last_pnl, "LOSS", exit_price=exit_price, balance_after=acct_bal, close_reason=reason)
                    else:
                        await update_trade_by_ticket(active_ticket, last_pnl, "LOSS", exit_price=exit_price, balance_after=acct_bal, close_reason=reason, bot_id=BOT_ID)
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
                try:
                    import MetaTrader5 as mt5
                    tf_use = mt5.TIMEFRAME_M1
                except ImportError:
                    tf_use = 1
                bars_needed = bp + atr_p + 50
                rates = get_ohlcv(symbol, tf_use, bars_needed)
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
                if np.isnan(atr_now) or atr_now <= 0.01:
                    global_state.update_bot(BOT_ID, last_signal=f"Vol filter: ATR {atr_now:.2f} <= 0.01")
                    log_bot_activity(BOT_ID, "WARN", "FILTER", f"Volatility filter BLOCKED: ATR {atr_now:.2f} <= 0.01")
                    await asyncio.sleep(interval)
                    continue

                sig = None
                if last_close >= highest_high:
                    sig = "BUY"
                elif last_close <= lowest_low:
                    sig = "SELL"

                global_state.update_bot(BOT_ID, last_signal=f"HH={highest_high:.2f} LL={lowest_low:.2f} C={last_close:.2f}")

                # ── ADX Trend Strength Filter (Toggleable) ────────────
                if sig and bcfg.get("adx_filter_enable", True):
                    adx_thresh = float(bcfg.get("adx_threshold", 22.0))
                    adx_period = int(bcfg.get("adx_period", 14))
                    adx_arr, _, _ = calc_adx(rates["high"].astype(float), rates["low"].astype(float), rates["close"].astype(float), adx_period)
                    adx_val = float(adx_arr[-1]) if len(adx_arr) > 0 and not np.isnan(adx_arr[-1]) else 0.0
                    if adx_val < adx_thresh:
                        global_state.update_bot(BOT_ID, last_signal=f"ADX filter: {adx_val:.1f} < {adx_thresh:.1f}")
                        log_bot_activity(BOT_ID, "WARN", "FILTER", f"Breakout {sig} blocked: ADX {adx_val:.1f} < threshold {adx_thresh:.1f} (weak trend)")
                        await asyncio.sleep(interval)
                        continue

                # ── Multi-Timeframe EMA Trend Gate (Toggleable) ───────
                if sig and bcfg.get("mtf_trend_gate_enable", True):
                    m15_rates = get_ohlcv(symbol, TF_M15, 60)
                    if m15_rates is not None and len(m15_rates) >= 50:
                        m15_ema_period = int(bcfg.get("mtf_ema_period", 50))
                        m15_ema = calc_ema(m15_rates["close"].astype(float), m15_ema_period)
                        m15_ema_val = float(m15_ema[-1]) if not np.isnan(m15_ema[-1]) else 0.0
                        m15_close = float(m15_rates["close"][-1])
                        if sig == "BUY" and m15_close < m15_ema_val:
                            log_bot_activity(BOT_ID, "WARN", "FILTER", f"Breakout BUY blocked: M15 Close ({m15_close:.2f}) < 50-EMA ({m15_ema_val:.2f}) — Bearish higher TF")
                            await asyncio.sleep(interval)
                            continue
                        elif sig == "SELL" and m15_close > m15_ema_val:
                            log_bot_activity(BOT_ID, "WARN", "FILTER", f"Breakout SELL blocked: M15 Close ({m15_close:.2f}) > 50-EMA ({m15_ema_val:.2f}) — Bullish higher TF")
                            await asyncio.sleep(interval)
                            continue

                if sig:
                    cur = last_close
                    try:
                        import MetaTrader5 as _mt5_live
                        _live_tick = _mt5_live.symbol_info_tick(symbol)
                        if _live_tick is not None:
                            cur = float(_live_tick.ask) if sig == "BUY" else float(_live_tick.bid)
                    except Exception:
                        pass
                    raw_risk = 2.0 * atr_now
                    sl_p, tp_p, risk_dist = calc_sltp_with_buffer(symbol, sig, cur, raw_risk, target_rr, bcfg, current_stake, step=step, config=config)

                    if sig == "BUY" and (sl_p >= cur or tp_p <= cur):
                        log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail BUY: entry={cur:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                        await asyncio.sleep(interval)
                        continue
                    if sig == "SELL" and (sl_p <= cur or tp_p >= cur):
                        log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail SELL: entry={cur:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                        await asyncio.sleep(interval)
                        continue

                    # ── Anti-Cannibalism Proximity Coordinator ────────
                    if not check_anti_cannibalism(symbol, sig, cur, config, BOT_ID):
                        log_bot_activity(BOT_ID, "WARN", "FILTER", f"Anti-Cannibalism guard: Another bot already open in {sig} nearby — skipping")
                        await asyncio.sleep(interval)
                        continue

                    log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                        f"BREAKOUT {sig} detected! Close {cur:.2f} {'>' if sig=='BUY' else '<'} {'HH' if sig=='BUY' else 'LL'}",
                        {"direction": sig, "entry": cur, "sl": sl_p, "tp": tp_p, "risk": risk_dist, "rr": target_rr, "stake": current_stake, "step": step})

                    # Safety checks
                    allow_hedging = bcfg.get("allow_hedging", False)
                    if not allow_hedging and bot_positions:
                        log_bot_activity(BOT_ID, "WARN", "FILTER", "Anti-hedging guard: Bot position already open — skipping new trade")
                        await asyncio.sleep(interval)
                        continue
                    if get_total_bot_positions(symbol) >= 4:
                        log_bot_activity(BOT_ID, "WARN", "FILTER", "Max 4 positions across all bots — skipping")
                        await asyncio.sleep(interval)
                        continue
                    if not check_account_cap(config):
                        log_bot_activity(BOT_ID, "WARN", "FILTER", "Account equity below safe limit — skipping")
                        await asyncio.sleep(interval)
                        continue

                    lot_vol = calc_lot_size(symbol, current_stake, cur, sl_p, bcfg, step)
                    ticket = place_order(symbol, sig, lot_vol, sl_p, tp_p, comment="B1-Breakout", magic=MAGIC)
                    if ticket is None:
                        log_bot_activity(BOT_ID, "WARN", "TRADE", f"Order REJECTED for {sig} - will retry after cooldown")
                        last_trade_exit_ts = time.time()
                    elif ticket:
                        active_ticket = ticket
                        entry_price   = cur
                        initial_risk  = risk_dist
                        current_sl    = sl_p
                        trade_dir     = sig
                        breakeven_set = False
                        partial_tp_done = False
                        in_trade      = True
                        global_state.update_bot(BOT_ID, open_trades=1,
                            last_signal=f"{sig} Stake=${current_stake} ({lot_vol} lots) SL={sl_p:.2f} TP={tp_p:.2f}")
                        trade_db_id = await log_trade(BOT_ID, symbol, sig, cur, 0, lot_vol,
                                                      sl_p, tp_p, 0, "OPEN", step, f"Breakout step {step} (${current_stake} / {lot_vol} lots) Ticket #{ticket}")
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


