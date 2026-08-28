"""
engine/bot5_fvg.py
Bot 5: Fair Value Gap Liquidity Sweep (Trend Continuation)
"""

import asyncio
import logging
import time
from datetime import datetime, timezone, timedelta
import numpy as np

from engine.core import (
    get_ohlcv, get_ticks, calc_atr, calc_ema, calc_lot_size, check_anti_cannibalism, check_basket_profit_guard,
    get_spread_pips, place_order, get_open_positions, get_trading_mode,
    close_position, close_position_partial, get_account_info, modify_sl,
    log_bot_activity, check_trade_pnl, check_trade_detail, get_total_bot_positions, check_account_cap,
    is_within_trading_hours, pips_to_price, calc_stake_usd, calc_sltp_with_buffer,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade, update_trade_by_ticket

logger = logging.getLogger(__name__)
BOT_ID = 5
MAGIC = 202605

try:
    import MetaTrader5 as mt5
    TF_M15 = mt5.TIMEFRAME_M15
    TF_H4  = mt5.TIMEFRAME_H4
except ImportError:
    TF_M15 = 15
    TF_H4  = 16385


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
    log_bot_activity(BOT_ID, "INFO", "INFO", f"Bot 5 (FVG Sweep) started | Mode={get_trading_mode()} | Symbol={symbol}")
    await log_event(BOT_ID, "START", "Bot 5 started")

    while not stop_event.is_set():
        try:
            bcfg         = config.get(f"bot{BOT_ID}", {})
            base_stake   = bcfg.get("base_stake", 0.25)
            target_rr    = bcfg.get("target_rr", 2.5)
            use_mart     = bcfg.get("use_martingale", True)
            mart_mult    = bcfg.get("martingale_multiplier", 1.4)
            max_steps    = bcfg.get("max_recovery_steps", 10)
            trail_enable = bcfg.get("trailing_stop_enable", True)
            trail_mult   = bcfg.get("trailing_atr_multiplier", 1.5)
            be_enable    = bcfg.get("breakeven_enable", True)
            be_trigger_rr= bcfg.get("breakeven_trigger_rr", 1.0)
            be_buffer    = bcfg.get("breakeven_buffer_pips", 0.5)
            partial_tp_enable = bcfg.get("partial_tp_enable", False)
            partial_tp_rr    = bcfg.get("partial_tp_rr", 1.5)
            partial_tp_pct   = bcfg.get("partial_tp_pct", 50.0)
            max_spread   = bcfg.get("max_spread_pips", gcfg.get("Spread_Cap_Pips", 3.0))
            cooldown_sec = bcfg.get("cooldown_seconds", 30)
            interval     = bcfg.get("loop_interval_sec", 2)
            fvg_lookback = bcfg.get("Bot5_FVG_Lookback", 15)
            atr_sl_buf   = bcfg.get("Bot5_ATR_SL_Buffer", 0.5)

            # Bot halted check
            bot = global_state.get_bot(BOT_ID)
            if bot.is_halted():
                remaining = bot.halt_until - datetime.now(timezone.utc).timestamp()
                global_state.set_status(BOT_ID, "HALTED")
                global_state.update_bot(BOT_ID, last_signal=f"Halted {remaining/3600:.1f}h remaining")
                await asyncio.sleep(60)
                continue

            # Drawdown Safety Gate
            acct = get_account_info()
            balance = acct.get("balance", 100.0)
            equity  = acct.get("equity", 100.0)
            global_state.update_account(balance, equity)

            drawdown_pct = ((balance - equity) / balance * 100.0) if balance > 0 else 0.0
            if drawdown_pct >= 20.0:
                positions = get_open_positions(symbol)
                for p in positions:
                    if getattr(p, "magic", 0) == MAGIC: close_position(p.ticket)
                halt_ts = (datetime.now(timezone.utc) + timedelta(hours=24)).timestamp()
                global_state.update_bot(BOT_ID, status="HALTED", halt_until=halt_ts,
                                        last_signal=f"Drawdown {drawdown_pct:.1f}% >= 20% – Halted 24h")
                await log_event(BOT_ID, "HALT", f"Drawdown {drawdown_pct:.1f}%, liquidated & halted 24h")
                step = 1
                in_trade = False
                active_ticket = None
                await asyncio.sleep(60)
                continue

            current_stake = calc_stake_usd(bcfg, step, base_stake)
            global_state.update_bot(BOT_ID, current_step=step, current_stake=current_stake)

            if time.time() - last_trade_exit_ts < cooldown_sec:
                rem = int(cooldown_sec - (time.time() - last_trade_exit_ts))
                global_state.update_bot(BOT_ID, last_signal=f"Cooldown ({rem}s left)")
                await asyncio.sleep(interval)
                continue

            check_basket_profit_guard(config)

            spread = get_spread_pips(symbol)
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            if gcfg.get("Time_Filter_Enable", False):
                if not is_within_trading_hours(gcfg.get("Start_Hour_UTC", 0), gcfg.get("End_Hour_UTC", 23)):
                    global_state.set_status(BOT_ID, "SLEEPING")
                    global_state.update_bot(BOT_ID, last_signal="Outside trading hours")
                    await asyncio.sleep(10)
                    continue

            global_state.set_status(BOT_ID, "RUNNING")

            if not in_trade:
                # ── STRATEGY: Fair Value Gap Sweep ──
                h4_rates = get_ohlcv(symbol, TF_H4, 60)
                m15_rates = get_ohlcv(symbol, TF_M15, 60)

                if h4_rates is None or m15_rates is None or len(h4_rates) < 55 or len(m15_rates) < 20:
                    global_state.update_bot(BOT_ID, last_signal="Waiting for OHLC data")
                    await asyncio.sleep(interval)
                    continue

                h4_closes = h4_rates["close"].astype(float)
                h4_ema_period = int(bcfg.get("Bot5_H4_EMA_Period", 50))
                h4_ema = calc_ema(h4_closes, h4_ema_period)
                
                if len(h4_ema) < 2 or np.isnan(h4_ema[-1]):
                    await asyncio.sleep(interval)
                    continue

                h4_trend = 0
                if h4_closes[-1] > h4_ema[-1] and h4_ema[-1] > h4_ema[-2]:
                    h4_trend = 1
                elif h4_closes[-1] < h4_ema[-1] and h4_ema[-1] < h4_ema[-2]:
                    h4_trend = -1

                if h4_trend == 0:
                    global_state.update_bot(BOT_ID, last_signal="No clear H4 trend")
                    await asyncio.sleep(interval)
                    continue

                highs = m15_rates["high"].astype(float)
                lows = m15_rates["low"].astype(float)
                closes = m15_rates["close"].astype(float)
                
                sig = None
                sl_p = 0.0
                tp_p = 0.0
                risk_pts = 0.0
                fvg_found = False

                current_price = closes[-1]
                atr15 = calc_atr(highs, lows, closes, 14)
                _atr = atr15[-1] if not np.isnan(atr15[-1]) else 2.0

                if h4_trend == 1:
                    scan_start = max(0, len(m15_rates) - fvg_lookback)
                    for i in range(scan_start, len(m15_rates) - 2):
                        c1_h = highs[i]
                        c3_l = lows[i+2]
                        if c3_l > c1_h:
                            fvg_found = True
                            if current_price <= c3_l and current_price >= c1_h:
                                sig = "BUY"
                                sl_p = min(lows[i:i+3]) - (_atr * atr_sl_buf)
                                risk_pts = current_price - sl_p
                                if risk_pts < 1.0: risk_pts = _atr
                                break
                elif h4_trend == -1:
                    scan_start = max(0, len(m15_rates) - fvg_lookback)
                    for i in range(scan_start, len(m15_rates) - 2):
                        c1_l = lows[i]
                        c3_h = highs[i+2]
                        if c3_h < c1_l:
                            fvg_found = True
                            if current_price >= c3_h and current_price <= c1_l:
                                sig = "SELL"
                                sl_p = max(highs[i:i+3]) + (_atr * atr_sl_buf)
                                risk_pts = sl_p - current_price
                                if risk_pts < 1.0: risk_pts = _atr
                                break

                if not sig:
                    msg = "Waiting for FVG Sweep" if fvg_found else "Searching for FVG"
                    global_state.update_bot(BOT_ID, last_signal=msg)
                    await asyncio.sleep(interval)
                    continue

                if gcfg.get("anti_cannibalism_enable", False):
                    if not check_anti_cannibalism(symbol, sig, current_price, config, BOT_ID):
                        global_state.update_bot(BOT_ID, last_signal="Anti-Cannibalism: blocked")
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

                sl_p, tp_p, risk_pts = calc_sltp_with_buffer(symbol, sig, current_price, risk_pts, target_rr, bcfg, current_stake, step=step, config=config)

                if sig == "BUY" and (sl_p >= current_price or tp_p <= current_price):
                    log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail BUY: entry={current_price:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                    await asyncio.sleep(interval)
                    continue
                if sig == "SELL" and (sl_p <= current_price or tp_p >= current_price):
                    log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail SELL: entry={current_price:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                    await asyncio.sleep(interval)
                    continue

                lot_size = calc_lot_size(symbol, current_stake, current_price, sl_p, bcfg, step)
                global_state.update_bot(BOT_ID, last_signal=f"FVG Sweep {sig} @ {current_price:.2f}")

                ticket = place_order(symbol, sig, lot_size, sl_p, tp_p, f"B5_FVG_Stp{step}", MAGIC)
                if ticket:
                    in_trade = True
                    active_ticket = ticket
                    entry_price = current_price
                    current_sl = sl_p
                    initial_risk = risk_pts
                    trade_dir = sig
                    breakeven_set = False
                    partial_tp_done = False
                    global_state.update_bot(BOT_ID, open_trades=1)
                    trade_db_id = await log_trade(BOT_ID, symbol, sig, entry_price, 0, lot_size, sl_p, tp_p, 0, "OPEN", step, f"FVG Sweep step {step} (${current_stake} / {lot_size} lots) Ticket #{ticket}")
                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"FVG Sweep {sig} placed! Tkt={ticket} Lot={lot_size:.2f} SL={sl_p:.2f} TP={tp_p:.2f}")
                    await log_event(BOT_ID, "TRADE_OPEN", f"{sig} {lot_size} lots @ {entry_price:.2f}")

            else:
                # ── ACTIVE TRADE MANAGEMENT ──
                pos = get_open_positions(symbol)
                my_pos = [p for p in pos if p.ticket == active_ticket]

                if not my_pos:
                    td = check_trade_detail(active_ticket)
                    profit = td["pnl"]
                    exit_price = td["exit_price"]
                    reason = td["reason"]
                    acct_bal = get_account_info().get("balance", 0.0)

                    if profit >= 0:
                        global_state.record_win(BOT_ID, profit)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"FVG WIN: PnL=+${profit:.2f} ({reason})")
                    else:
                        global_state.record_loss(BOT_ID, profit)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"FVG LOSS: PnL=${profit:.2f} ({reason})")

                    await update_trade(trade_db_id, profit, "WIN" if profit >= 0 else "LOSS", exit_price, acct_bal, reason)
                    await log_event(BOT_ID, "TRADE_CLOSE", f"Trade closed, PnL=${profit:.2f} ({reason})")

                    if profit > 0:
                        step = 1
                    else:
                        if use_mart:
                            step += 1
                            if step > max_steps: step = 1

                    in_trade = False
                    active_ticket = None
                    global_state.update_bot(BOT_ID, open_trades=0)
                    last_trade_exit_ts = time.time()
                    await asyncio.sleep(interval)
                    continue

                p = my_pos[0]
                cur_p = p.price_current
                profit_pts = (cur_p - entry_price) if trade_dir == "BUY" else (entry_price - cur_p)
                floating_usd = p.profit
                
                msg = f"In Trade {trade_dir} (Tkt {active_ticket}) | Float: ${floating_usd:.2f} | Step: {step}"
                global_state.update_bot(BOT_ID, last_signal=msg)

                rates_m15 = get_ohlcv(symbol, TF_M15, 30)
                if rates_m15 is not None and len(rates_m15) > 15:
                    atr15 = calc_atr(rates_m15["high"].astype(float), rates_m15["low"].astype(float), rates_m15["close"].astype(float), 14)
                    _atr = atr15[-1] if not np.isnan(atr15[-1]) else 2.0
                else:
                    _atr = 2.0

                if be_enable and not breakeven_set and initial_risk and initial_risk > 0:
                    trigger_pts = be_trigger_rr * initial_risk
                    if profit_pts >= trigger_pts:
                        buf = pips_to_price(symbol, be_buffer)
                        new_sl = entry_price + buf if trade_dir == "BUY" else entry_price - buf
                        if modify_sl(active_ticket, new_sl):
                            current_sl = new_sl
                            breakeven_set = True
                            log_bot_activity(BOT_ID, "INFO", "RISK", f"Breakeven activated @ {new_sl:.2f}")

                if trail_enable and profit_pts > 0:
                    trail_dist = trail_mult * _atr
                    if trade_dir == "BUY":
                        new_sl = cur_p - trail_dist
                        if new_sl > current_sl and (cur_p - new_sl) >= pips_to_price(symbol, max_spread * 1.5):
                            if modify_sl(active_ticket, new_sl):
                                current_sl = new_sl
                    else:
                        new_sl = cur_p + trail_dist
                        if (current_sl == 0.0 or new_sl < current_sl) and (new_sl - cur_p) >= pips_to_price(symbol, max_spread * 1.5):
                            if modify_sl(active_ticket, new_sl):
                                current_sl = new_sl

                if partial_tp_enable and not partial_tp_done and initial_risk and initial_risk > 0:
                    trigger_pts = partial_tp_rr * initial_risk
                    if profit_pts >= trigger_pts:
                        close_vol = round(p.volume * (partial_tp_pct / 100.0), 2)
                        if close_vol >= 0.01:
                            if close_position_partial(active_ticket, close_vol):
                                partial_tp_done = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP executed: {close_vol} lots")

        except Exception as e:
            logger.error(f"Bot 5 Loop Error: {e}")
            global_state.update_bot(BOT_ID, status="ERROR", last_error=str(e))
            await asyncio.sleep(5)

        await asyncio.sleep(interval)

    global_state.set_status(BOT_ID, "STOPPED")
    log_bot_activity(BOT_ID, "WARN", "INFO", "Bot 5 gracefully stopped.")
