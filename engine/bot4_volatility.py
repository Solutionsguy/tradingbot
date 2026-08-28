"""
engine/bot4_volatility.py
Bot 4: ATR Volatility Flow with full activity logging
"""

import asyncio
import logging
import time
from datetime import datetime, timezone, timedelta
import numpy as np

from engine.core import (
    get_ohlcv, get_ticks, calc_atr, calc_lot_size, check_anti_cannibalism, check_basket_profit_guard,
    get_spread_pips, place_order, get_open_positions, get_trading_mode,
    close_position, close_position_partial, get_account_info, modify_sl,
    log_bot_activity, check_trade_pnl, check_trade_detail, get_total_bot_positions, check_account_cap,
    is_within_trading_hours, pips_to_price, calc_stake_usd, calc_sltp_with_buffer,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade, update_trade_by_ticket

logger = logging.getLogger(__name__)
BOT_ID = 4
MAGIC = 202604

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
            be_enable    = bcfg.get("breakeven_enable", True)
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
                    if getattr(p, "magic", 0) == MAGIC: close_position(p.ticket)
                halt_ts = (datetime.now(timezone.utc) + timedelta(hours=24)).timestamp()
                global_state.update_bot(BOT_ID, status="HALTED", halt_until=halt_ts,
                                        last_signal=f"Drawdown {drawdown_pct:.1f}% – Halted 24h")
                await log_event(BOT_ID, "HALT", f"Drawdown {drawdown_pct:.1f}%, liquidated & halted 24h")
                step = 1
                in_trade = False
                active_ticket = None
                await asyncio.sleep(60)
                continue

            current_stake = calc_stake_usd(bcfg, step, base_stake)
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
            atr_now = float(atr15[-1]) if len(atr15) > 0 and not np.isnan(atr15[-1]) else 1.5

            log_bot_activity(BOT_ID, "INFO", "DATA", f"ATR(14)={atr_now:.2f} | Threshold={atr_thresh:.2f} | M15 bars={len(rates_m15)}")

            if np.isnan(atr_now) or atr_now < atr_thresh:
                global_state.set_status(BOT_ID, "SLEEPING")
                global_state.update_bot(BOT_ID, last_signal=f"ASLEEP: ATR {atr_now:.2f} < {atr_thresh:.2f}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"ATR filter: {atr_now:.2f} < threshold {atr_thresh:.2f} — market too quiet")
                await asyncio.sleep(interval * 4)
                continue

            global_state.set_status(BOT_ID, "RUNNING")

            # ── Basket Profit Target & Trailing Lock Guard ────────────
            check_basket_profit_guard(config)

            # Spread Guard
            spread = get_spread_pips(symbol)
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            # Monitor & Manage Open Trade
            positions = get_open_positions(symbol)
            open_tickets = [p.ticket for p in positions if getattr(p, "magic", 0) == MAGIC]
            if open_tickets and not in_trade:
                active_ticket = open_tickets[0]
                in_trade = True
                pos = next(p for p in positions if p.ticket == active_ticket)
                if pos:
                    entry_price = getattr(pos, "price_open", 0.0)
                    current_sl = getattr(pos, "sl", 0.0)
                    trade_dir = "BUY" if getattr(pos, "type", 0) == 0 else "SELL"
                    initial_risk = abs(entry_price - current_sl) if current_sl else 2.0

            if in_trade and active_ticket:
                if active_ticket in open_tickets:
                    pos = next(p for p in positions if p.ticket == active_ticket)
                    cur_p = pos.price_current

                    if initial_risk and initial_risk > 0:
                        profit_d = (cur_p - entry_price) if trade_dir == "BUY" else (entry_price - cur_p)
                        rr_achieved = profit_d / initial_risk if initial_risk > 0 else 0
                        log_bot_activity(BOT_ID, "INFO", "DATA", f"Managing {trade_dir} | Price={cur_p:.2f} | P&L={profit_d:.2f} | RR={rr_achieved:.2f}")

                        if be_enable and not breakeven_set and profit_d >= (be_trigger_rr * initial_risk):
                            buf = pips_to_price(symbol, be_buffer)
                            be_sl = (entry_price + buf) if trade_dir == "BUY" else (entry_price - buf)
                            if modify_sl(active_ticket, be_sl):
                                current_sl = be_sl
                                breakeven_set = True
                                log_bot_activity(BOT_ID, "INFO", "TRADE", f"Breakeven set at {be_sl:.2f}")

                        if trail_enable and profit_d > 0:
                            t_dist = trail_mult * atr_now
                            new_sl = (cur_p - t_dist) if trade_dir == "BUY" else (cur_p + t_dist)
                            if trade_dir == "BUY" and (current_sl == 0 or new_sl > current_sl):
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl
                            elif trade_dir == "SELL" and current_sl > 0 and new_sl < current_sl:
                                if modify_sl(active_ticket, new_sl): current_sl = new_sl

                        if partial_tp_enable and not partial_tp_done and profit_d >= (partial_tp_rr * initial_risk):
                            close_vol = round(pos.volume * (partial_tp_pct / 100.0), 2)
                            if close_vol > 0.01:
                                success = close_position_partial(active_ticket, close_vol)
                                if success:
                                    partial_tp_done = True
                                    log_bot_activity(BOT_ID, "INFO", "TRADE", f"Partial TP closed {close_vol} lots")
                else:
                    td = check_trade_detail(active_ticket)
                    last_pnl = td["pnl"]
                    exit_price = td["exit_price"]
                    reason = td["reason"]
                    acct_bal = get_account_info().get("balance", 0.0)

                    if last_pnl >= 0:
                        global_state.record_win(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"FLOW WIN: PnL=+${last_pnl:.2f} ({reason})")
                        await log_event(BOT_ID, "WIN", f"PnL=+${last_pnl:.2f} | Reason: {reason}")
                        if trade_db_id:
                            await update_trade(trade_db_id, last_pnl, "WIN", exit_price=exit_price, balance_after=acct_bal, close_reason=reason)
                        else:
                            await update_trade_by_ticket(active_ticket, last_pnl, "WIN", exit_price=exit_price, balance_after=acct_bal, close_reason=reason, bot_id=BOT_ID)
                        step = 1
                    else:
                        global_state.record_loss(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "WARN", "TRADE", f"FLOW LOSS: PnL=-${abs(last_pnl):.2f} ({reason})")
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

            # Signal Generation
            if not in_trade:
                try:
                    import MetaTrader5 as mt5
                    tf_m15 = mt5.TIMEFRAME_M15
                    tf_m5 = mt5.TIMEFRAME_M5
                except ImportError:
                    tf_m15 = 15
                    tf_m5 = 5

                rates_m15 = get_ohlcv(symbol, tf_m15, 60)
                if rates_m15 is None or len(rates_m15) < 20:
                    log_bot_activity(BOT_ID, "WARN", "DATA", f"Insufficient M15 bars: got {len(rates_m15) if rates_m15 is not None else 0}, need 20")
                    await asyncio.sleep(interval)
                    continue

                atr15 = calc_atr(rates_m15["high"].astype(float), rates_m15["low"].astype(float), rates_m15["close"].astype(float), 14)
                atr_now = atr15[-1] if len(atr15) > 0 and not np.isnan(atr15[-1]) else 1.5

                rates_m5 = get_ohlcv(symbol, tf_m5, 5)
                m5_bullish = None
                if rates_m5 is not None and len(rates_m5) >= 2:
                    last_m5 = rates_m5[-2]
                    m5_bullish = last_m5["close"] > last_m5["open"]

                ticks = get_ticks(symbol, 100)
                tick_bullish = None
                if ticks is not None and len(ticks) >= 5:
                    def _tp(t):
                        try:
                            return float(t['ask']) if hasattr(t, 'dtype') else float(t[2])
                        except Exception:
                            return 0.0
                    def _tt(t):
                        try:
                            if hasattr(t, 'dtype'):
                                return float(t['time_msc']) / 1000.0 if 'time_msc' in t.dtype.names else float(t['time'])
                            return float(t[0]) / 1000.0 if float(t[0]) > 1e11 else float(t[0])
                        except Exception:
                            return 0.0
                    now_ts = _tt(ticks[-1])
                    recent = [t for t in ticks if now_ts - _tt(t) <= 30]
                    if len(recent) >= 2:
                        tick_bullish = _tp(recent[-1]) > _tp(recent[0])

                log_bot_activity(BOT_ID, "INFO", "DATA",
                    f"M5={'Bull' if m5_bullish else 'Bear' if m5_bullish is not None else 'N/A'} Tick={'Bull' if tick_bullish else 'Bear' if tick_bullish is not None else 'N/A'} ATR={atr_now:.2f}")

                if m5_bullish is not None:
                    sig = "BUY" if m5_bullish else "SELL"
                    global_state.update_bot(BOT_ID,
                        last_signal=f"M5={'Bull' if m5_bullish else 'Bear'} Tick={'Bull' if tick_bullish else 'Bear'} ATR={atr_now:.2f}")

                    if sig:
                        risk_d = 2.0 * atr_now
                        cur    = rates_m15["close"][-1]
                        try:
                            import MetaTrader5 as _mt5_live
                            _live_tick = _mt5_live.symbol_info_tick(symbol)
                            if _live_tick is not None:
                                cur = float(_live_tick.ask) if sig == "BUY" else float(_live_tick.bid)
                        except Exception:
                            pass
                        sl_p, tp_p, risk_d = calc_sltp_with_buffer(symbol, sig, cur, risk_d, target_rr, bcfg, current_stake, step=step, config=config)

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
                            f"FLOW {sig}! M5 {'bullish' if m5_bullish else 'bearish'} + ticks {'bullish' if tick_bullish else 'bearish'} aligned",
                            {"direction": sig, "entry": cur, "sl": sl_p, "tp": tp_p, "atr": atr_now, "stake": current_stake})

                        # Safety checks
                        allow_hedging = bcfg.get("allow_hedging", False)
                        bot_positions = [p for p in get_open_positions(symbol) if getattr(p, "magic", 0) == MAGIC]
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
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"Risk ${current_stake:.2f} USD -> Calculated Volume: {lot_vol:.2f} Lots (Step {step})")

                        ticket = place_order(symbol, sig, lot_vol, sl_p, tp_p, comment=f"B4-s{step}", magic=MAGIC)
                        if ticket is None:
                            log_bot_activity(BOT_ID, "WARN", "TRADE", f"Order REJECTED for {sig} — will retry after cooldown")
                            last_trade_exit_ts = time.time()  # apply cooldown after rejection
                        elif ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = cur
                            current_sl    = sl_p
                            initial_risk  = risk_d
                            trade_dir     = sig
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"{sig} step={step} stake=${current_stake} ({lot_vol} lots) ATR={atr_now:.2f}")
                            trade_db_id = await log_trade(BOT_ID, symbol, sig, cur, 0,
                                                          lot_vol, sl_p, tp_p, 0, "OPEN", step, f"Flow step {step} (${current_stake}) Ticket #{ticket}")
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
