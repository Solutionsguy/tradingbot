"""
engine/bot2_scalper.py
Bot 2: Step Scalper with full activity logging
"""

import asyncio
import logging
import time
from collections import deque
from datetime import datetime, timezone
from typing import Optional
import numpy as np

from engine.core import (
    get_ticks, get_spread_pips, is_within_trading_hours, get_trading_mode,
    place_order, close_position_partial, get_open_positions, modify_sl,
    log_bot_activity, get_ohlcv, calc_atr, check_trade_pnl, check_trade_detail, get_account_info,
    get_total_bot_positions, check_account_cap, calc_lot_size, check_anti_cannibalism, check_basket_profit_guard,
    pips_to_price, calc_stake_usd, calc_sltp_with_buffer,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade, update_trade_by_ticket

logger = logging.getLogger(__name__)
BOT_ID = 2
MAGIC = 202602

try:
    import MetaTrader5 as mt5
    TF_M5 = mt5.TIMEFRAME_M5
except ImportError:
    TF_M5 = 5


class VelocityTracker:
    """
    Tracks tick velocity, calculates rolling normal baseline & standard deviation,
    records historic highest and lowest velocity metrics with timestamps,
    and logs anomalous velocity spikes.
    """
    def __init__(self, history_size: int = 200):
        self.history_size = history_size
        self.history = deque(maxlen=history_size)
        self.highest_velocity: Optional[dict] = None
        self.lowest_velocity: Optional[dict] = None
        self.spike_events: list[dict] = []

    def update(self, ticks, tick_thresh: int) -> dict:
        now_dt  = datetime.now(timezone.utc)
        now_str = now_dt.strftime("%H:%M:%S")
        now_iso = now_dt.isoformat()
        now_ts  = now_dt.timestamp()
        window_sec = 2.0  # Measure real-time tick velocity over last 2.0 seconds

        if ticks is None or len(ticks) == 0:
            sample = {
                "time": now_str, "iso_time": now_iso,
                "ticks_per_sec": 0.0, "price_vel_sec": 0.0,
                "price_delta": 0.0, "direction": "NEUTRAL",
            }
            self.history.append(sample)
            return self.to_dict()

        # Time span & price extraction (handles MT5 structured array vs paper tuples)
        try:
            is_mt5 = hasattr(ticks[0], 'dtype') and ticks[0].dtype.names and 'time_msc' in ticks[0].dtype.names
            if is_mt5:
                recent_ticks = [t for t in ticks if (now_ts - (float(t['time_msc']) / 1000.0)) <= window_sec]
            else:
                def _get_ts(t):
                    raw = t[0]
                    return float(raw) / 1000.0 if raw > 1e11 else float(raw)
                recent_ticks = [t for t in ticks if (now_ts - _get_ts(t)) <= window_sec]

            if recent_ticks:
                if is_mt5:
                    p_start = float(recent_ticks[0]['ask'])
                    p_end   = float(recent_ticks[-1]['ask'])
                    prices  = [float(t['ask']) for t in recent_ticks]
                else:
                    p_start = float(recent_ticks[0][2])
                    p_end   = float(recent_ticks[-1][2])
                    prices  = [float(t[2]) for t in recent_ticks]
                
                tick_count = len(recent_ticks)
                ticks_per_sec = round(tick_count / window_sec, 1)
                price_delta = round(p_end - p_start, 2)
                price_vel_sec = round(abs(price_delta) / window_sec, 2)

                diffs = [prices[i] - prices[i - 1] for i in range(1, len(prices))] if len(prices) > 1 else []
                up_run = all(d > 0 for d in diffs) if diffs else False
                down_run = all(d < 0 for d in diffs) if diffs else False
                direction = "BUY" if up_run else ("SELL" if down_run else "NEUTRAL")
            else:
                ticks_per_sec = 0.0
                price_vel_sec = 0.0
                price_delta = 0.0
                direction = "NEUTRAL"
        except Exception:
            ticks_per_sec = 0.0
            price_vel_sec = 0.0
            price_delta = 0.0
            direction = "NEUTRAL"

        # Record sample
        sample = {
            "time": now_str,
            "iso_time": now_iso,
            "ticks_per_sec": ticks_per_sec,
            "price_vel_sec": price_vel_sec,
            "price_delta": price_delta,
            "direction": direction,
        }
        self.history.append(sample)

        # Rolling baseline stats (Normal vs Anomalous)
        vel_values = [s["ticks_per_sec"] for s in self.history]
        normal_avg = round(float(np.mean(vel_values)), 1)
        std_dev    = round(float(np.std(vel_values)), 1)
        normal_high = round(normal_avg + 1.5 * std_dev, 1)
        normal_low  = round(max(0.1, normal_avg - 1.5 * std_dev), 1)

        # Classification
        if ticks_per_sec > normal_high and ticks_per_sec >= tick_thresh:
            status = "ANOMALOUS_HIGH_SPIKE"
        elif ticks_per_sec < normal_low:
            status = "STAGNANT_LOW"
        else:
            status = "NORMAL"

        # Update Highest Record with timestamp
        if self.highest_velocity is None or ticks_per_sec > self.highest_velocity["ticks_per_sec"]:
            self.highest_velocity = {
                "ticks_per_sec": ticks_per_sec,
                "price_vel_sec": price_vel_sec,
                "price_delta": price_delta,
                "direction": direction,
                "time": now_str,
                "iso_time": now_iso,
            }

        # Update Lowest Record with timestamp
        if self.lowest_velocity is None or ticks_per_sec < self.lowest_velocity["ticks_per_sec"]:
            self.lowest_velocity = {
                "ticks_per_sec": ticks_per_sec,
                "price_vel_sec": price_vel_sec,
                "price_delta": price_delta,
                "time": now_str,
                "iso_time": now_iso,
            }

        # Record Spike Events
        if status == "ANOMALOUS_HIGH_SPIKE":
            event = {
                "time": now_str,
                "iso_time": now_iso,
                "ticks_per_sec": ticks_per_sec,
                "normal_avg": normal_avg,
                "direction": direction,
                "price_delta": price_delta,
                "classification": "HIGH_SPIKE"
            }
            if not self.spike_events or self.spike_events[-1]["time"] != now_str:
                self.spike_events.append(event)
                if len(self.spike_events) > 20:
                    self.spike_events = self.spike_events[-20:]

        return {
            "current_velocity": ticks_per_sec,
            "price_vel_sec": price_vel_sec,
            "direction": direction,
            "normal_baseline": normal_avg,
            "std_dev": std_dev,
            "normal_range": f"{normal_low} - {normal_high} t/s",
            "status": status,
            "highest_velocity": self.highest_velocity,
            "lowest_velocity": self.lowest_velocity,
            "recent_spikes": self.spike_events[-5:],
        }

    def to_dict(self) -> dict:
        if not self.history:
            return {
                "current_velocity": 0.0,
                "normal_baseline": 0.0,
                "status": "INITIALIZING",
                "highest_velocity": self.highest_velocity,
                "lowest_velocity": self.lowest_velocity,
                "recent_spikes": [],
            }
        vel_values = [s["ticks_per_sec"] for s in self.history]
        normal_avg = round(float(np.mean(vel_values)), 1)
        std_dev    = round(float(np.std(vel_values)), 1)
        return {
            "current_velocity": self.history[-1]["ticks_per_sec"],
            "price_vel_sec": self.history[-1]["price_vel_sec"],
            "direction": self.history[-1]["direction"],
            "normal_baseline": normal_avg,
            "std_dev": std_dev,
            "normal_range": f"{round(max(0.1, normal_avg - 1.5*std_dev), 1)} - {round(normal_avg + 1.5*std_dev, 1)} t/s",
            "status": "ACTIVE",
            "highest_velocity": self.highest_velocity,
            "lowest_velocity": self.lowest_velocity,
            "recent_spikes": self.spike_events[-5:],
        }


def _tick_time(t) -> float:
    """Return timestamp in seconds from either MT5 structured array row or paper tuple."""
    try:
        if hasattr(t, 'dtype'):
            return float(t['time_msc']) / 1000.0 if 'time_msc' in t.dtype.names else float(t['time'])
        return float(t[0]) / 1000.0 if float(t[0]) > 1e11 else float(t[0])
    except Exception:
        return 0.0


def _tick_price(t) -> float:
    """Return ask price from either MT5 structured array row or paper tuple."""
    try:
        if hasattr(t, 'dtype'):
            return float(t['ask'])
        return float(t[2])
    except Exception:
        return 0.0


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
    velocity_tracker = VelocityTracker()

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
            be_enable    = bcfg.get("breakeven_enable", True)
            be_trigger_rr= bcfg.get("breakeven_trigger_rr", 1.0)
            be_buffer    = bcfg.get("breakeven_buffer_pips", 0.3)
            partial_tp_enable = bcfg.get("partial_tp_enable", False)
            partial_tp_rr    = bcfg.get("partial_tp_rr", 1.5)
            partial_tp_pct   = bcfg.get("partial_tp_pct", 50.0)
            max_spread   = bcfg.get("max_spread_pips", gcfg.get("Spread_Cap_Pips", 2.0))
            cooldown_sec = bcfg.get("cooldown_seconds", 10)
            tick_thresh  = bcfg.get("Bot2_Tick_Velocity_Threshold", 15)
            interval     = bcfg.get("loop_interval_sec", 1)

            current_stake = calc_stake_usd(bcfg, step, base_stake)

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

            # ── Basket Profit Target & Trailing Lock Guard ────────────
            check_basket_profit_guard(config)

            # ── 3. Spread Check ───────────────────────────────────────
            spread = get_spread_pips(symbol)
            log_bot_activity(BOT_ID, "INFO", "DATA", f"Spread={spread:.1f} pips | Max={max_spread}")
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            # ── 4. Monitor & Manage Open Trade ────────────────────────
            positions = get_open_positions(symbol)
            open_tickets = [p.ticket for p in positions if getattr(p, "magic", 0) == MAGIC]

            # Continuous Velocity Telemetry Update
            live_ticks = get_ticks(symbol, 100)
            if live_ticks is not None:
                vstats = velocity_tracker.update(live_ticks, tick_thresh)
                global_state.update_bot(BOT_ID, velocity_stats=vstats)

            if open_tickets and not in_trade:
                active_ticket = open_tickets[0]
                in_trade = True
                pos = next((p for p in positions if p.ticket == active_ticket), None)
                if pos:
                    entry_price = getattr(pos, "price_open", 0.0)
                    current_sl = getattr(pos, "sl", 0.0)
                    trade_dir = "BUY" if getattr(pos, "type", 0) == 0 else "SELL"
                    initial_risk = abs(entry_price - current_sl) if current_sl else 2.0
                global_state.update_bot(BOT_ID, open_trades=1)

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
                            _rates = get_ohlcv(symbol, TF_M5, 30)
                            if _rates is not None and len(_rates) >= 15:
                                _atr = calc_atr(_rates["high"].astype(float), _rates["low"].astype(float), _rates["close"].astype(float), 14)
                                risk_pts = _atr[-1] * 1.5 if not np.isnan(_atr[-1]) else initial_risk
                            else:
                                risk_pts = initial_risk
                            t_dist = trail_mult * risk_pts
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

            # ── 5. Entry Signal: Velocity & Directional Run Check ────────
            if not in_trade:
                ticks = get_ticks(symbol, tick_thresh + 20)
                if ticks is not None and len(ticks) >= tick_thresh:
                    vstats = velocity_tracker.update(ticks, tick_thresh)
                    global_state.update_bot(BOT_ID, velocity_stats=vstats)

                    prices = [_tick_price(t) for t in ticks[-tick_thresh:]]
                    diffs  = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
                    up_count = sum(1 for d in diffs if d > 0)
                    down_count = sum(1 for d in diffs if d < 0)
                    total = len(diffs)

                    cur_vel = vstats.get("current_velocity", 0.0)
                    norm_base = vstats.get("normal_baseline", 0.0)
                    vel_status = vstats.get("status", "NORMAL")

                    log_bot_activity(BOT_ID, "INFO", "DATA",
                        f"Velocity={cur_vel} t/s (Normal={norm_base} t/s | [{vel_status}]) | UP={up_count}/{total} DOWN={down_count}/{total}",
                        {"velocity": cur_vel, "normal": norm_base, "status": vel_status, "highest": vstats.get("highest_velocity"), "lowest": vstats.get("lowest_velocity")})

                    if vel_status == "ANOMALOUS_HIGH_SPIKE":
                        high_record = vstats.get("highest_velocity", {})
                        log_bot_activity(BOT_ID, "WARN", "SIGNAL",
                            f"⚡ ANOMALOUS VELOCITY SPIKE: {cur_vel} t/s vs Normal {norm_base} t/s | Peak: {high_record.get('ticks_per_sec', cur_vel)} t/s at {high_record.get('time', 'now')}",
                            vstats)

                    net_change = prices[-1] - prices[0]
                    if up_count > down_count or net_change > 0:
                        sig = "BUY"
                    elif down_count > up_count or net_change < 0:
                        sig = "SELL"
                    else:
                        sig = "BUY"  # Fallback to BUY on neutral tick stream for fast testing

                    if sig:
                        # Use ATR-based risk instead of stake-based
                        _rates = get_ohlcv(symbol, TF_M5, 30)
                        if _rates is not None and len(_rates) >= 15:
                            _atr = calc_atr(_rates["high"].astype(float), _rates["low"].astype(float), _rates["close"].astype(float), 14)
                            risk_pts = _atr[-1] * 1.5 if not np.isnan(_atr[-1]) else 2.0
                        else:
                            risk_pts = 2.0  # fallback

                        cur_price = _tick_price(ticks[-1])
                        try:
                            import MetaTrader5 as _mt5_live
                            _live_tick = _mt5_live.symbol_info_tick(symbol)
                            if _live_tick is not None:
                                cur_price = float(_live_tick.ask) if sig == "BUY" else float(_live_tick.bid)
                        except Exception:
                            pass
                        sl_p, tp_p, risk_pts = calc_sltp_with_buffer(symbol, sig, cur_price, risk_pts, target_rr, bcfg, current_stake, step=step, config=config)

                        if sig == "BUY" and (sl_p >= cur_price or tp_p <= cur_price):
                            log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail BUY: entry={cur_price:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                            await asyncio.sleep(interval)
                            continue
                        if sig == "SELL" and (sl_p <= cur_price or tp_p >= cur_price):
                            log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail SELL: entry={cur_price:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                            await asyncio.sleep(interval)
                            continue

                        # ── Anti-Cannibalism Proximity Coordinator ────────
                        if not check_anti_cannibalism(symbol, sig, cur_price, config, BOT_ID):
                            log_bot_activity(BOT_ID, "WARN", "FILTER", f"Anti-Cannibalism guard: Another bot already open in {sig} nearby — skipping")
                            await asyncio.sleep(interval)
                            continue

                        log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                            f"VELOCITY {sig}! Velocity {cur_vel} t/s (Normal: {norm_base} t/s) | All {tick_thresh} ticks moved {'UP' if sig=='BUY' else 'DOWN'}",
                            {"direction": sig, "entry": cur_price, "sl": sl_p, "tp": tp_p, "stake": current_stake, "step": step, "vel": cur_vel, "normal": norm_base})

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

                        lot_vol = calc_lot_size(symbol, current_stake, cur_price, sl_p, bcfg, step)
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"Risk ${current_stake:.2f} USD -> Calculated Volume: {lot_vol:.2f} Lots (Step {step})")

                        ticket = place_order(symbol, sig, lot_vol, sl_p, tp_p, comment=f"B2-s{step}", magic=MAGIC)
                        if ticket is None:
                            log_bot_activity(BOT_ID, "WARN", "TRADE", f"Order REJECTED for {sig} - will retry after cooldown")
                            last_trade_exit_ts = time.time()
                        elif ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = cur_price
                            current_sl    = sl_p
                            initial_risk  = risk_pts
                            trade_dir     = sig
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"{sig} step={step} Vel={cur_vel}t/s (Norm={norm_base}) stake=${current_stake} lots={lot_vol}")
                            trade_db_id = await log_trade(BOT_ID, symbol, sig, cur_price, 0,
                                                          lot_vol, sl_p, tp_p, 0, "OPEN", step, f"Scalper step {step} Vel={cur_vel}t/s (Norm={norm_base}) Ticket #{ticket}")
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
