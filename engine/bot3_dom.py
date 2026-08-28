"""
engine/bot3_dom.py
Bot 3: DOM Liquidity & Momentum Hybrid with full activity logging
"""

import asyncio
import logging
import time
import numpy as np
from engine.core import (
    get_ticks, get_book, get_spread_pips, is_within_trading_hours, get_trading_mode,
    place_order, close_position_partial, get_open_positions, modify_sl,
    log_bot_activity, check_trade_pnl, check_trade_detail, get_account_info,
    get_total_bot_positions, check_account_cap, calc_lot_size, check_anti_cannibalism, check_basket_profit_guard,
    get_ohlcv, calc_atr, pips_to_price, calc_stake_usd, calc_sltp_with_buffer,
)
from engine.state import global_state
from engine.database import log_trade, log_event, update_trade, update_trade_by_ticket

logger = logging.getLogger(__name__)
BOT_ID = 3
MAGIC = 202603

try:
    import MetaTrader5 as mt5
    BOOK_BUY  = mt5.BOOK_TYPE_BUY
    BOOK_SELL = mt5.BOOK_TYPE_SELL
    TF_M5     = mt5.TIMEFRAME_M5
except ImportError:
    BOOK_BUY  = 1
    BOOK_SELL = 2
    TF_M5     = 5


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
            be_enable    = bcfg.get("breakeven_enable", True)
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

            current_stake = calc_stake_usd(bcfg, step, base_stake)

            global_state.update_bot(BOT_ID, current_step=step, current_stake=current_stake)

            # ── 1. Trading Hours ──────────────────────────────────────
            start_h = gcfg.get("Start_Hour_UTC", 10)
            end_h   = gcfg.get("End_Hour_UTC", 23)
            if gcfg.get("Time_Filter_Enable", True) and not is_within_trading_hours(start_h, end_h):
                global_state.set_status(BOT_ID, "IDLE")
                global_state.update_bot(BOT_ID, last_signal=f"Outside trading window ({start_h:02d}-{end_h:02d})")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Outside trading hours ({start_h:02d}-{end_h:02d})")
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
            if spread > max_spread:
                global_state.update_bot(BOT_ID, last_signal=f"Spread {spread:.1f} > cap {max_spread}")
                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Spread {spread:.1f} exceeds cap {max_spread}")
                await asyncio.sleep(interval)
                continue

            # ── 4. Monitor & Manage Open Trade ────────────────────────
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
                            t_dist = trail_mult * initial_risk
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
                        log_bot_activity(BOT_ID, "INFO", "TRADE", f"DOM WIN: PnL=+${last_pnl:.2f} ({reason})")
                        await log_event(BOT_ID, "WIN", f"PnL=+${last_pnl:.2f} | Reason: {reason}")
                        if trade_db_id:
                            await update_trade(trade_db_id, last_pnl, "WIN", exit_price=exit_price, balance_after=acct_bal, close_reason=reason)
                        else:
                            await update_trade_by_ticket(active_ticket, last_pnl, "WIN", exit_price=exit_price, balance_after=acct_bal, close_reason=reason, bot_id=BOT_ID)
                        step = 1
                    else:
                        global_state.record_loss(BOT_ID, last_pnl)
                        log_bot_activity(BOT_ID, "WARN", "TRADE", f"DOM LOSS: PnL=-${abs(last_pnl):.2f} ({reason})")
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

            # ── 5. Order Book & Momentum Check ────────────────────────
            if not in_trade:
                book = get_book(symbol)
                now  = time.time()

                if not book:
                    # Tick Imbalance Fallback when Level 2 DOM is not streamed by broker
                    ticks = get_ticks(symbol, 30)
                    if ticks is not None and len(ticks) >= 10:
                        def _tp(t):
                            try: return float(t['ask']) if hasattr(t, 'dtype') else float(t[2])
                            except Exception: return 0.0
                        prices = [_tp(t) for t in ticks[-10:]]
                        diffs = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
                        up_cnt = sum(1 for d in diffs if d > 0)
                        down_cnt = sum(1 for d in diffs if d < 0)
                        
                        fallback_sig = "BUY" if up_cnt > down_cnt else ("SELL" if down_cnt > up_cnt else None)
                        if fallback_sig:
                            _rates = get_ohlcv(symbol, TF_M5, 30)
                            if _rates is not None and len(_rates) >= 15:
                                _atr = calc_atr(_rates["high"].astype(float), _rates["low"].astype(float), _rates["close"].astype(float), 14)
                                raw_risk = _atr[-1] * 1.5 if len(_atr) > 0 and not np.isnan(_atr[-1]) else 2.0
                            else:
                                raw_risk = 2.0
                            # Use live tick price (not stale history) so SL/TP are correct at execution
                            try:
                                import MetaTrader5 as _mt5_tick
                                _live_tick = _mt5_tick.symbol_info_tick(symbol)
                                cur_p = float(_live_tick.ask) if fallback_sig == "BUY" else float(_live_tick.bid)
                            except Exception:
                                cur_p = prices[-1]
                            sl_p, tp_p, risk_dist = calc_sltp_with_buffer(symbol, fallback_sig, cur_p, raw_risk, target_rr, bcfg, current_stake, step=step, config=config)

                            # Sanity-check: reject if SL/TP are on the wrong side of entry
                            if fallback_sig == "BUY" and (sl_p >= cur_p or tp_p <= cur_p):
                                log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail for BUY: entry={cur_p:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                                await asyncio.sleep(interval)
                                continue
                            if fallback_sig == "SELL" and (sl_p <= cur_p or tp_p >= cur_p):
                                log_bot_activity(BOT_ID, "WARN", "FILTER", f"SL/TP sanity fail for SELL: entry={cur_p:.2f} sl={sl_p:.2f} tp={tp_p:.2f} — skipping")
                                await asyncio.sleep(interval)
                                continue

                            log_bot_activity(BOT_ID, "INFO", "SIGNAL",
                                f"DOM Fallback (Tick Flow) {fallback_sig}! UP={up_cnt}/9 DOWN={down_cnt}/9",
                                {"direction": fallback_sig, "entry": cur_p, "sl": sl_p, "tp": tp_p, "stake": current_stake})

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

                            # ── Anti-Cannibalism Proximity Coordinator ────────
                            if not check_anti_cannibalism(symbol, fallback_sig, cur_p, config, BOT_ID):
                                log_bot_activity(BOT_ID, "WARN", "FILTER", f"Anti-Cannibalism guard: Another bot already open in {fallback_sig} nearby — skipping")
                                await asyncio.sleep(interval)
                                continue

                            lot_vol = calc_lot_size(symbol, current_stake, cur_p, sl_p, bcfg, step)
                            ticket = place_order(symbol, fallback_sig, lot_vol, sl_p, tp_p, comment="B3-DOM-Tick", magic=MAGIC)
                            if ticket:
                                active_ticket = ticket
                                in_trade = True
                                entry_price = cur_p
                                current_sl = sl_p
                                initial_risk = risk_dist
                                trade_dir = fallback_sig
                                breakeven_set = False
                                partial_tp_done = False
                                global_state.update_bot(BOT_ID, open_trades=1, last_signal=f"{fallback_sig} TickFlow risk=${current_stake} ({lot_vol} lots)")
                                trade_db_id = await log_trade(BOT_ID, symbol, fallback_sig, cur_p, 0, lot_vol, sl_p, tp_p, 0, "OPEN", step, f"DOM TickFlow risk=${current_stake} Ticket #{ticket}")
                        else:
                            global_state.update_bot(BOT_ID, last_signal="Tick Flow Neutral — Awaiting DOM/Tick Shift")
                    else:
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
                        if abs(e.volume - old_vol) > old_vol * 0.8 and (now - first_seen) < 1.0:
                            del book_history[key]
                        else:
                            book_history[key] = (e.volume, first_seen)

                stable_bid_vol = sum(
                    vol for price, (vol, ts) in book_history.items()
                    if any(abs(e.price - price) < 0.001 for e in bids) and (now - ts) >= 0.8
                )
                stable_ask_vol = sum(
                    vol for price, (vol, ts) in book_history.items()
                    if any(abs(e.price - price) < 0.001 for e in asks) and (now - ts) >= 0.8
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

                        # Safety checks
                        allow_hedging = bcfg.get("allow_hedging", False)
                        if not allow_hedging and open_tickets:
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

                        # ── Anti-Cannibalism Proximity Coordinator ────────
                        if not check_anti_cannibalism(symbol, "BUY", bids[0].price, config, BOT_ID):
                            log_bot_activity(BOT_ID, "WARN", "FILTER", "Anti-Cannibalism guard: Another bot already open in BUY nearby — skipping")
                            await asyncio.sleep(interval)
                            continue

                        lot_vol = calc_lot_size(symbol, current_stake, bids[0].price, sl_p, bcfg, step)
                        ticket = place_order(symbol, "BUY", lot_vol, sl_p, tp_p, comment="B3-DOM", magic=MAGIC)
                        if ticket is None:
                            log_bot_activity(BOT_ID, "WARN", "TRADE", "Order REJECTED for BUY DOM - retrying after cooldown")
                            last_trade_exit_ts = time.time()
                        elif ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = bids[0].price
                            current_sl    = sl_p
                            initial_risk  = risk_dist
                            trade_dir     = "BUY"
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"BUY DOM Ratio={ratio:.2f} risk=${current_stake} ({lot_vol} lots)")
                            trade_db_id = await log_trade(BOT_ID, symbol, "BUY", bids[0].price, 0,
                                                          lot_vol, sl_p, tp_p, 0, "OPEN", step, f"DOM ratio {ratio:.2f} | risk=${current_stake} Ticket #{ticket}")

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

                        # Safety checks
                        allow_hedging = bcfg.get("allow_hedging", False)
                        if not allow_hedging and open_tickets:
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

                        # ── Anti-Cannibalism Proximity Coordinator ────────
                        if not check_anti_cannibalism(symbol, "SELL", asks[0].price, config, BOT_ID):
                            log_bot_activity(BOT_ID, "WARN", "FILTER", "Anti-Cannibalism guard: Another bot already open in SELL nearby — skipping")
                            await asyncio.sleep(interval)
                            continue

                        lot_vol = calc_lot_size(symbol, current_stake, asks[0].price, sl_p, bcfg, step)
                        ticket = place_order(symbol, "SELL", lot_vol, sl_p, tp_p, comment="B3-DOM", magic=MAGIC)
                        if ticket is None:
                            log_bot_activity(BOT_ID, "WARN", "TRADE", "Order REJECTED for SELL DOM - retrying after cooldown")
                            last_trade_exit_ts = time.time()
                        elif ticket:
                            active_ticket = ticket
                            in_trade      = True
                            entry_price   = asks[0].price
                            current_sl    = sl_p
                            initial_risk  = risk_dist
                            trade_dir     = "SELL"
                            breakeven_set = False
                            partial_tp_done = False
                            global_state.update_bot(BOT_ID, open_trades=1,
                                last_signal=f"SELL DOM InvRatio={inv_ratio:.2f} risk=${current_stake} ({lot_vol} lots)")
                            trade_db_id = await log_trade(BOT_ID, symbol, "SELL", asks[0].price, 0,
                                                          lot_vol, sl_p, tp_p, 0, "OPEN", step, f"DOM inv-ratio {inv_ratio:.2f} | risk=${current_stake} Ticket #{ticket}")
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
