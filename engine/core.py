"""
engine/core.py
Shared utilities: MT5 connection, tick/OHLCV fetching, ATR/SMA calculation,
time filtering, spread checking, and order management.
Supports both real MT5 and paper trading mode.
"""

import logging
import os
import time
from datetime import datetime, timezone, timedelta
from typing import Optional

import numpy as np

try:
    import MetaTrader5 as mt5
    MT5_AVAILABLE = True
except ImportError:
    MT5_AVAILABLE = False

from engine.paper import paper_engine, PaperEngine

logger = logging.getLogger(__name__)

TRADING_MODE = "paper"
_last_connect_attempt = 0
RECONNECT_INTERVAL = 30  # seconds between reconnect attempts
_active_session_id: int = 0


def set_active_session_id(session_id: int):
    """Store the current active trading session id (used by database.log_trade)."""
    global _active_session_id
    _active_session_id = int(session_id)


def get_active_session_id() -> int:
    """Return the current active trading session id."""
    return _active_session_id

MT5_PATHS = [
    r"C:\Program Files\MetaTrader 5\terminal64.exe",
    r"C:\Program Files (x86)\MetaTrader 5\terminal64.exe",
    os.path.expandvars(r"%LOCALAPPDATA%\Programs\MetaTrader 5\terminal64.exe"),
]


def connect_mt5(config: dict) -> bool:
    global TRADING_MODE, _last_connect_attempt
    if not MT5_AVAILABLE:
        logger.warning("MetaTrader5 not available - PAPER mode.")
        TRADING_MODE = "paper"
        return False

    # Don't hammer MT5 with reconnect attempts every loop
    now = time.time()
    if now - _last_connect_attempt < RECONNECT_INTERVAL:
        return TRADING_MODE == "mt5"
    _last_connect_attempt = now

    active_id = config.get("active_account", "demo1")
    accounts = config.get("accounts", [])
    acct = next((a for a in accounts if a.get("id") == active_id), {})
    login    = acct.get("mt5_login", 0)
    password = acct.get("mt5_password", "")
    server   = acct.get("mt5_server", "")

    initialized = mt5.initialize()
    if not initialized:
        for path in MT5_PATHS:
            if os.path.exists(path):
                logger.info(f"Attempting MT5 init via path: {path}")
                initialized = mt5.initialize(path=path)
                if initialized:
                    break

    if not initialized:
        logger.warning(f"MT5 init failed: {mt5.last_error()} - PAPER mode.")
        TRADING_MODE = "paper"
        return False

    if login and password and server:
        authorized = mt5.login(login=int(login), password=str(password), server=str(server))
        if not authorized:
            logger.error(f"MT5 login failed {login}@{server}: {mt5.last_error()}")
            TRADING_MODE = "paper"
            return False
        logger.info(f"MT5 logged in: {login}@{server}")
        TRADING_MODE = "mt5"
        return True

    TRADING_MODE = "mt5"
    return True


def shutdown_mt5():
    if MT5_AVAILABLE and TRADING_MODE == "mt5":
        mt5.shutdown()


def get_trading_mode() -> str:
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
    global_state.log_activity(bot_id, level, category, message, details)


def check_trade_pnl(ticket: int) -> float:
    """Check PnL of a closed trade. Works in both MT5 and paper mode."""
    if TRADING_MODE == "paper":
        return paper_engine.get_closed_trade_pnl(ticket)
    try:
        from datetime import timedelta
        deals = mt5.history_deals_get(
            datetime.now(timezone.utc) - timedelta(hours=72),
            datetime.now(timezone.utc) + timedelta(days=1),
        )
        if deals:
            out_deal = next(
                (d for d in reversed(deals)
                 if (getattr(d, 'position_id', None) == ticket or getattr(d, 'order', None) == ticket or getattr(d, 'ticket', None) == ticket)
                 and getattr(d, 'entry', 0) in (1, 2)),
                None
            )
            if out_deal is not None:
                return float(out_deal.profit) + float(getattr(out_deal, 'swap', 0)) + float(getattr(out_deal, 'commission', 0))
    except Exception:
        pass
    return 0.0


def check_trade_detail(ticket: int) -> dict:
    """Check detailed PnL, exit price, and exit reason of a closed trade.
    Retries up to 3 times with 1s delay to handle MT5 deal settlement lag."""
    if TRADING_MODE == "paper":
        pnl = paper_engine.get_closed_trade_pnl(ticket)
        reason = "TAKE PROFIT 🎯" if pnl >= 0 else "STOPPED OUT 🛑"
        return {"found": True, "pnl": pnl, "exit_price": 0.0, "reason": reason}
    import time as _time
    from datetime import timedelta
    for attempt in range(4):  # Try up to 4 times (0, 1s, 2s, 3s delays)
        try:
            deals = mt5.history_deals_get(
                datetime.now(timezone.utc) - timedelta(hours=72),
                datetime.now(timezone.utc) + timedelta(days=1),
            )
            if deals:
                # Match position_id, order ticket, OR deal ticket
                out_deal = next(
                    (d for d in reversed(deals)
                     if (getattr(d, 'position_id', None) == ticket or getattr(d, 'order', None) == ticket or getattr(d, 'ticket', None) == ticket)
                     and getattr(d, 'entry', 0) in (1, 2)),
                    None
                )
                if out_deal is not None:
                    pnl = float(out_deal.profit) + float(getattr(out_deal, 'swap', 0)) + float(getattr(out_deal, 'commission', 0))
                    price = float(out_deal.price)
                    comment = str(getattr(out_deal, "comment", "")).lower()
                    # Only label TAKE PROFIT/STOP when the SL/TP keyword is in the
                    # deal comment; a profitable close without it is a manual close,
                    # not a TP hit.
                    if "tp" in comment:
                        reason = "TAKE PROFIT 🎯"
                    elif "sl" in comment or "stop" in comment:
                        reason = "STOPPED OUT 🛑"
                    else:
                        reason = "CLOSED ✋"
                    return {"found": True, "pnl": pnl, "exit_price": price, "reason": reason}
        except Exception:
            pass
        if attempt < 3:
            _time.sleep(1.0)  # Wait 1s for MT5 to settle the deal in history
    return {"found": False, "pnl": 0.0, "exit_price": 0.0, "reason": "CLOSED"}


def get_total_bot_positions(symbol: str = "") -> int:
    """Count all open positions with our magic number across all bots."""
    positions = get_open_positions(symbol)
    return sum(1 for p in positions if getattr(p, "magic", 0) == 202600)


def check_account_cap(config: dict) -> bool:
    """Check if account equity is still within safe trading limits."""
    cap = config.get("global", {}).get("Account_Cap", 100.0)
    acct = get_account_info()
    equity = acct.get("equity", 0.0)
    # Stop trading if equity drops below 20% of the account cap
    return equity >= cap * 0.2


def get_ticks(symbol: str, n: int = 100):
    if TRADING_MODE == "paper":
        return paper_engine.get_tick_data(symbol, n)
    if not MT5_AVAILABLE:
        return None
    return mt5.copy_ticks_from(symbol, datetime.now(timezone.utc), n, mt5.COPY_TICKS_ALL)


def get_ohlcv(symbol: str, timeframe, n: int = 200):
    if TRADING_MODE == "paper":
        return paper_engine.get_ohlcv(symbol, timeframe, n)
    if not MT5_AVAILABLE:
        return None
    return mt5.copy_rates_from_pos(symbol, timeframe, 0, n)


def get_book(symbol: str):
    if TRADING_MODE == "paper":
        return paper_engine.get_book(symbol)
    if not MT5_AVAILABLE:
        return []
    if not mt5.market_book_add(symbol):
        return []
    book = mt5.market_book_get(symbol)
    return list(book) if book else []


def calc_atr(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14) -> np.ndarray:
    n = len(closes)
    if n < period + 1:
        return np.full(n, np.nan)
    tr = np.zeros(n)
    tr[0] = highs[0] - lows[0]
    for i in range(1, n):
        tr[i] = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
    atr = np.full(n, np.nan)
    atr[period - 1] = np.mean(tr[:period])
    for i in range(period, n):
        atr[i] = (atr[i - 1] * (period - 1) + tr[i]) / period
    return atr


def calc_sma(values: np.ndarray, period: int) -> np.ndarray:
    result = np.full(len(values), np.nan)
    for i in range(period - 1, len(values)):
        result[i] = np.mean(values[i - period + 1 : i + 1])
    return result


def calc_ema(values: np.ndarray, period: int) -> np.ndarray:
    n = len(values)
    if n < period:
        return np.full(n, np.nan)
    ema = np.full(n, np.nan)
    ema[period - 1] = np.mean(values[:period])
    multiplier = 2.0 / (period + 1)
    for i in range(period, n):
        ema[i] = (values[i] - ema[i - 1]) * multiplier + ema[i - 1]
    return ema


def calc_adx(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n = len(closes)
    if n < period * 2:
        return np.full(n, np.nan), np.full(n, np.nan), np.full(n, np.nan)

    tr = np.zeros(n)
    plus_dm = np.zeros(n)
    minus_dm = np.zeros(n)

    for i in range(1, n):
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]

        plus_dm[i] = up_move if (up_move > down_move and up_move > 0) else 0.0
        minus_dm[i] = down_move if (down_move > up_move and down_move > 0) else 0.0
        tr[i] = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))

    smooth_tr = np.full(n, np.nan)
    smooth_pdm = np.full(n, np.nan)
    smooth_mdm = np.full(n, np.nan)

    smooth_tr[period] = np.sum(tr[1:period + 1])
    smooth_pdm[period] = np.sum(plus_dm[1:period + 1])
    smooth_mdm[period] = np.sum(minus_dm[1:period + 1])

    for i in range(period + 1, n):
        smooth_tr[i] = smooth_tr[i - 1] - (smooth_tr[i - 1] / period) + tr[i]
        smooth_pdm[i] = smooth_pdm[i - 1] - (smooth_pdm[i - 1] / period) + plus_dm[i]
        smooth_mdm[i] = smooth_mdm[i - 1] - (smooth_mdm[i - 1] / period) + minus_dm[i]

    plus_di = 100.0 * (smooth_pdm / np.where(smooth_tr == 0, 1e-9, smooth_tr))
    minus_di = 100.0 * (smooth_mdm / np.where(smooth_tr == 0, 1e-9, smooth_tr))

    dx = 100.0 * np.abs(plus_di - minus_di) / np.where((plus_di + minus_di) == 0, 1e-9, plus_di + minus_di)

    adx = np.full(n, np.nan)
    adx_start = period * 2
    if n > adx_start:
        adx[adx_start] = np.mean(dx[period:adx_start + 1])
        for i in range(adx_start + 1, n):
            adx[i] = (adx[i - 1] * (period - 1) + dx[i]) / period

    return adx, plus_di, minus_di


_cached_broker_offset_sec: int = 0
_cached_broker_offset_ts: float = 0.0


def get_broker_offset_sec() -> int:
    """Calculate the offset in seconds between MT5 broker server time and UTC."""
    global _cached_broker_offset_sec, _cached_broker_offset_ts
    now = time.time()
    if now - _cached_broker_offset_ts < 30.0:
        return _cached_broker_offset_sec
    if TRADING_MODE == "mt5" and MT5_AVAILABLE:
        try:
            tk = mt5.symbol_info_tick("XAUUSD")
            if tk and tk.time:
                now_utc_ts = datetime.now(timezone.utc).timestamp()
                _cached_broker_offset_sec = round((tk.time - now_utc_ts) / 3600.0) * 3600
                _cached_broker_offset_ts = now
        except Exception:
            pass
    return _cached_broker_offset_sec


def get_broker_time() -> datetime:
    """Return the current datetime in Broker Server Time."""
    offset = get_broker_offset_sec()
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(seconds=offset)


def is_within_trading_hours(start_h: int, end_h: int) -> bool:
    """Check trading hours based on Broker Server Time."""
    now_h = get_broker_time().hour
    return start_h <= now_h < end_h


def get_spread_pips(symbol: str) -> float:
    if TRADING_MODE == "paper":
        return paper_engine.get_spread_pips(symbol)
    if not MT5_AVAILABLE:
        return 0.0
    info = mt5.symbol_info(symbol)
    if info is None:
        return 0.0
    return info.spread / 10.0


def pips_to_price(symbol: str, pips: float) -> float:
    """Convert pips to exact price distance for any symbol (Gold or Forex)."""
    if "XAU" in symbol.upper() or "GOLD" in symbol.upper():
        return pips * 0.10  # 1 pip = $0.10 on XAUUSD
    if TRADING_MODE == "mt5" and MT5_AVAILABLE:
        info = mt5.symbol_info(symbol)
        if info is not None:
            digits = info.digits
            point = info.point
            multiplier = 10.0 if digits in (3, 5) else 1.0
            return pips * point * multiplier
    return pips * 0.00010  # Default Forex 5-decimal pip size


def calc_stake_usd(bcfg: dict, step: int, default_base: float = 0.50) -> float:
    """
    Calculate USD risk stake dynamically:
    - If risk_pct_enable is True: stake_usd = (account_equity * risk_pct / 100)
    - Else: stake_usd = base_stake (fixed USD)
    - Applies Martingale multiplier on recovery steps.
    """
    use_pct = bcfg.get("risk_pct_enable", False)
    pct_val = bcfg.get("risk_pct", 1.0)  # Default 1% per trade
    base_stake = bcfg.get("base_stake", default_base)
    use_mart = bcfg.get("use_martingale", False)
    mart_mult = bcfg.get("martingale_multiplier", 1.4)
    max_steps = bcfg.get("max_recovery_steps", 8)

    acct = get_account_info()
    equity = acct.get("equity", 100.0)

    if use_pct:
        calculated_base = round((equity * (pct_val / 100.0)), 2)
        calculated_base = max(0.10, calculated_base)  # Min $0.10 risk
    else:
        calculated_base = base_stake

    effective_step = min(step, max_steps)
    if use_mart and effective_step > 1:
        stake_usd = round(calculated_base * (mart_mult ** (effective_step - 1)), 2)
    else:
        stake_usd = calculated_base

    return stake_usd


def calc_dynamic_compressed_sl(raw_risk_dist: float, step: int, config: dict = None) -> float:
    """
    Inverse lot/step loss protection:
    As recovery step / lot size increases, dynamically compresses the SL distance (closer to entry)
    so that higher-step trades do not incur outsized catastrophic dollar losses.
    """
    if config is None:
        return raw_risk_dist
    gcfg = config.get("global", {})
    if not gcfg.get("dynamic_sl_compression_enable", False):
        return raw_risk_dist
    if step <= 1:
        return raw_risk_dist

    exponent = float(gcfg.get("sl_compression_exponent", 0.6))
    min_sl_dist = float(gcfg.get("min_sl_distance_pts", 1.2))

    # Compression factor: step 2 -> (1/2)^gamma, step 3 -> (1/3)^gamma, etc.
    compression_factor = (1.0 / float(step)) ** exponent
    compressed_dist = raw_risk_dist * compression_factor
    return max(compressed_dist, min_sl_dist)


def calc_sltp_with_buffer(symbol: str, direction: str, entry_price: float,
                         raw_risk_dist: float, target_rr: float, bcfg: dict,
                         stake_usd: float = 0.0, step: int = 1, config: dict = None) -> tuple[float, float, float]:
    """
    Calculate SL & TP with spread buffer and broker digit precision rounding.
    Supports dynamic loss protection compression on higher recovery steps.
    If stake_usd > 0, ensures SL distance does not exceed stake_usd limit at minimum lot size.
    Returns (sl_price, tp_price, effective_risk_dist).
    """
    # Apply dynamic SL compression if enabled in global config
    if config is not None and step > 1:
        raw_risk_dist = calc_dynamic_compressed_sl(raw_risk_dist, step, config)

    spread_pips = get_spread_pips(symbol)
    spread_mult = bcfg.get("spread_buffer_multiplier", 1.2)
    extra_buffer_pips = bcfg.get("extra_buffer_pips", 0.5)

    total_buffer_pips = (spread_pips * spread_mult) + extra_buffer_pips
    buffer_price = pips_to_price(symbol, total_buffer_pips)

    contract_size = 100.0 if ("XAU" in symbol.upper() or "GOLD" in symbol.upper()) else 100000.0
    vol_min = 0.01
    if TRADING_MODE == "mt5" and MT5_AVAILABLE:
        info = mt5.symbol_info(symbol)
        if info is not None:
            if info.trade_contract_size > 0: contract_size = info.trade_contract_size
            if info.volume_min > 0: vol_min = info.volume_min

    if stake_usd > 0:
        max_sl_dist = stake_usd / (vol_min * contract_size)
        if raw_risk_dist > max_sl_dist:
            raw_risk_dist = max_sl_dist

    effective_risk_dist = raw_risk_dist + buffer_price
    tp_dist = target_rr * effective_risk_dist

    if direction == "BUY":
        sl_price = entry_price - effective_risk_dist
        tp_price = entry_price + tp_dist
    else:
        sl_price = entry_price + effective_risk_dist
        tp_price = entry_price - tp_dist

    digits = 2
    if TRADING_MODE == "mt5" and MT5_AVAILABLE:
        info = mt5.symbol_info(symbol)
        if info is not None:
            digits = info.digits

    sl_price = round(sl_price, digits)
    tp_price = round(tp_price, digits)
    return sl_price, tp_price, effective_risk_dist


MAGIC_BOT_MAP = {
    202601: (1, "Bot 1: Breakout Trend"),
    202602: (2, "Bot 2: Capped Scalper"),
    202603: (3, "Bot 3: DOM Hybrid"),
    202604: (4, "Bot 4: Volatility Flow"),
    202605: (5, "Bot 5: FVG Sweep"),
}


def get_filling_mode(symbol: str) -> int:
    """Auto-detect broker's supported order filling mode (FOK, IOC, or RETURN)."""
    if not MT5_AVAILABLE or TRADING_MODE == "paper":
        return 0
    info = mt5.symbol_info(symbol)
    if info is None:
        return mt5.ORDER_FILLING_RETURN
    filling = info.filling_mode
    # Use raw bit values: FOK=1, IOC=2 (SYMBOL_FILLING_FOK/IOC not in all MT5 versions)
    FOK_BIT = 1
    IOC_BIT = 2
    if filling & FOK_BIT:
        return mt5.ORDER_FILLING_FOK
    elif filling & IOC_BIT:
        return mt5.ORDER_FILLING_IOC
    else:
        return mt5.ORDER_FILLING_RETURN


def calc_lot_size(symbol: str, risk_usd: float, entry_price: float, sl_price: float, bcfg: dict = None, step: int = 1) -> float:
    """
    Convert USD risk amount (e.g. $5.00) or discrete sequence into standard lot size.
    If bcfg has use_discrete_lot_steps=True:
        Uses discrete lot progression [0.01, 0.02, 0.03, 0.05, 0.08] to avoid small-lot rounding trap.
    Else:
        Calculates dynamic lot size = risk_usd / (sl_dist * contract_size).
    Enforces broker volume_min, volume_max, and volume_step.
    """
    vol_min = 0.01
    vol_max = 100.0
    vol_step = 0.01
    contract_size = 100.0  # Default for XAUUSD (100 oz per lot)

    if TRADING_MODE == "mt5" and MT5_AVAILABLE:
        info = mt5.symbol_info(symbol)
        if info is not None:
            if info.trade_contract_size > 0:
                contract_size = info.trade_contract_size
            if info.volume_min > 0:
                vol_min = info.volume_min
            if info.volume_max > 0:
                vol_max = info.volume_max
            if info.volume_step > 0:
                vol_step = info.volume_step

    # 1. Discrete Lot Stepping (if enabled in bot config)
    if bcfg and bcfg.get("use_discrete_lot_steps", True):
        seq = bcfg.get("discrete_lot_sequence", [0.01, 0.02, 0.03, 0.05, 0.08])
        if seq and len(seq) > 0:
            idx = min(max(0, step - 1), len(seq) - 1)
            lots = float(seq[idx])
            # Martingale: scale the discrete lot by the multiplier so the
            # configured multiplier actually drives recovery sizing (matching
            # calc_stake_usd), instead of being dead against the fixed sequence.
            if bcfg.get("use_martingale", False):
                mart = float(bcfg.get("martingale_multiplier", 1.4))
                lots = round(lots * (mart ** (step - 1)), 2)
            lots = max(vol_min, min(vol_max, lots))
            return round(lots, 2)

    # 2. Dynamic Risk-Based Lot Sizing
    sl_dist = abs(entry_price - sl_price)
    if sl_dist <= 1e-5:
        sl_dist = 2.0  # Fallback distance ($2.00 for XAUUSD)

    raw_lots = risk_usd / (sl_dist * contract_size)
    steps = round(raw_lots / vol_step)
    lots = steps * vol_step
    lots = max(vol_min, min(vol_max, lots))
    return round(lots, 2)


def check_anti_cannibalism(symbol: str, direction: str, entry_price: float, config: dict, calling_bot_id: int) -> bool:
    """
    Ensures multiple bots do not open positions in the same direction too close to each other.
    If anti_cannibalism_enable is True and another bot holds an active position within
    anti_cannibalism_distance_pts, returns False (blocked).
    """
    gcfg = config.get("global", {})
    if not gcfg.get("anti_cannibalism_enable", True):
        return True

    min_dist = float(gcfg.get("anti_cannibalism_distance_pts", 3.0))
    positions = get_open_positions(symbol)
    for p in positions:
        p_magic = getattr(p, "magic", 0)
        bot_id = MAGIC_BOT_MAP.get(p_magic, (0, ""))[0]
        # Only check positions held by OTHER bots
        if bot_id != calling_bot_id and bot_id > 0:
            p_type = "BUY" if getattr(p, "type", 0) == 0 else "SELL"
            p_price = getattr(p, "price_open", 0.0)
            if p_type == direction and abs(entry_price - p_price) < min_dist:
                return False
    return True


def place_order(symbol: str, order_type: str, volume: float, sl: float, tp: float, comment: str = "", magic: int = 202600) -> Optional[int]:
    if TRADING_MODE == "paper":
        return paper_engine.place_order(symbol, order_type, volume, sl, tp, comment, magic)
    if not MT5_AVAILABLE:
        logger.info(f"[DEMO] {order_type} {volume} {symbol} SL={sl} TP={tp} | {comment} magic={magic}")
        return None
    tick = mt5.symbol_info_tick(symbol)
    if tick is None:
        return None
    price = tick.ask if order_type == "BUY" else tick.bid
    mt5_type = mt5.ORDER_TYPE_BUY if order_type == "BUY" else mt5.ORDER_TYPE_SELL
    filling_mode = get_filling_mode(symbol)
    request = {
        "action": mt5.TRADE_ACTION_DEAL, "symbol": symbol, "volume": float(volume),
        "type": mt5_type, "price": price, "sl": float(sl), "tp": float(tp),
        "deviation": 20, "magic": magic, "comment": comment[:31],
        "type_time": mt5.ORDER_TIME_GTC, "type_filling": filling_mode,
    }
    result = mt5.order_send(request)
    if result is None or result.retcode != mt5.TRADE_RETCODE_DONE:
        err = str(result) if result else "No response"
        logger.error(f"Order failed: {err}")
        log_bot_activity(0, "ERROR", "TRADE", f"Order rejected: {err}", {"type": order_type, "vol": volume, "magic": magic})
        return None
    log_bot_activity(0, "INFO", "TRADE", f"{order_type} {volume} {symbol} @{price:.2f} SL={sl:.2f} TP={tp:.2f}", {"ticket": result.order, "comment": comment, "magic": magic})
    return result.order


def close_position(ticket: int) -> bool:
    if TRADING_MODE == "paper":
        return paper_engine.close_position(ticket)
    if not MT5_AVAILABLE:
        return True
    position = mt5.positions_get(ticket=ticket)
    if not position:
        return False
    pos = position[0]
    tick = mt5.symbol_info_tick(pos.symbol)
    price = tick.bid if pos.type == mt5.POSITION_TYPE_BUY else tick.ask
    mt5_type = mt5.ORDER_TYPE_SELL if pos.type == mt5.POSITION_TYPE_BUY else mt5.ORDER_TYPE_BUY
    filling_mode = get_filling_mode(pos.symbol)
    request = {
        "action": mt5.TRADE_ACTION_DEAL, "position": ticket, "symbol": pos.symbol,
        "volume": pos.volume, "type": mt5_type, "price": price, "deviation": 20,
        "magic": pos.magic, "comment": "close",
        "type_time": mt5.ORDER_TIME_GTC, "type_filling": filling_mode,
    }
    result = mt5.order_send(request)
    return result is not None and result.retcode == mt5.TRADE_RETCODE_DONE


def close_position_partial(ticket: int, close_volume: float) -> bool:
    if TRADING_MODE == "paper":
        return paper_engine.close_position_partial(ticket, close_volume)
    if not MT5_AVAILABLE:
        logger.info(f"[DEMO] Partial close ticket={ticket} vol={close_volume}")
        return True
    position = mt5.positions_get(ticket=ticket)
    if not position:
        return False
    pos = position[0]
    tick = mt5.symbol_info_tick(pos.symbol)
    price = tick.bid if pos.type == mt5.POSITION_TYPE_BUY else tick.ask
    mt5_type = mt5.ORDER_TYPE_SELL if pos.type == mt5.POSITION_TYPE_BUY else mt5.ORDER_TYPE_BUY
    filling_mode = get_filling_mode(pos.symbol)
    request = {
        "action": mt5.TRADE_ACTION_DEAL, "position": ticket, "symbol": pos.symbol,
        "volume": close_volume, "type": mt5_type, "price": price, "deviation": 20,
        "magic": pos.magic, "comment": "partial_tp",
        "type_time": mt5.ORDER_TIME_GTC, "type_filling": filling_mode,
    }
    result = mt5.order_send(request)
    return result is not None and result.retcode == mt5.TRADE_RETCODE_DONE


def get_open_positions(symbol: str = "") -> list:
    if TRADING_MODE == "paper":
        return paper_engine.get_positions(symbol)
    if not MT5_AVAILABLE:
        return []
    positions = mt5.positions_get(symbol=symbol) if symbol else mt5.positions_get()
    return list(positions) if positions else []


def calc_duration_str(open_ts_str: str, exit_ts_str: str = "") -> str:
    """
    Calculate human readable duration string (e.g. '2m 14s', '1h 05m', '45s').
    Works with ISO strings or YYYY-MM-DD HH:MM:SS strings.
    """
    if not open_ts_str:
        return "—"
    try:
        open_clean = open_ts_str.replace("T", " ")[:19]
        dt_open = datetime.strptime(open_clean, "%Y-%m-%d %H:%M:%S")
        if exit_ts_str and "LIVE" not in exit_ts_str and exit_ts_str != "—":
            exit_clean = exit_ts_str.replace("T", " ")[:19]
            dt_close = datetime.strptime(exit_clean, "%Y-%m-%d %H:%M:%S")
        else:
            # Use current broker time
            dt_close = get_broker_time().replace(tzinfo=None)

        secs = max(0, int((dt_close - dt_open).total_seconds()))
        if secs < 60:
            return f"{secs}s"
        elif secs < 3600:
            m = secs // 60
            s = secs % 60
            return f"{m}m {s:02d}s"
        else:
            h = secs // 3600
            m = (secs % 3600) // 60
            return f"{h}h {m:02d}m"
    except Exception:
        return "—"


def get_live_positions_detail() -> list:
    if TRADING_MODE == "paper":
        return [p.to_dict() for p in paper_engine.get_positions()]
    if not MT5_AVAILABLE:
        return []
    positions = mt5.positions_get()
    if not positions:
        return []

    res = []
    for p in positions:
        direction = "BUY" if p.type == mt5.POSITION_TYPE_BUY else "SELL"
        magic = getattr(p, "magic", 202600)
        comment = getattr(p, "comment", "")

        # Identify bot by magic number or comment prefix
        bot_id, bot_name = MAGIC_BOT_MAP.get(magic, (0, "Manual / Unknown"))
        if bot_id == 0:
            if comment.startswith("B1"):
                bot_id, bot_name = (1, "Bot 1: Breakout Trend")
            elif comment.startswith("B2"):
                bot_id, bot_name = (2, "Bot 2: Capped Scalper")
            elif comment.startswith("B3"):
                bot_id, bot_name = (3, "Bot 3: DOM Hybrid")
            elif comment.startswith("B4"):
                bot_id, bot_name = (4, "Bot 4: Volatility Flow")
            elif comment.startswith("B5"):
                bot_id, bot_name = (5, "Bot 5: FVG Sweep")

        # Format position time directly from MT5 broker server epoch timestamp
        dt_broker = datetime.fromtimestamp(p.time, timezone.utc)
        open_time_full = dt_broker.strftime("%Y-%m-%d %H:%M:%S")
        time_str = dt_broker.strftime("%H:%M:%S")
        duration_str = calc_duration_str(open_time_full, "")

        res.append({
            "ticket": p.ticket,
            "bot_id": bot_id,
            "bot_name": bot_name,
            "time": time_str,
            "open_time": open_time_full,
            "close_time": "🟢 LIVE",
            "duration": duration_str,
            "symbol": p.symbol, "type": direction,
            "volume": round(p.volume, 2), "price_open": round(p.price_open, 2),
            "price_current": round(p.price_current, 2), "sl": round(p.sl, 2),
            "tp": round(p.tp, 2), "profit": round(p.profit, 2),
            "swap": round(p.swap, 2), "comment": comment, "magic": magic
        })
    return res


def modify_sl(ticket: int, new_sl: float) -> bool:
    if TRADING_MODE == "paper":
        return paper_engine.modify_sl(ticket, new_sl)
    if not MT5_AVAILABLE:
        return True
    position = mt5.positions_get(ticket=ticket)
    if not position:
        return False
    pos = position[0]
    digits = 2
    sym_info = mt5.symbol_info(pos.symbol)
    if sym_info is not None:
        digits = sym_info.digits
    rounded_sl = round(float(new_sl), digits)
    request = {"action": mt5.TRADE_ACTION_SLTP, "position": ticket, "sl": rounded_sl, "tp": float(pos.tp)}
    result = mt5.order_send(request)
    return result is not None and result.retcode == mt5.TRADE_RETCODE_DONE


def get_account_info() -> dict:
    if TRADING_MODE == "paper":
        return paper_engine.get_account_info()
    if not MT5_AVAILABLE:
        return {"balance": 100.0, "equity": 100.0, "margin": 0.0, "free_margin": 100.0, "margin_level": 0.0, "floating_profit": 0.0, "currency": "USD"}
    info = mt5.account_info()
    if info is None:
        return {"balance": 100.0, "equity": 100.0, "margin": 0.0, "free_margin": 100.0, "margin_level": 0.0, "floating_profit": 0.0, "currency": "USD"}
    margin_lvl = (info.equity / info.margin * 100) if info.margin and info.margin > 0 else 0.0
    return {
        "balance": round(info.balance, 2), "equity": round(info.equity, 2),
        "margin": round(info.margin, 2), "free_margin": round(info.margin_free, 2),
        "margin_level": round(margin_lvl, 1), "floating_profit": round(info.equity - info.balance, 2),
        "currency": info.currency or "USD"
    }


_peak_basket_pnl = 0.0

def check_basket_profit_guard(config: dict) -> dict:
    """
    Basket Profit Target & Trailing Basket Profit Lock Guard:
    Monitors cumulative floating P&L across all active open positions across ALL bots.
    If basket_tp_enable is True and floating P&L reaches target USD, or if
    basket_trail_enable is True and profit drops from peak, liquidates ALL open positions immediately!
    """
    global _peak_basket_pnl
    gcfg = config.get("global", {})
    basket_tp_enable = gcfg.get("basket_tp_enable", False)
    basket_tp_target = float(gcfg.get("basket_tp_target_usd", 15.0))
    basket_trail_enable = gcfg.get("basket_trail_enable", False)
    basket_trail_lock_pct = float(gcfg.get("basket_trail_lock_pct", 70.0))

    positions = get_open_positions()
    if not positions:
        _peak_basket_pnl = 0.0
        return {"action": "NONE", "floating_pnl": 0.0}

    floating_pnl = sum(getattr(p, "profit", 0.0) for p in positions)

    if floating_pnl > _peak_basket_pnl:
        _peak_basket_pnl = floating_pnl

    # 1. Hard Basket Target Profit ($)
    if basket_tp_enable and floating_pnl >= basket_tp_target:
        log_bot_activity(0, "INFO", "TRADE", f"🎯 BASKET TP TARGET REACHED: Floating P&L=+${floating_pnl:.2f} >= target ${basket_tp_target:.2f} — Liquidating all positions!")
        for p in positions:
            close_position(p.ticket)
        _peak_basket_pnl = 0.0
        return {"action": "CLOSED_BASKET_TP", "floating_pnl": floating_pnl}

    # 2. Trailing Basket Profit Lock
    if basket_trail_enable and _peak_basket_pnl >= (basket_tp_target * 0.4):
        # We can trail by fixed USD distance or percentage
        trail_dist = float(gcfg.get("basket_trail_distance_usd", 0.0))
        if trail_dist > 0:
            lock_threshold = _peak_basket_pnl - trail_dist
        else:
            lock_threshold = _peak_basket_pnl * (basket_trail_lock_pct / 100.0)

        if floating_pnl < lock_threshold and lock_threshold > 0:
            log_bot_activity(0, "INFO", "TRADE", f"🛡️ TRAILING BASKET PROFIT LOCK: Peak +${_peak_basket_pnl:.2f} dropped to +${floating_pnl:.2f} (< lock ${lock_threshold:.2f}) — Liquidating all positions!")
            for p in positions:
                close_position(p.ticket)
            _peak_basket_pnl = 0.0
            return {"action": "CLOSED_BASKET_TRAIL", "floating_pnl": floating_pnl}

    return {"action": "MONITORING", "floating_pnl": floating_pnl, "peak_pnl": _peak_basket_pnl}
