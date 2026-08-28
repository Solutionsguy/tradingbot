"""
engine/backtest.py
Robust backtesting engine with:
- CSV-based data loading (fast, no MT5 dependency)
- MT5 fallback when CSV not available
- Timeframe selection per bot
- Custom parameter overrides
- Comprehensive metrics (Sharpe, Sortino, CAGR, Calmar, expectancy, streaks)
- Monte Carlo simulation
- Multi-period comparison
"""

import logging
import os
import random
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import numpy as np

from engine.core import calc_atr, calc_sma

logger = logging.getLogger(__name__)

try:
    import MetaTrader5 as mt5
    MT5_AVAILABLE = True
except ImportError:
    MT5_AVAILABLE = False

# Local CSV data directory
DATA_DIR = Path(__file__).parent.parent / "data" / "history"

# Timeframe mapping: name -> MT5 constant (for fallback)
TF_MAP = {}
if MT5_AVAILABLE:
    TF_MAP = {
        "M1": mt5.TIMEFRAME_M1, "M5": mt5.TIMEFRAME_M5, "M15": mt5.TIMEFRAME_M15,
        "M30": mt5.TIMEFRAME_M30, "H1": mt5.TIMEFRAME_H1, "H4": mt5.TIMEFRAME_H4,
        "D1": mt5.TIMEFRAME_D1,
    }

# CSV column types for numpy
OHLCV_DTYPE = [
    ('time', 'i8'), ('datetime', 'U19'), ('open', 'f8'), ('high', 'f8'),
    ('low', 'f8'), ('close', 'f8'), ('tick_volume', 'i4'),
    ('spread', 'i4'), ('real_volume', 'i4')
]


# ── Data structures ────────────────────────────────────────────────────────

@dataclass
class BtTrade:
    timestamp: str
    direction: str        # BUY | SELL
    entry: float
    exit: float
    sl: float
    tp: float
    volume: float
    pnl: float
    result: str           # WIN | LOSS | BE
    step: int = 1
    bar_index: int = 0
    duration_bars: int = 0
    pnl_pct: float = 0.0  # percentage return on stake

@dataclass
class BacktestResult:
    bot_id: int
    symbol: str
    timeframe: str
    start_date: str
    end_date: str
    initial_balance: float
    final_balance: float
    net_pnl: float
    total_return_pct: float
    total_trades: int
    win_count: int
    loss_count: int
    be_count: int          # breakeven trades
    win_rate: float
    profit_factor: float
    expectancy: float      # avg $ per trade
    avg_win: float
    avg_loss: float
    largest_win: float
    largest_loss: float
    max_drawdown_usd: float
    max_drawdown_pct: float
    max_drawdown_duration: int  # bars
    sharpe_ratio: float
    sortino_ratio: float
    calmar_ratio: float
    cagr_pct: float        # compound annual growth rate
    max_win_streak: int
    max_loss_streak: int
    avg_trade_duration: float  # avg bars per trade
    total_volume: float
    equity_curve: list
    monthly_returns: list
    trades: list
    notes: str = ""
    data_source: str = ""  # "csv" or "mt5"
    data_bars: int = 0
    monte_carlo: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        d = {}
        for k, v in self.__dict__.items():
            if isinstance(v, (np.floating, np.integer)):
                d[k] = round(float(v), 4)
            else:
                d[k] = v
        return d


# ── CSV Data Loading ────────────────────────────────────────────────────────

def _load_csv(symbol: str, timeframe: str, date_from: datetime = None,
              date_to: datetime = None) -> Optional[np.ndarray]:
    """Load OHLCV data from local CSV files. Returns numpy structured array."""
    csv_path = DATA_DIR / f"{symbol}_{timeframe}.csv"
    if not csv_path.exists():
        return None

    try:
        # Read CSV with numpy for speed
        raw = np.genfromtxt(
            str(csv_path), delimiter=',', skip_header=1,
            dtype=[('time', 'i8'), ('datetime', 'U19'), ('open', 'f8'),
                   ('high', 'f8'), ('low', 'f8'), ('close', 'f8'),
                   ('tick_volume', 'i4'), ('spread', 'i4'), ('real_volume', 'i4')],
            encoding='utf-8'
        )
        if raw.size == 0:
            return None

        # Filter by date range
        if date_from is not None:
            from_ts = int(date_from.replace(tzinfo=timezone.utc).timestamp())
            raw = raw[raw['time'] >= from_ts]
        if date_to is not None:
            to_ts = int(date_to.replace(tzinfo=timezone.utc).timestamp())
            raw = raw[raw['time'] <= to_ts]

        if raw.size == 0:
            return None

        logger.info(f"Loaded {len(raw)} bars from CSV: {csv_path.name}")
        return raw
    except Exception as e:
        logger.warning(f"CSV load failed for {csv_path}: {e}")
        return None


def _fetch_rates_from_mt5(symbol: str, timeframe: str, date_from: datetime,
                           date_to: datetime) -> Optional[np.ndarray]:
    """Fallback: fetch data from live MT5 terminal."""
    if not MT5_AVAILABLE or timeframe not in TF_MAP:
        return None
    try:
        # Try chunked fetching for long ranges
        all_rates = []
        current = date_from
        while current < date_to:
            chunk_end = min(current + timedelta(days=30), date_to)
            try:
                rates = mt5.copy_rates_range(symbol, TF_MAP[timeframe], current, chunk_end)
                if rates is not None and len(rates) > 0:
                    all_rates.extend(list(rates))
            except Exception:
                pass
            current = chunk_end

        if not all_rates:
            return None

        # Deduplicate and sort
        seen = set()
        unique = []
        for r in all_rates:
            ts = int(r['time'])
            if ts not in seen:
                seen.add(ts)
                unique.append(r)
        unique.sort(key=lambda x: int(x['time']))

        # Convert to structured array matching CSV format
        dt_strs = [datetime.fromtimestamp(int(r['time']), tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S') for r in unique]
        result = np.zeros(len(unique), dtype=OHLCV_DTYPE)
        for i, r in enumerate(unique):
            result[i] = (r['time'], dt_strs[i], r['open'], r['high'], r['low'],
                         r['close'], r['tick_volume'], r['spread'], 0)

        logger.info(f"Fetched {len(result)} bars from MT5: {symbol} {timeframe}")
        return result
    except Exception as e:
        logger.warning(f"MT5 fetch failed: {e}")
        return None


def _fetch_ticks_from_mt5(symbol: str, date_from: datetime,
                           date_to: datetime) -> Optional[np.ndarray]:
    """Fetch tick data from MT5 in chunks."""
    if not MT5_AVAILABLE:
        return None
    try:
        all_ticks = []
        current = date_from
        while current < date_to:
            chunk_end = min(current + timedelta(days=7), date_to)
            try:
                ticks = mt5.copy_ticks_range(symbol, current, chunk_end, mt5.COPY_TICKS_ALL)
                if ticks is not None and len(ticks) > 0:
                    all_ticks.extend(list(ticks))
            except Exception:
                pass
            current = chunk_end

        if not all_ticks:
            return None

        seen = set()
        unique = []
        for t in all_ticks:
            ts = int(t[0])
            if ts not in seen:
                seen.add(ts)
                unique.append(t)
        unique.sort(key=lambda x: int(x[0]))
        return np.array(unique)
    except Exception as e:
        logger.warning(f"MT5 tick fetch failed: {e}")
        return None


def _load_ticks_csv(symbol: str, date_from: datetime = None,
                     date_to: datetime = None) -> Optional[np.ndarray]:
    """Load tick data from CSV (if available)."""
    csv_path = DATA_DIR / f"{symbol}_TICKS.csv"
    if not csv_path.exists():
        return None
    try:
        raw = np.genfromtxt(
            str(csv_path), delimiter=',', skip_header=1,
            dtype=[('time', 'i8'), ('bid', 'f8'), ('ask', 'f8'),
                   ('last', 'f8'), ('volume', 'f8')],
            encoding='utf-8'
        )
        if raw.size == 0:
            return None
        if date_from is not None:
            from_ts = int(date_from.replace(tzinfo=timezone.utc).timestamp())
            raw = raw[raw['time'] >= from_ts]
        if date_to is not None:
            to_ts = int(date_to.replace(tzinfo=timezone.utc).timestamp())
            raw = raw[raw['time'] <= to_ts]
        return raw if raw.size > 0 else None
    except Exception:
        return None


# ── Unified data access ─────────────────────────────────────────────────────

def get_rates(symbol: str, timeframe: str, date_from: datetime,
              date_to: datetime) -> tuple[Optional[np.ndarray], str]:
    """Get OHLCV data. Returns (data, source) where source is 'csv' or 'mt5'."""
    # Try CSV first (fast, no MT5 dependency)
    data = _load_csv(symbol, timeframe, date_from, date_to)
    if data is not None and len(data) > 0:
        return data, "csv"

    # Fallback to MT5
    data = _fetch_rates_from_mt5(symbol, timeframe, date_from, date_to)
    if data is not None and len(data) > 0:
        return data, "mt5"

    return None, "none"


def get_ticks(symbol: str, date_from: datetime, date_to: datetime) -> tuple[Optional[np.ndarray], str]:
    """Get tick data. Returns (data, source)."""
    data = _load_ticks_csv(symbol, date_from, date_to)
    if data is not None and len(data) > 0:
        return data, "csv"
    data = _fetch_ticks_from_mt5(symbol, date_from, date_to)
    if data is not None and len(data) > 0:
        return data, "mt5"
    return None, "none"


def check_data_availability(symbol: str) -> dict:
    """Check what data is available locally and via MT5."""
    result = {"local": {}, "mt5": {}}

    # Check local CSV files
    for tf in ["M1", "M5", "M15", "M30", "H1", "H4", "D1"]:
        csv_path = DATA_DIR / f"{symbol}_{tf}.csv"
        if csv_path.exists():
            try:
                data = _load_csv(symbol, tf)
                if data is not None and len(data) > 0:
                    first_dt = datetime.fromtimestamp(int(data[0]['time']), tz=timezone.utc)
                    last_dt = datetime.fromtimestamp(int(data[-1]['time']), tz=timezone.utc)
                    result["local"][tf] = {
                        "from": first_dt.strftime("%Y-%m-%d"),
                        "to": last_dt.strftime("%Y-%m-%d"),
                        "bars": len(data),
                        "days": (last_dt - first_dt).days,
                        "size_mb": round(csv_path.stat().st_size / 1024 / 1024, 2)
                    }
            except Exception as e:
                result["local"][tf] = {"error": str(e)}
        else:
            result["local"][tf] = {"available": False}

    # Check MT5 (if connected)
    if MT5_AVAILABLE:
        try:
            info = mt5.terminal_info()
            if info and info.connected:
                for tf_name in ["M5", "M15", "H1", "D1"]:
                    if tf_name in TF_MAP:
                        rates = mt5.copy_rates_from_pos(symbol, TF_MAP[tf_name], 0, 50000)
                        if rates is not None and len(rates) > 0:
                            first = datetime.fromtimestamp(rates[0]['time'], tz=timezone.utc)
                            last = datetime.fromtimestamp(rates[-1]['time'], tz=timezone.utc)
                            result["mt5"][tf_name] = {
                                "from": first.strftime("%Y-%m-%d"),
                                "to": last.strftime("%Y-%m-%d"),
                                "bars": len(rates),
                            }
        except Exception:
            pass

    return result


# ── Comprehensive metrics ──────────────────────────────────────────────────

def _calc_metrics(trades: list, initial_balance: float, bot_id: int,
                  symbol: str, timeframe: str, start_date: str, end_date: str,
                  data_source: str, data_bars: int) -> BacktestResult:
    """Calculate comprehensive backtest metrics."""
    balance = initial_balance
    equity_curve = [{"t": start_date, "equity": initial_balance}]
    peak = initial_balance
    max_dd_usd = 0.0
    max_dd_pct = 0.0
    max_dd_duration = 0
    current_dd_duration = 0
    pnls = []
    monthly_pnl = {}

    wins = [t for t in trades if t.result == "WIN"]
    losses = [t for t in trades if t.result == "LOSS"]
    bes = [t for t in trades if t.result == "BE"]

    # Win/loss streaks
    max_win_streak = 0
    max_loss_streak = 0
    current_win_streak = 0
    current_loss_streak = 0

    for t in trades:
        balance += t.pnl
        pnls.append(t.pnl)
        equity_curve.append({"t": t.timestamp, "equity": round(balance, 2)})

        if balance > peak:
            peak = balance
            current_dd_duration = 0
        dd = peak - balance
        dd_pct = (dd / peak * 100) if peak > 0 else 0

        if dd > max_dd_usd:
            max_dd_usd = dd
        if dd_pct > max_dd_pct:
            max_dd_pct = dd_pct
        if dd > 0:
            current_dd_duration += 1
            if current_dd_duration > max_dd_duration:
                max_dd_duration = current_dd_duration

        # Track monthly returns
        try:
            month_key = t.timestamp[:7]  # YYYY-MM
            monthly_pnl[month_key] = monthly_pnl.get(month_key, 0) + t.pnl
        except Exception:
            pass

        # Streak tracking
        if t.result == "WIN":
            current_win_streak += 1
            current_loss_streak = 0
            if current_win_streak > max_win_streak:
                max_win_streak = current_win_streak
        elif t.result == "LOSS":
            current_loss_streak += 1
            current_win_streak = 0
            if current_loss_streak > max_loss_streak:
                max_loss_streak = current_loss_streak
        else:
            current_win_streak = 0
            current_loss_streak = 0

    gross_profit = sum(t.pnl for t in wins)
    gross_loss = abs(sum(t.pnl for t in losses))
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else 0.0

    win_rate = (len(wins) / len(trades) * 100) if trades else 0.0
    avg_win = (gross_profit / len(wins)) if wins else 0.0
    avg_loss = (gross_loss / len(losses)) if losses else 0.0

    # Expectancy: avg $ per trade
    expectancy = (sum(t.pnl for t in trades) / len(trades)) if trades else 0.0

    # Sharpe ratio (annualized)
    if len(pnls) > 1:
        arr = np.array(pnls)
        sharpe = (np.mean(arr) / np.std(arr)) * np.sqrt(252) if np.std(arr) > 0 else 0.0
    else:
        sharpe = 0.0

    # Sortino ratio (downside deviation only)
    if len(pnls) > 1:
        arr = np.array(pnls)
        downside = arr[arr < 0]
        if len(downside) > 0:
            downside_std = np.std(downside)
            sortino = (np.mean(arr) / downside_std) * np.sqrt(252) if downside_std > 0 else 0.0
        else:
            sortino = 10.0  # No losses
    else:
        sortino = 0.0

    # CAGR
    try:
        start_dt = datetime.strptime(start_date, "%Y-%m-%d")
        end_dt = datetime.strptime(end_date, "%Y-%m-%d")
        years = (end_dt - start_dt).days / 365.25
        if years > 0 and initial_balance > 0 and balance > 0:
            cagr = ((balance / initial_balance) ** (1 / years) - 1) * 100
        else:
            cagr = 0.0
    except Exception:
        cagr = 0.0

    # Calmar ratio (CAGR / Max Drawdown %)
    calmar = (cagr / max_dd_pct) if max_dd_pct > 0 else 0.0

    # Average trade duration
    durations = [t.duration_bars for t in trades if t.duration_bars > 0]
    avg_duration = (sum(durations) / len(durations)) if durations else 0.0

    # Total volume
    total_volume = sum(t.volume for t in trades)

    # Monthly returns
    monthly_returns = [{"month": k, "pnl": round(v, 2)} for k, v in sorted(monthly_pnl.items())]

    return BacktestResult(
        bot_id=bot_id,
        symbol=symbol,
        timeframe=timeframe,
        start_date=start_date,
        end_date=end_date,
        initial_balance=initial_balance,
        final_balance=round(balance, 2),
        net_pnl=round(balance - initial_balance, 2),
        total_return_pct=round((balance - initial_balance) / initial_balance * 100, 2),
        total_trades=len(trades),
        win_count=len(wins),
        loss_count=len(losses),
        be_count=len(bes),
        win_rate=round(win_rate, 1),
        profit_factor=round(profit_factor, 2),
        expectancy=round(expectancy, 2),
        avg_win=round(avg_win, 2),
        avg_loss=round(avg_loss, 2),
        largest_win=round(max((t.pnl for t in wins), default=0), 2),
        largest_loss=round(min((t.pnl for t in losses), default=0), 2),
        max_drawdown_usd=round(max_dd_usd, 2),
        max_drawdown_pct=round(max_dd_pct, 2),
        max_drawdown_duration=max_dd_duration,
        sharpe_ratio=round(float(sharpe), 3),
        sortino_ratio=round(float(sortino), 3),
        calmar_ratio=round(float(calmar), 3),
        cagr_pct=round(cagr, 2),
        max_win_streak=max_win_streak,
        max_loss_streak=max_loss_streak,
        avg_trade_duration=round(avg_duration, 1),
        total_volume=round(total_volume, 2),
        equity_curve=equity_curve,
        monthly_returns=monthly_returns,
        trades=[t.__dict__ for t in trades],
        data_source=data_source,
        data_bars=data_bars,
    )


# ── Monte Carlo Simulation ─────────────────────────────────────────────────

def run_monte_carlo(trades: list, initial_balance: float, num_simulations: int = 1000,
                    confidence_levels: list = None) -> dict:
    """
    Monte Carlo simulation using bootstrap sampling (with replacement).
    Each simulation randomly samples trades from the pool, producing
    different trade counts, win rates, and final balances.
    """
    if not trades or len(trades) < 5:
        return {"error": "Need at least 5 trades for Monte Carlo"}

    if confidence_levels is None:
        confidence_levels = [5, 10, 25, 50, 75, 90, 95]

    pnls = np.array([t.pnl for t in trades])
    trade_count = len(pnls)
    final_balances = []
    max_drawdowns = []
    win_rates = []
    trade_counts = []

    for _ in range(num_simulations):
        # Bootstrap: sample WITH replacement (different trades each time)
        sample = np.random.choice(pnls, size=trade_count, replace=True)
        balance = initial_balance
        peak = initial_balance
        max_dd = 0.0
        wins = 0

        for pnl in sample:
            balance += pnl
            if balance > peak:
                peak = balance
            dd = peak - balance
            if dd > max_dd:
                max_dd = dd
            if pnl > 0:
                wins += 1

        final_balances.append(round(balance, 2))
        max_drawdowns.append(round(max_dd, 2))
        win_rates.append(round(wins / trade_count * 100, 1))
        trade_counts.append(trade_count)

    final_balances.sort()
    max_drawdowns.sort()

    def percentile(arr, p):
        idx = int(len(arr) * p / 100)
        return round(arr[min(idx, len(arr) - 1)], 2)

    return {
        "method": "bootstrap",
        "simulations": num_simulations,
        "original_trades": len(trades),
        "final_balance": {
            "mean": round(float(np.mean(final_balances)), 2),
            "median": percentile(final_balances, 50),
            "std": round(np.std(final_balances), 2),
            "worst_5pct": percentile(final_balances, 5),
            "best_5pct": percentile(final_balances, 95),
            "percentiles": {f"p{p}": percentile(final_balances, p) for p in confidence_levels}
        },
        "max_drawdown": {
            "mean": round(np.mean(max_drawdowns), 2),
            "worst_5pct": percentile(max_drawdowns, 95),
            "percentiles": {f"p{p}": percentile(max_drawdowns, p) for p in confidence_levels}
        },
        "win_rate": {
            "mean": round(np.mean(win_rates), 1),
            "std": round(np.std(win_rates), 1)
        },
        "probability_of_profit": round(sum(1 for b in final_balances if b > initial_balance) / num_simulations * 100, 1),
    }


# ── Bot 1 Backtest: Structural Breakout ────────────────────────────────────

def _backtest_bot1(rates, config: dict, overrides: dict = None) -> list:
    """Bot 1: Breakout with trailing stop, breakeven, and partial TP."""
    bcfg = config["bot1"]
    gcfg = config["global"]

    # Allow parameter overrides
    bp = overrides.get("breakout_period", bcfg.get("Bot1_Breakout_Period", 50))
    atr_p = overrides.get("atr_period", bcfg.get("Bot1_ATR_Period", 14))
    rr = overrides.get("target_rr", bcfg.get("target_rr", 3.5))
    trail = overrides.get("trailing_atr_multiplier", bcfg.get("trailing_atr_multiplier", 1.5))
    stake = overrides.get("base_stake", gcfg.get("Base_Stake", 0.50))
    start_h = overrides.get("start_hour", gcfg.get("Start_Hour_UTC", 12))
    end_h = overrides.get("end_hour", gcfg.get("End_Hour_UTC", 16))
    partial_tp = overrides.get("partial_tp_enable", bcfg.get("partial_tp_enable", False))
    partial_pct = overrides.get("partial_tp_pct", bcfg.get("partial_tp_pct", 50))
    partial_rr = overrides.get("partial_tp_rr", bcfg.get("partial_tp_rr", 2.0))
    be_buffer = overrides.get("breakeven_buffer", 0.5)

    highs = rates["high"].astype(float)
    lows = rates["low"].astype(float)
    closes = rates["close"].astype(float)
    times = rates["time"].astype(int)

    atr_arr = calc_atr(highs, lows, closes, atr_p)
    atr_sma = calc_sma(atr_arr, 50)

    trades = []
    in_trade = False
    partial_taken = False
    direction = None
    entry_p = 0.0
    sl_p = 0.0
    tp_p = 0.0
    init_risk = 0.0
    be_set = False
    trail_sl = 0.0
    entry_bar = 0

    min_bar = max(bp + 50, atr_p + 50)

    for i in range(min_bar, len(rates)):
        ts = datetime.fromtimestamp(int(times[i]), tz=timezone.utc)
        hr = ts.hour
        atr = atr_arr[i]
        asm = atr_sma[i]

        if np.isnan(atr) or np.isnan(asm):
            continue

        # Manage open trade
        if in_trade:
            h, l, c = highs[i], lows[i], closes[i]

            # Trail update
            if be_set:
                new_trail = (c - trail * atr) if direction == "BUY" else (c + trail * atr)
                if direction == "BUY" and new_trail > trail_sl:
                    trail_sl = new_trail
                elif direction == "SELL" and new_trail < trail_sl:
                    trail_sl = new_trail
                sl_p = trail_sl

            sl_hit = (l <= sl_p) if direction == "BUY" else (h >= sl_p)
            tp_hit = (h >= tp_p) if direction == "BUY" else (l <= tp_p)

            # Partial TP check
            if partial_tp and not partial_taken:
                partial_level = entry_p + partial_rr * init_risk if direction == "BUY" else entry_p - partial_rr * init_risk
                if (direction == "BUY" and h >= partial_level) or (direction == "SELL" and l <= partial_level):
                    part_vol = stake * (partial_pct / 100)
                    partial_pnl = (abs(partial_level - entry_p) / init_risk) * stake * (partial_pct / 100) if init_risk > 0 else 0.0
                    trades.append(BtTrade(
                        timestamp=ts.isoformat(), direction=direction,
                        entry=entry_p, exit=partial_level, sl=sl_p, tp=tp_p,
                        volume=part_vol, pnl=round(partial_pnl, 2),
                        result="WIN", bar_index=i, duration_bars=i - entry_bar,
                        pnl_pct=round(partial_pnl / part_vol * 100, 2) if part_vol > 0 else 0
                    ))
                    # Reduce remaining stake
                    stake *= (1 - partial_pct / 100)
                    partial_taken = True
                    # Move SL to breakeven for remaining
                    sl_p = entry_p + be_buffer if direction == "BUY" else entry_p - be_buffer
                    be_set = True
                    continue

            if tp_hit:
                pnl = (abs(tp_p - entry_p) / init_risk) * stake if init_risk > 0 else 0.0
                trades.append(BtTrade(
                    timestamp=ts.isoformat(), direction=direction,
                    entry=entry_p, exit=tp_p, sl=sl_p, tp=tp_p,
                    volume=stake, pnl=round(pnl, 2), result="WIN",
                    bar_index=i, duration_bars=i - entry_bar,
                    pnl_pct=round(pnl / stake * 100, 2) if stake > 0 else 0
                ))
                in_trade = False
            elif sl_hit:
                pnl = -(abs(sl_p - entry_p) / init_risk) * stake if init_risk > 0 else -stake
                trades.append(BtTrade(
                    timestamp=ts.isoformat(), direction=direction,
                    entry=entry_p, exit=sl_p, sl=sl_p, tp=tp_p,
                    volume=stake, pnl=round(pnl, 2), result="LOSS",
                    bar_index=i, duration_bars=i - entry_bar,
                    pnl_pct=round(pnl / stake * 100, 2) if stake > 0 else 0
                ))
                in_trade = False
            else:
                profit_dist = abs(c - entry_p)
                if not be_set and profit_dist >= init_risk:
                    trail_sl = entry_p + be_buffer if direction == "BUY" else entry_p - be_buffer
                    sl_p = trail_sl
                    be_set = True
            continue

        # Entry conditions
        if not (start_h <= hr < end_h):
            continue
        if atr <= asm:
            continue

        hh = np.max(highs[i - bp:i])
        ll = np.min(lows[i - bp:i])
        c = closes[i]

        sig = None
        if c > hh:
            sig = "BUY"
        elif c < ll:
            sig = "SELL"

        if sig:
            risk_d = 2.0 * atr
            tp_d = rr * risk_d
            ep = c
            sl_p = ep - risk_d if sig == "BUY" else ep + risk_d
            tp_p = ep + tp_d if sig == "BUY" else ep - tp_d
            init_risk = risk_d
            trail_sl = sl_p
            be_set = False
            partial_taken = False
            direction = sig
            entry_p = ep
            entry_bar = i
            in_trade = True

    return trades


# ── Bot 2 Backtest: Martingale Scalper ─────────────────────────────────────

def _backtest_bot2(ticks, config: dict, overrides: dict = None) -> list:
    """Bot 2: Tick velocity scalper with martingale."""
    bcfg = config["bot2"]
    gcfg = config["global"]

    n_ticks = overrides.get("tick_velocity_threshold", bcfg.get("Bot2_Tick_Velocity_Threshold", 15))
    target_rr = overrides.get("target_rr", bcfg.get("target_rr", 3.0))
    mult = overrides.get("martingale_multiplier", bcfg.get("martingale_multiplier", 1.4))
    max_steps = overrides.get("max_recovery_steps", bcfg.get("max_recovery_steps", 8))
    start_h = overrides.get("start_hour", gcfg.get("Start_Hour_UTC", 12))
    end_h = overrides.get("end_hour", gcfg.get("End_Hour_UTC", 16))

    STEPS = [round(0.50 * (mult ** i), 2) for i in range(max_steps)]
    trades = []
    step = 1
    i = n_ticks

    while i < len(ticks):
        ts = datetime.fromtimestamp(int(ticks[i][0]), tz=timezone.utc)
        if not (start_h <= ts.hour < end_h):
            i += 1
            continue

        window = [ticks[j][2] for j in range(i - n_ticks, i)]
        diffs = [window[k] - window[k - 1] for k in range(1, len(window))]
        up = all(d > 0 for d in diffs)
        dn = all(d < 0 for d in diffs)

        if not up and not dn:
            i += 1
            continue

        sig = "BUY" if up else "SELL"
        stake = STEPS[step - 1]
        ep = ticks[i][2]
        risk = stake
        sl_p = ep - risk if sig == "BUY" else ep + risk
        tp_p = ep + risk * target_rr if sig == "BUY" else ep - risk * target_rr

        result = "LOSS"
        exit_p = sl_p
        exit_i = min(i + 500, len(ticks) - 1)
        for j in range(i + 1, min(i + 500, len(ticks))):
            p = ticks[j][2]
            if sig == "BUY":
                if p >= tp_p:
                    result, exit_p, exit_i = "WIN", tp_p, j; break
                if p <= sl_p:
                    result, exit_p, exit_i = "LOSS", sl_p, j; break
            else:
                if p <= tp_p:
                    result, exit_p, exit_i = "WIN", tp_p, j; break
                if p >= sl_p:
                    result, exit_p, exit_i = "LOSS", sl_p, j; break

        pnl = (abs(exit_p - ep) / risk) * stake
        pnl = pnl if result == "WIN" else -pnl

        trades.append(BtTrade(
            timestamp=ts.isoformat(), direction=sig,
            entry=ep, exit=exit_p, sl=sl_p, tp=tp_p,
            volume=stake, pnl=round(pnl, 2), result=result, step=step,
            bar_index=i, duration_bars=exit_i - i,
            pnl_pct=round(pnl / stake * 100, 2) if stake > 0 else 0
        ))

        step = 1 if result == "WIN" else (1 if step >= max_steps else step + 1)
        i = exit_i + 1

    return trades


# ── Bot 3 Backtest: DOM Hybrid (momentum proxy) ───────────────────────────

def _backtest_bot3(rates, config: dict, overrides: dict = None) -> list:
    """Bot 3: DOM hybrid using momentum+volume proxy (L2 not available historically)."""
    bcfg = config["bot3"]
    gcfg = config["global"]

    target_rr = overrides.get("target_rr", bcfg.get("target_rr", 2.5))
    start_h = overrides.get("start_hour", 8)
    end_h = overrides.get("end_hour", 17)
    stake = overrides.get("base_stake", gcfg.get("Base_Stake", 0.50))
    am_stake = stake

    highs = rates["high"].astype(float)
    lows = rates["low"].astype(float)
    closes = rates["close"].astype(float)
    vols = rates["tick_volume"].astype(float)
    times = rates["time"].astype(int)

    atr_arr = calc_atr(highs, lows, closes, 14)
    vol_sma = calc_sma(vols, 20)

    trades = []
    in_trade = False
    direction = None
    entry_p = 0.0
    sl_p = 0.0
    tp_p = 0.0
    entry_bar = 0

    for i in range(25, len(rates)):
        ts = datetime.fromtimestamp(int(times[i]), tz=timezone.utc)
        atr = atr_arr[i]
        vsm = vol_sma[i]
        if np.isnan(atr) or np.isnan(vsm):
            continue

        if in_trade:
            h, l = highs[i], lows[i]
            tp_hit = (h >= tp_p) if direction == "BUY" else (l <= tp_p)
            sl_hit = (l <= sl_p) if direction == "BUY" else (h >= sl_p)
            if tp_hit:
                pnl = (abs(tp_p - entry_p) / risk_d) * am_stake if risk_d > 0 else 0.0
                trades.append(BtTrade(ts.isoformat(), direction, entry_p, tp_p, sl_p, tp_p,
                                      am_stake, round(pnl, 2), "WIN", 1, i, i - entry_bar,
                                      round(pnl / am_stake * 100, 2) if am_stake > 0 else 0))
                am_stake = round(min(am_stake * 1.2, stake * 5), 2)
                in_trade = False
            elif sl_hit:
                pnl = -(abs(sl_p - entry_p) / risk_d) * am_stake if risk_d > 0 else -am_stake
                trades.append(BtTrade(ts.isoformat(), direction, entry_p, sl_p, sl_p, tp_p,
                                      am_stake, round(pnl, 2), "LOSS", 1, i, i - entry_bar,
                                      round(pnl / am_stake * 100, 2) if am_stake > 0 else 0))
                am_stake = stake
                in_trade = False
            continue

        if not (start_h <= ts.hour < end_h):
            continue

        vol_spike = vols[i] > vsm * 1.5
        hh5 = np.max(highs[i - 5:i])
        ll5 = np.min(lows[i - 5:i])
        c = closes[i]

        sig = None
        if c > hh5 and vol_spike:
            sig = "BUY"
        elif c < ll5 and vol_spike:
            sig = "SELL"

        if sig:
            risk_d = 2.0 * atr if atr > 0 else 0.02
            sl_p = c - risk_d if sig == "BUY" else c + risk_d
            tp_p = c + target_rr * risk_d if sig == "BUY" else c - target_rr * risk_d
            entry_p = c
            direction = sig
            entry_bar = i
            in_trade = True

    return trades


# ── Bot 4 Backtest: ATR Volatility Flow ────────────────────────────────────

def _backtest_bot4(rates_m15, rates_m5, config: dict, overrides: dict = None) -> list:
    """Bot 4: ATR volatility-gated with M5+M15 alignment and equity shield."""
    bcfg = config["bot4"]
    gcfg = config["global"]

    base_stake = overrides.get("base_stake", bcfg.get("base_stake", 0.25))
    atr_thresh = overrides.get("atr_filter_threshold", bcfg.get("Bot4_ATR_Filter_Threshold", 1.80))
    target_rr = overrides.get("target_rr", bcfg.get("target_rr", 3.0))
    max_steps = overrides.get("max_recovery_steps", bcfg.get("max_recovery_steps", 10))
    mult = overrides.get("martingale_multiplier", bcfg.get("martingale_multiplier", 1.4))
    eq_dd_pct = overrides.get("equity_dd_pct", bcfg.get("Bot4_Max_Equity_Drawdown_Pct", 20.0))

    STEPS = [round(base_stake * (mult ** i), 2) for i in range(max_steps)]

    h15 = rates_m15["high"].astype(float)
    l15 = rates_m15["low"].astype(float)
    c15 = rates_m15["close"].astype(float)
    t15 = rates_m15["time"].astype(int)

    h5 = rates_m5["high"].astype(float)
    l5 = rates_m5["low"].astype(float)
    o5 = rates_m5["open"].astype(float)
    c5 = rates_m5["close"].astype(float)
    t5 = rates_m5["time"].astype(int)

    atr15 = calc_atr(h15, l15, c15, 14)

    trades = []
    step = 1
    in_trade = False
    direction = None
    entry_p = 0.0
    sl_p = 0.0
    tp_p = 0.0
    balance = 100.0
    peak_bal = 100.0
    entry_bar = 0

    def find_m5(ts_val):
        idx = np.searchsorted(t5, ts_val)
        return max(0, min(idx, len(t5) - 1))

    for i in range(20, len(rates_m15)):
        ts = datetime.fromtimestamp(int(t15[i]), tz=timezone.utc)
        atr = atr15[i]
        if np.isnan(atr):
            continue

        # Equity drawdown guard
        if balance < peak_bal:
            dd_pct_val = (peak_bal - balance) / peak_bal * 100
            if dd_pct_val >= eq_dd_pct:
                if in_trade:
                    pnl = -(abs(sl_p - entry_p) / risk_d) * STEPS[step - 1] if risk_d > 0 else -STEPS[step - 1]
                    trades.append(BtTrade(ts.isoformat(), direction, entry_p, sl_p, sl_p, tp_p,
                                          STEPS[step - 1], round(pnl, 2), "LOSS", step, i,
                                          i - entry_bar, round(pnl / STEPS[step - 1] * 100, 2) if STEPS[step - 1] > 0 else 0))
                    balance += pnl
                    in_trade = False
                step = 1
                continue

        if in_trade:
            h, l = h15[i], l15[i]
            tp_hit = (h >= tp_p) if direction == "BUY" else (l <= tp_p)
            sl_hit = (l <= sl_p) if direction == "BUY" else (h >= sl_p)
            if tp_hit:
                pnl = (abs(tp_p - entry_p) / risk_d) * STEPS[step - 1] if risk_d > 0 else 0.0
                trades.append(BtTrade(ts.isoformat(), direction, entry_p, tp_p, sl_p, tp_p,
                                      STEPS[step - 1], round(pnl, 2), "WIN", step, i,
                                      i - entry_bar, round(pnl / STEPS[step - 1] * 100, 2) if STEPS[step - 1] > 0 else 0))
                balance += pnl
                if balance > peak_bal:
                    peak_bal = balance
                step = 1
                in_trade = False
            elif sl_hit:
                pnl = -(abs(sl_p - entry_p) / risk_d) * STEPS[step - 1] if risk_d > 0 else -STEPS[step - 1]
                trades.append(BtTrade(ts.isoformat(), direction, entry_p, sl_p, sl_p, tp_p,
                                      STEPS[step - 1], round(pnl, 2), "LOSS", step, i,
                                      i - entry_bar, round(pnl / STEPS[step - 1] * 100, 2) if STEPS[step - 1] > 0 else 0))
                balance += pnl
                step = min(step + 1, max_steps)
                in_trade = False
            continue

        if atr < atr_thresh:
            continue

        m5i = find_m5(int(t15[i]))
        if m5i < 2:
            continue
        m5_bull = c5[m5i - 1] > o5[m5i - 1]
        m15_bull = c15[i] > c15[i - 3]

        sig = None
        if m5_bull and m15_bull:
            sig = "BUY"
        elif not m5_bull and not m15_bull:
            sig = "SELL"
        if not sig:
            continue

        stake = STEPS[step - 1]
        risk_d = 2.0 * atr
        ep = c15[i]
        sl_p = ep - risk_d if sig == "BUY" else ep + risk_d
        tp_p = ep + target_rr * risk_d if sig == "BUY" else ep - target_rr * risk_d
        entry_p = ep
        direction = sig
        entry_bar = i
        in_trade = True

    return trades


# ── Bot 5 Backtest: Fair Value Gap Liquidity Sweep ─────────────────────────

def _backtest_bot5(rates_m15, rates_h4, config: dict, overrides: dict = None) -> list:
    """Bot 5: FVG Sweep with H4 EMA trend gate, M15 FVG detection, trailing stop, BE, and partial TP."""
    bcfg = config.get("bot5", {})
    gcfg = config.get("global", {})
    if overrides is None:
        overrides = {}

    target_rr = overrides.get("target_rr", bcfg.get("target_rr", 2.5))
    use_mart = overrides.get("use_martingale", bcfg.get("use_martingale", True))
    mart_mult = overrides.get("martingale_multiplier", bcfg.get("martingale_multiplier", 1.4))
    max_steps = overrides.get("max_recovery_steps", bcfg.get("max_recovery_steps", 10))
    base_stake = overrides.get("base_stake", bcfg.get("base_stake", 0.25))
    trail_enable = overrides.get("trailing_stop_enable", bcfg.get("trailing_stop_enable", True))
    trail_mult = overrides.get("trailing_atr_multiplier", bcfg.get("trailing_atr_multiplier", 1.5))
    be_enable = overrides.get("breakeven_enable", bcfg.get("breakeven_enable", True))
    be_trigger_rr = overrides.get("breakeven_trigger_rr", bcfg.get("breakeven_trigger_rr", 1.0))
    be_buffer_pips = overrides.get("breakeven_buffer_pips", bcfg.get("breakeven_buffer_pips", 0.5))
    partial_tp_enable = overrides.get("partial_tp_enable", bcfg.get("partial_tp_enable", False))
    partial_tp_rr = overrides.get("partial_tp_rr", bcfg.get("partial_tp_rr", 1.5))
    partial_tp_pct = overrides.get("partial_tp_pct", bcfg.get("partial_tp_pct", 50.0))
    h4_ema_p = overrides.get("h4_ema_period", bcfg.get("Bot5_H4_EMA_Period", 50))
    atr_sl_buf = overrides.get("atr_sl_buffer", bcfg.get("Bot5_ATR_SL_Buffer", 0.5))

    h15 = rates_m15["high"].astype(float)
    l15 = rates_m15["low"].astype(float)
    c15 = rates_m15["close"].astype(float)
    t15 = rates_m15["time"].astype(int)

    h4_c = rates_h4["close"].astype(float)
    h4_t = rates_h4["time"].astype(int)

    from engine.core import calc_ema
    h4_ema = calc_ema(h4_c, h4_ema_p)
    atr15_arr = calc_atr(h15, l15, c15, 14)

    # Binary search helper to find latest completed H4 bar for a given M15 timestamp
    h4_times_list = h4_t.tolist()
    import bisect

    def get_h4_trend(m15_timestamp: int) -> int:
        idx = bisect.bisect_right(h4_times_list, m15_timestamp) - 1
        if idx < 2 or idx >= len(h4_ema):
            return 0
        if np.isnan(h4_ema[idx]) or np.isnan(h4_ema[idx - 1]):
            return 0
        if h4_c[idx] > h4_ema[idx] and h4_ema[idx] > h4_ema[idx - 1]:
            return 1
        elif h4_c[idx] < h4_ema[idx] and h4_ema[idx] < h4_ema[idx - 1]:
            return -1
        return 0

    trades = []
    in_trade = False
    direction = None
    entry_p = 0.0
    sl_p = 0.0
    tp_p = 0.0
    initial_risk = 0.0
    current_sl = 0.0
    breakeven_set = False
    partial_tp_done = False
    entry_bar = 0
    step = 1

    for i in range(20, len(rates_m15)):
        ts = datetime.fromtimestamp(int(t15[i]), tz=timezone.utc)
        cur_price = c15[i]
        _atr = atr15_arr[i] if (i < len(atr15_arr) and not np.isnan(atr15_arr[i])) else 2.0

        current_stake = base_stake * (mart_mult ** (step - 1)) if use_mart else base_stake

        if in_trade:
            h_bar, l_bar = h15[i], l15[i]
            profit_pts = (cur_price - entry_p) if direction == "BUY" else (entry_p - cur_price)

            # Breakeven management
            if be_enable and not breakeven_set and initial_risk > 0:
                if profit_pts >= be_trigger_rr * initial_risk:
                    buf = be_buffer_pips * 0.1  # approx price buffer
                    current_sl = entry_p + buf if direction == "BUY" else entry_p - buf
                    sl_p = current_sl
                    breakeven_set = True

            # Trailing stop management
            if trail_enable and profit_pts > 0:
                trail_dist = trail_mult * _atr
                if direction == "BUY":
                    new_sl = cur_price - trail_dist
                    if new_sl > current_sl:
                        current_sl = new_sl
                        sl_p = current_sl
                else:
                    new_sl = cur_price + trail_dist
                    if current_sl == 0.0 or new_sl < current_sl:
                        current_sl = new_sl
                        sl_p = current_sl

            # Partial Take Profit check
            if partial_tp_enable and not partial_tp_done and initial_risk > 0:
                if profit_pts >= partial_tp_rr * initial_risk:
                    part_vol = current_stake * (partial_tp_pct / 100.0)
                    part_pnl = (abs(cur_price - entry_p) / initial_risk) * current_stake * (partial_tp_pct / 100.0)
                    trades.append(BtTrade(
                        ts.isoformat(), direction, entry_p, cur_price, sl_p, tp_p,
                        round(part_vol, 2), round(part_pnl, 2), "WIN", step, i,
                        i - entry_bar, round(part_pnl / part_vol * 100, 2) if part_vol > 0 else 0
                    ))
                    current_stake *= (1.0 - (partial_tp_pct / 100.0))
                    partial_tp_done = True

            # Check SL and TP hits
            sl_hit = (l_bar <= sl_p) if direction == "BUY" else (h_bar >= sl_p)
            tp_hit = (h_bar >= tp_p) if direction == "BUY" else (l_bar <= tp_p)

            if tp_hit:
                pnl = (abs(tp_p - entry_p) / initial_risk) * current_stake if initial_risk > 0 else 0.0
                trades.append(BtTrade(
                    ts.isoformat(), direction, entry_p, tp_p, sl_p, tp_p,
                    round(current_stake, 2), round(pnl, 2), "WIN", step, i,
                    i - entry_bar, round(pnl / current_stake * 100, 2) if current_stake > 0 else 0
                ))
                step = 1
                in_trade = False
                continue
            elif sl_hit:
                pnl = -(abs(sl_p - entry_p) / initial_risk) * current_stake if initial_risk > 0 else -current_stake
                trades.append(BtTrade(
                    ts.isoformat(), direction, entry_p, sl_p, sl_p, tp_p,
                    round(current_stake, 2), round(pnl, 2), "LOSS", step, i,
                    i - entry_bar, round(pnl / current_stake * 100, 2) if current_stake > 0 else 0
                ))
                if use_mart:
                    step = step + 1 if step < max_steps else 1
                in_trade = False
                continue
            continue

        # Check Trend
        h4_trend = get_h4_trend(int(t15[i]))
        if h4_trend == 0:
            continue

        sig = None
        calc_sl = 0.0
        risk_pts = 0.0

        if h4_trend == 1:
            for k in range(max(0, i - 10), i - 2):
                c1_h = h15[k]
                c3_l = l15[k + 2]
                if c3_l > c1_h:
                    if cur_price <= c3_l and cur_price >= c1_h:
                        sig = "BUY"
                        calc_sl = min(l15[k:k+3]) - (_atr * atr_sl_buf)
                        risk_pts = cur_price - calc_sl
                        if risk_pts < 1.0:
                            risk_pts = _atr
                        break
        elif h4_trend == -1:
            for k in range(max(0, i - 10), i - 2):
                c1_l = l15[k]
                c3_h = h15[k + 2]
                if c3_h < c1_l:
                    if cur_price >= c3_h and cur_price <= c1_l:
                        sig = "SELL"
                        calc_sl = max(h15[k:k+3]) + (_atr * atr_sl_buf)
                        risk_pts = calc_sl - cur_price
                        if risk_pts < 1.0:
                            risk_pts = _atr
                        break

        if not sig:
            continue

        entry_p = cur_price
        direction = sig
        sl_p = calc_sl
        current_sl = calc_sl
        initial_risk = risk_pts
        tp_p = entry_p + (risk_pts * target_rr) if sig == "BUY" else entry_p - (risk_pts * target_rr)
        breakeven_set = False
        partial_tp_done = False
        entry_bar = i
        in_trade = True

    return trades


# ── Multi-period comparison ────────────────────────────────────────────────

def run_multi_period(bot_id: int, symbol: str, config: dict,
                     periods: list, initial_balance: float = 100.0) -> list:
    """
    Run backtest across multiple time periods for comparison.
    periods: list of (name, date_from, date_to) tuples
    Returns list of BacktestResult.
    """
    results = []
    for name, date_from, date_to in periods:
        try:
            result = run_backtest(bot_id, symbol, date_from, date_to, config,
                                  initial_balance, timeframe="M15")
            result.notes = f"Period: {name}"
            results.append(result)
        except Exception as e:
            logger.warning(f"Multi-period failed for {name}: {e}")
    return results


# ── Main public entry point ─────────────────────────────────────────────────

def run_backtest(
    bot_id: int,
    symbol: str,
    date_from: datetime,
    date_to: datetime,
    config: dict,
    initial_balance: float = 100.0,
    timeframe: str = "M15",
    overrides: dict = None,
    monte_carlo: bool = False,
    mc_simulations: int = 1000,
) -> BacktestResult:
    """
    Run a full backtest for the given bot.
    Uses local CSV data first, falls back to MT5 if needed.
    Supports parameter overrides and Monte Carlo simulation.
    """
    if overrides is None:
        overrides = {}

    start_str = date_from.strftime("%Y-%m-%d")
    end_str = date_to.strftime("%Y-%m-%d")

    logger.info(f"Backtest Bot {bot_id} | {symbol} | {timeframe} | {start_str} -> {end_str}")

    trades = []
    notes = ""
    data_source = "none"
    data_bars = 0

    # Determine required timeframes per bot
    if bot_id == 1:
        rates, source = get_rates(symbol, timeframe, date_from, date_to)
        if rates is None or len(rates) < 50:
            avail = check_data_availability(symbol)
            earliest = avail.get("local", {}).get(timeframe, {}).get("from", "unknown")
            raise RuntimeError(
                f"Only {len(rates) if rates is not None else 0} {timeframe} bars available. "
                f"Earliest data: {earliest}. Try: 1) Use a higher timeframe (H1 has 7+ years), "
                f"2) Shorten date range, 3) Run data downloader: python engine/data_downloader.py"
            )
        data_source = source
        data_bars = len(rates)
        trades = _backtest_bot1(rates, config, overrides)

    elif bot_id == 2:
        ticks, source = get_ticks(symbol, date_from, date_to)
        if ticks is None or len(ticks) < 50:
            raise RuntimeError(
                f"Only {len(ticks) if ticks is not None else 0} ticks available. "
                f"Tick data is limited to recent weeks. Try shorter date range."
            )
        data_source = source
        data_bars = len(ticks)
        trades = _backtest_bot2(ticks, config, overrides)

    elif bot_id == 3:
        rates, source = get_rates(symbol, timeframe, date_from, date_to)
        if rates is None or len(rates) < 50:
            raise RuntimeError(f"Only {len(rates) if rates is not None else 0} {timeframe} bars.")
        data_source = source
        data_bars = len(rates)
        trades = _backtest_bot3(rates, config, overrides)
        notes = "Bot 3 DOM backtest uses momentum+volume proxy (L2 order book not available historically)."

    elif bot_id == 4:
        # Bot 4 needs both M15 and M5
        tf_primary = timeframe
        tf_secondary = "M5" if tf_primary != "M5" else "M15"
        rates_p, source_p = get_rates(symbol, tf_primary, date_from, date_to)
        rates_s, source_s = get_rates(symbol, tf_secondary, date_from, date_to)
        if rates_p is None or len(rates_p) < 20:
            raise RuntimeError(f"Only {len(rates_p) if rates_p is not None else 0} {tf_primary} bars.")
        if rates_s is None or len(rates_s) < 20:
            raise RuntimeError(f"Only {len(rates_s) if rates_s is not None else 0} {tf_secondary} bars.")
        data_source = source_p
        data_bars = len(rates_p)
        trades = _backtest_bot4(rates_p, rates_s, config, overrides)

    elif bot_id == 5:
        # Bot 5 needs M15 and H4
        tf_primary = "M15" if timeframe not in ["M15", "H4"] else timeframe
        rates_m15, source_m15 = get_rates(symbol, "M15", date_from, date_to)
        rates_h4, source_h4 = get_rates(symbol, "H4", date_from - timedelta(days=30), date_to)
        if rates_m15 is None or len(rates_m15) < 20:
            raise RuntimeError(f"Only {len(rates_m15) if rates_m15 is not None else 0} M15 bars available.")
        if rates_h4 is None or len(rates_h4) < 55:
            raise RuntimeError(f"Only {len(rates_h4) if rates_h4 is not None else 0} H4 bars available.")
        data_source = source_m15
        data_bars = len(rates_m15)
        trades = _backtest_bot5(rates_m15, rates_h4, config, overrides)

    else:
        raise ValueError(f"Unknown bot_id: {bot_id}")

    result = _calc_metrics(trades, initial_balance, bot_id, symbol, timeframe,
                           start_str, end_str, data_source, data_bars)
    result.notes = notes

    # Monte Carlo simulation
    if monte_carlo and len(trades) >= 5:
        result.monte_carlo = run_monte_carlo(trades, initial_balance, mc_simulations)

    logger.info(
        f"Backtest complete: {len(trades)} trades, PnL=${result.net_pnl}, "
        f"Sharpe={result.sharpe_ratio}, PF={result.profit_factor}"
    )
    return result
