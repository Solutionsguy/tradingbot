"""
engine/data_downloader.py
Bulk historical data downloader: pulls ALL available MT5 history for any symbol
and saves to CSV files for offline backtesting. Much faster than re-fetching each time.
"""

import os
import csv
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

logger = logging.getLogger(__name__)

try:
    import MetaTrader5 as mt5
    MT5_AVAILABLE = True
except ImportError:
    MT5_AVAILABLE = False

DATA_DIR = Path(__file__).parent.parent / "data" / "history"


def _ensure_dir():
    DATA_DIR.mkdir(parents=True, exist_ok=True)


def _csv_path(symbol: str, timeframe: str) -> Path:
    return DATA_DIR / f"{symbol}_{timeframe}.csv"


def _timeframe_name(tf) -> str:
    mapping = {
        1: "M1", 5: "M5", 15: "M15", 30: "M30",
        60: "H1", 240: "H4", 1440: "D1", 10080: "W1", 43200: "MN1",
    }
    return mapping.get(tf, str(tf))


def _timeframe_int(name: str) -> int:
    mapping = {
        "M1": 1, "M5": 5, "M15": 15, "M30": 30,
        "H1": 60, "H4": 240, "D1": 1440, "W1": 10080, "MN1": 43200,
    }
    return mapping.get(name.upper(), 15)


def download_all(symbol: str = "XAUUSD", timeframes: list = None):
    """Download ALL available history for the given symbol across multiple timeframes.
    Saves to CSV files. Returns summary of what was downloaded."""
    if not MT5_AVAILABLE:
        raise RuntimeError("MetaTrader5 not installed")
    if not mt5.initialize():
        logger.error(f"MT5 init failed: {mt5.last_error()}")
        return {"error": f"MT5 init failed: {mt5.last_error()}"}
    _ensure_dir()

    if timeframes is None:
        timeframes = ["M1", "M5", "M15", "M30", "H1", "H4", "D1"]

    summary = {}

    for tf_name in timeframes:
        tf_int = _timeframe_int(tf_name)
        logger.info(f"Downloading {symbol} {tf_name}...")

        # Fetch all available data (up to 50000 bars which is MT5 max)
        rates = mt5.copy_rates_from_pos(symbol, tf_int, 0, 50000)

        if rates is None or len(rates) == 0:
            logger.warning(f"No {tf_name} data available for {symbol}")
            summary[tf_name] = {"bars": 0, "status": "empty"}
            continue

        # Convert to list of dicts
        rows = []
        for r in rates:
            dt = datetime.fromtimestamp(int(r['time']), tz=timezone.utc)
            rows.append({
                'time': int(r['time']),
                'datetime': dt.strftime('%Y-%m-%d %H:%M:%S'),
                'open': round(float(r['open']), 5),
                'high': round(float(r['high']), 5),
                'low': round(float(r['low']), 5),
                'close': round(float(r['close']), 5),
                'tick_volume': int(r['tick_volume']),
                'spread': int(r['spread']),
                'real_volume': int(r['real_volume']),
            })

        # Sort by time
        rows.sort(key=lambda x: x['time'])

        # Write to CSV
        csv_file = _csv_path(symbol, tf_name)
        with open(csv_file, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=[
                'time', 'datetime', 'open', 'high', 'low', 'close',
                'tick_volume', 'spread', 'real_volume'
            ])
            writer.writeheader()
            writer.writerows(rows)

        first_dt = datetime.fromtimestamp(rows[0]['time'], tz=timezone.utc)
        last_dt = datetime.fromtimestamp(rows[-1]['time'], tz=timezone.utc)
        days = (last_dt - first_dt).days

        summary[tf_name] = {
            "bars": len(rows),
            "from": first_dt.strftime('%Y-%m-%d'),
            "to": last_dt.strftime('%Y-%m-%d'),
            "days": days,
            "file": str(csv_file),
            "size_kb": round(csv_file.stat().st_size / 1024, 1),
        }
        logger.info(f"  {tf_name}: {len(rows)} bars, {first_dt.strftime('%Y-%m-%d')} to {last_dt.strftime('%Y-%m-%d')} ({days} days) -> {csv_file.name}")

    return summary


def download_ticks(symbol: str = "XAUUSD", days: int = 90):
    """Download tick data for recent N days (ticks are huge, so limit range)."""
    if not MT5_AVAILABLE:
        raise RuntimeError("MetaTrader5 not installed")
    if not mt5.initialize():
        logger.error(f"MT5 init failed: {mt5.last_error()}")
        return {"error": f"MT5 init failed: {mt5.last_error()}"}
    _ensure_dir()

    now = datetime.now(timezone.utc)
    start = now - timedelta(days=days)

    logger.info(f"Downloading {symbol} ticks for last {days} days...")

    all_ticks = []
    chunk_days = 7
    current = start

    while current < now:
        chunk_end = min(current + timedelta(days=chunk_days), now)
        try:
            ticks = mt5.copy_ticks_range(symbol, current, chunk_end, mt5.COPY_TICKS_ALL)
            if ticks is not None and len(ticks) > 0:
                all_ticks.extend(list(ticks))
        except Exception as e:
            logger.warning(f"Tick chunk failed: {e}")
        current = chunk_end

    if not all_ticks:
        logger.warning("No tick data available")
        return {"bars": 0, "status": "empty"}

    # Deduplicate
    seen = set()
    unique = []
    for t in all_ticks:
        ts = int(t[0])
        if ts not in seen:
            seen.add(ts)
            unique.append(t)
    unique.sort(key=lambda x: int(x[0]))

    # Write CSV
    csv_file = _csv_path(symbol, "TICKS")
    with open(csv_file, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['time', 'bid', 'ask', 'last', 'volume'])
        for t in unique:
            writer.writerow([int(t[0]), round(float(t[1]), 5), round(float(t[2]), 5),
                           round(float(t[3]), 5), int(t[4])])

    first_dt = datetime.fromtimestamp(unique[0][0], tz=timezone.utc)
    last_dt = datetime.fromtimestamp(unique[-1][0], tz=timezone.utc)

    result = {
        "bars": len(unique),
        "from": first_dt.strftime('%Y-%m-%d'),
        "to": last_dt.strftime('%Y-%m-%d'),
        "days": (last_dt - first_dt).days,
        "file": str(csv_file),
        "size_kb": round(csv_file.stat().st_size / 1024, 1),
    }
    logger.info(f"  Ticks: {len(unique)} ticks, {result['from']} to {result['to']}")
    return result


def load_csv(symbol: str, timeframe: str) -> np.ndarray:
    """Load downloaded CSV data as numpy structured array (same format as MT5 rates)."""
    csv_file = _csv_path(symbol, timeframe)

    if not csv_file.exists():
        raise FileNotFoundError(f"No data file: {csv_file}. Run download_all() first.")

    rows = []
    with open(csv_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append((
                int(row['time']),
                float(row['open']),
                float(row['high']),
                float(row['low']),
                float(row['close']),
                int(row['tick_volume']),
                int(row['spread']),
                int(row.get('real_volume', 0)),
            ))

    return np.array(rows, dtype=[
        ('time', 'i8'), ('open', 'f8'), ('high', 'f8'),
        ('low', 'f8'), ('close', 'f8'), ('tick_volume', 'i4'),
        ('spread', 'i4'), ('real_volume', 'i4'),
    ])


def load_ticks_csv(symbol: str) -> np.ndarray:
    """Load downloaded tick CSV data."""
    csv_file = _csv_path(symbol, "TICKS")

    if not csv_file.exists():
        raise FileNotFoundError(f"No tick data: {csv_file}. Run download_ticks() first.")

    rows = []
    with open(csv_file, 'r') as f:
        reader = csv.reader(f)
        next(reader)  # skip header
        for row in reader:
            rows.append((int(row[0]), float(row[1]), float(row[2]),
                        float(row[3]), int(row[4])))

    return np.array(rows)


def get_local_data_info(symbol: str = "XAUUSD") -> dict:
    """Check what CSV data files exist locally."""
    _ensure_dir()
    info = {}

    for csv_file in DATA_DIR.glob(f"{symbol}_*.csv"):
        tf_name = csv_file.stem.replace(f"{symbol}_", "")
        size_kb = csv_file.stat().st_size / 1024

        # Quick scan for date range
        try:
            with open(csv_file, 'r') as f:
                reader = csv.DictReader(f)
                first_row = next(reader)
                last_row = first_row
                count = 1
                for row in reader:
                    last_row = row
                    count += 1

            info[tf_name] = {
                "from": first_row.get('datetime', first_row.get('time', '?'))[:10],
                "to": last_row.get('datetime', last_row.get('time', '?'))[:10],
                "bars": count,
                "size_kb": round(size_kb, 1),
            }
        except Exception:
            info[tf_name] = {"size_kb": round(size_kb, 1), "bars": "?"}

    return info


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO)

    symbol = sys.argv[1] if len(sys.argv) > 1 else "XAUUSD"
    print(f"=== Downloading ALL {symbol} history from MT5 ===\n")

    summary = download_all(symbol)
    print("\n=== Summary ===")
    for tf, info in summary.items():
        if info.get("bars", 0) > 0:
            print(f"  {tf:>4}: {info['bars']:>6} bars | {info['from']} to {info['to']} | {info['days']} days | {info.get('size_kb', 0)} KB")
        else:
            print(f"  {tf:>4}: No data")

    print(f"\n=== Downloading {symbol} TICKS (90 days) ===\n")
    tick_info = download_ticks(symbol, days=90)
    print(f"  Ticks: {tick_info.get('bars', 0)} | {tick_info.get('from', '?')} to {tick_info.get('to', '?')} | {tick_info.get('size_kb', 0)} KB")

    print(f"\nAll data saved to: {DATA_DIR}")
