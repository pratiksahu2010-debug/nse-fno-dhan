import pandas as pd
import numpy as np


def ema(series, n):
    return series.ewm(span=n, adjust=False, min_periods=n).mean()


def rsi(close, n=14):
    delta = close.diff()
    up = delta.clip(lower=0)
    down = -delta.clip(upper=0)
    avg_up = up.ewm(alpha=1/n, adjust=False, min_periods=n).mean()
    avg_down = down.ewm(alpha=1/n, adjust=False, min_periods=n).mean()
    rs = avg_up / avg_down.replace(0, np.nan)
    result = 100 - 100 / (1 + rs)
    return result.where(avg_down != 0, 100).where(avg_up != 0, 0)


def atr(df, n=14):
    previous_close = df.close.shift()
    true_range = pd.concat([
        df.high - df.low,
        (df.high - previous_close).abs(),
        (df.low - previous_close).abs(),
    ], axis=1).max(axis=1)
    return true_range.ewm(alpha=1/n, adjust=False, min_periods=n).mean()


def adx_di(df, n=14):
    up = df.high.diff()
    down = -df.low.diff()
    plus_dm = up.where((up > down) & (up > 0), 0.0)
    minus_dm = down.where((down > up) & (down > 0), 0.0)
    previous_close = df.close.shift()
    true_range = pd.concat([
        df.high - df.low,
        (df.high - previous_close).abs(),
        (df.low - previous_close).abs(),
    ], axis=1).max(axis=1)
    average_range = true_range.ewm(alpha=1/n, adjust=False, min_periods=n).mean()
    plus = 100 * plus_dm.ewm(alpha=1/n, adjust=False, min_periods=n).mean() / average_range
    minus = 100 * minus_dm.ewm(alpha=1/n, adjust=False, min_periods=n).mean() / average_range
    dx = 100 * (plus - minus).abs() / (plus + minus).replace(0, np.nan)
    return dx.ewm(alpha=1/n, adjust=False, min_periods=n).mean(), plus, minus


def add_indicators(df):
    x = df.copy().sort_index()
    for n in (9, 21, 50):
        x[f"ema{n}"] = ema(x.close, n)
    x["rsi14"] = rsi(x.close)
    x["macd"] = ema(x.close, 12) - ema(x.close, 26)
    x["macd_signal"] = x.macd.ewm(span=9, adjust=False, min_periods=9).mean()
    x["macd_hist"] = x.macd - x.macd_signal
    x["atr14"] = atr(x)
    x["adx14"], x["plus_di"], x["minus_di"] = adx_di(x)
    x["volume_sma20"] = x.volume.rolling(20, min_periods=20).mean()
    x["rvol20"] = x.volume / x.volume.shift().rolling(20, min_periods=20).mean()
    typical = (x.high + x.low + x.close) / 3
    session_key = pd.Index(x.index.date) if isinstance(x.index, pd.DatetimeIndex) else pd.Index([0] * len(x))
    cumulative_pv = (typical * x.volume).groupby(session_key).cumsum()
    cumulative_volume = x.volume.groupby(session_key).cumsum().replace(0, np.nan)
    x["vwap"] = cumulative_pv / cumulative_volume
    session_count = pd.Series(1.0, index=x.index).groupby(session_key).cumsum()
    x["session_mean"] = typical.groupby(session_key).cumsum() / session_count
    x["ema21_slope"] = x.ema21.diff(3) / 3
    x["atr_pct"] = x.atr14 / x.close.replace(0, np.nan) * 100
    return x
