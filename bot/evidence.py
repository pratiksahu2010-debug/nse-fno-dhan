def indicator_evidence(df, direction, engine, is_index=False,
                        min_adx_full=20.0, min_adx_partial=15.0):
    c, p = df.iloc[-1], df.iloc[-2]
    bull = direction == "LONG"
    ev = {}
    ev["sweep"] = 16
    ev["reclaim"] = 15
    ev["structure"] = 8 if engine == "A" else 0
    ev["rsi"] = 10 if ((c.rsi14 > p.rsi14 and c.rsi14 > 45)
                       if bull else (c.rsi14 < p.rsi14 and c.rsi14 < 55)) else 3
    ev["macd"] = 10 if ((c.macd_hist > p.macd_hist)
                        if bull else (c.macd_hist < p.macd_hist)) else 3
    ema_stack = ((c.ema9 > c.ema21 and c.ema21_slope > 0)
                 if bull else (c.ema9 < c.ema21 and c.ema21_slope < 0))
    ema50_context = (c.close > c.ema50) if bull else (c.close < c.ema50)
    ev["ema"] = 10 if ema_stack and ema50_context else 7 if ema_stack else 4 if ema50_context else 0
    if is_index:
        ev["vwap"] = 5 if ((c.close > c.session_mean) if bull else
                           (c.close < c.session_mean)) else 0
        ev["volume"] = 0
    else:
        ev["vwap"] = 5 if ((c.close > c.vwap) if bull else (c.close < c.vwap)) else 0
        import math
        rv = float(c.rvol20) if math.isfinite(float(c.rvol20)) else 0
        ev["volume"] = 5 if rv >= 1.5 else 3 if rv >= 1 else 0

    # Directional DI alignment is useful only when ADX shows at least some trend
    # strength. Low ADX retains a small score rather than hard-rejecting reversals.
    adx = float(c.adx14)
    aligned = (c.plus_di > c.minus_di) if bull else (c.minus_di > c.plus_di)
    ev["adx_di"] = (5 if adx >= min_adx_full else
                    3 if adx >= min_adx_partial else 1) if aligned else 0
    ev["volatility"] = 5 if .05 <= float(c.atr_pct) <= 2.5 else 2
    return ev
