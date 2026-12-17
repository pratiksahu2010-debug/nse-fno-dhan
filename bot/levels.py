import math

def previous_session_levels(daily):
    """Levels from the latest completed daily candle, ascending by session date."""
    if daily is None or len(daily) < 1:
        raise ValueError("Need at least one completed NSE daily candle")
    previous = daily.iloc[-1]
    values = {"PDH": float(previous.high), "PDL": float(previous.low), "PDC": float(previous.close)}
    if not all(math.isfinite(value) for value in values.values()):
        raise ValueError("Previous-session levels contain non-finite values")
    if values["PDH"] <= 0 or values["PDL"] <= 0 or values["PDH"] < values["PDL"]:
        raise ValueError("Previous-session high/low levels are invalid")
    if not values["PDL"] <= values["PDC"] <= values["PDH"]:
        raise ValueError("Previous-session close is outside its high/low range")
    return values


def previous_week_levels(weekly):
    """Levels from the latest fully completed weekly candle."""
    if weekly is None or len(weekly) < 1:
        raise ValueError("Need at least one completed NSE weekly candle")
    previous = weekly.iloc[-1]
    high, low = float(previous.high), float(previous.low)
    if not math.isfinite(high) or not math.isfinite(low) or low <= 0 or high < low:
        raise ValueError("Previous-week high/low levels are invalid")
    return {"PWH": high, "PWL": low}
