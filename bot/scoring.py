WEIGHTS={"sweep":20,"reclaim":15,"structure":15,"rsi":10,"macd":10,"ema":10,"vwap":5,"adx_di":5,"volume":5,"volatility":5}
def score_setup(evidence):
    parts={k:max(0,min(v,float(evidence.get(k,0)))) for k,v in WEIGHTS.items()}
    return round(sum(parts.values())),parts
def classify(score):
    return "REJECT" if score<65 else "WATCH" if score<75 else "CONFIRMED" if score<85 else "HIGH_PRIORITY"

# Preserve the previously specified Bot B 10-point model, isolated from the new 100-point engines.
BOT_B_WEIGHTS={"ema":2.0,"vwap":1.5,"adx_di":1.5,"macd":2.0,"regime":2.0,"timing":1.0}
def score_legacy_bot_b(e):
    return round(sum(min(BOT_B_WEIGHTS[k],max(0,float(e.get(k,0)))) for k in BOT_B_WEIGHTS),2)
