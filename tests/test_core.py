import pandas as pd
from bot.indicators import add_indicators
from bot.scoring import score_setup,score_legacy_bot_b
from bot.structure import confirmed_pivots
from bot.risk import build_plan

def test_indicators():
    c=pd.Series([100+i*.1 for i in range(100)])
    d=pd.DataFrame({"open":c,"high":c+1,"low":c-1,"close":c,"volume":1000})
    x=add_indicators(d)
    assert all(k in x for k in ["ema9","ema21","ema50","vwap","rsi14","macd_hist","adx14","plus_di","minus_di","atr14","rvol20","volume_sma20"])
def test_scores():
    score,_=score_setup({k:999 for k in ["sweep","reclaim","structure","rsi","macd","ema","vwap","adx_di","volume","volatility"]})
    assert score==100
    assert score_legacy_bot_b({"ema":2,"vwap":1.5,"adx_di":1.5,"macd":2,"regime":2,"timing":1})==10
def test_risk():
    p=build_plan("LONG",100,98,2)
    assert p.stop<98 and p.t2>p.entry
def test_confirmed_pivot():
    d=pd.DataFrame({"high":[1,2,5,2,1,2,3],"low":[0,1,2,1,0,1,2]})
    assert any(p.kind=="HIGH" and p.index==2 for p in confirmed_pivots(d,2,2))

def test_cumulative_volume_is_delta():
    from bot.candles import CandleBuilder
    from datetime import datetime
    from zoneinfo import ZoneInfo
    b=CandleBuilder(); base=datetime(2026,1,5,9,15,tzinfo=ZoneInfo('Asia/Kolkata')).timestamp()
    b.update('NSE:X',base,100,1000)  # startup bar is discarded
    b.update('NSE:X',base+300,101,1120)  # first complete live bar begins
    b.update('NSE:X',base+360,102,1180)
    closed=b.update('NSE:X',base+600,103,1240)
    assert closed['volume']==180

def test_option_contract_validation():
    from bot.option_selector import OptionCandidate,validate_candidate
    c=OptionCandidate('NSE:XCE','CE',100,'01-01-2027',10,10.1,10.05,10000,20000,'token',50)
    assert validate_candidate(c)[0]
