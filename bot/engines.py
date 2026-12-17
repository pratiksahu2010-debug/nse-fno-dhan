from dataclasses import dataclass, asdict
from .scoring import score_setup, classify
from .structure import confirmed_pivots

@dataclass
class Setup:
    symbol: str
    direction: str
    level: float
    extreme: float
    trigger: float
    created_at: str
    created_index: int
    status: str = 'WAIT_TRIGGER'

class PDHPDLReversal:
    """PDH/PDL/PWH/PWL sweep -> reclaim -> later break of sweep-bar extreme."""
    def __init__(self, max_wait_bars=6):
        self.active = {}; self.max_wait_bars = max_wait_bars

    def export_symbol_state(self, symbol):
        return [{"level_name": level_name, **asdict(setup)}
                for (setup_symbol, level_name, _), setup in self.active.items()
                if setup_symbol == symbol]

    def restore_symbol_state(self, symbol, df, records):
        restored = 0
        for record in records or []:
            try:
                level_name = str(record["level_name"])
                created_at = str(record["created_at"])
                matches = [i for i, stamp in enumerate(df.index) if str(stamp) == created_at]
                if not matches:
                    continue
                values = {name: record[name] for name in Setup.__dataclass_fields__ if name in record}
                values["created_index"] = matches[-1]
                setup = Setup(**values)
                if len(df) - 1 - setup.created_index > self.max_wait_bars:
                    continue
                self.active[(symbol, level_name, setup.direction)] = setup
                restored += 1
            except (KeyError, TypeError, ValueError):
                continue
        return restored

    def evaluate(self, symbol, df, levels, evidence_fn):
        if len(df) < 60: return None
        c = df.iloc[-1]; idx = len(df)-1; atr = float(c.atr14)
        if not atr or atr <= 0: return None
        for name, raw_level, direction in [('PDL',levels.get('PDL'),'LONG'),('PDH',levels.get('PDH'),'SHORT'),
                                           ('PWL',levels.get('PWL'),'LONG'),('PWH',levels.get('PWH'),'SHORT')]:
            if raw_level is None: continue
            level = float(raw_level); key = (symbol,name,direction); setup = self.active.get(key)
            if setup is None:
                depth = level-float(c.low) if direction == 'LONG' else float(c.high)-level
                swept = float(c.low) < level if direction == 'LONG' else float(c.high) > level
                reclaimed = float(c.close) > level if direction == 'LONG' else float(c.close) < level
                if swept and reclaimed and .05*atr <= depth <= .75*atr:
                    self.active[key] = Setup(symbol,direction,level,
                        float(c.low if direction=='LONG' else c.high),
                        float(c.high if direction=='LONG' else c.low),str(df.index[-1]),idx)
                continue
            if idx - setup.created_index > self.max_wait_bars:
                self.active.pop(key,None); continue
            # Entry trigger must occur on a later completed candle, not on the sweep candle.
            triggered = float(c.close) > setup.trigger if direction == 'LONG' else float(c.close) < setup.trigger
            if triggered:
                ev = evidence_fn(df,direction,'A'); score,parts = score_setup(ev)
                setup.status = 'TRIGGERED'; self.active.pop(key,None)
                return {'engine':'A','symbol':symbol,'direction':direction,'level_name':name,'level':level,
                        'entry':float(c.close),'sweep_extreme':setup.extreme,'trigger':setup.trigger,
                        'score':score,'grade':classify(score),'components':parts,'time':str(df.index[-1])}
        return None

class SwingSweepCHOCH:
    """Confirmed 3x3 pivot sweep/reclaim then break of last confirmed opposing pivot."""
    def __init__(self, max_pivot_age=48): self.max_pivot_age = max_pivot_age

    def evaluate(self, symbol, df, evidence_fn):
        if len(df) < 80: return None
        pivots = confirmed_pivots(df,3,3); current_index=len(df)-1; c=df.iloc[-1]
        highs=[p for p in pivots if p.kind=='HIGH' and current_index-p.index<=self.max_pivot_age]
        lows=[p for p in pivots if p.kind=='LOW' and current_index-p.index<=self.max_pivot_age]
        if not highs or not lows: return None
        # Latest confirmed pivot low/high supplies liquidity; the most recent opposite pivot
        # that predates it supplies the structural CHoCH threshold.
        for direction, liquidity, opposite in [('LONG',lows,highs),('SHORT',highs,lows)]:
            sweep=liquidity[-1]
            prior_opposite=[p for p in opposite if p.index < sweep.index]
            if not prior_opposite: continue
            structure=prior_opposite[-1]
            atr=float(c.atr14)
            if not atr or atr<=0: continue
            if direction=='LONG':
                depth=sweep.price-float(c.low)
                reclaimed=float(c.low)<sweep.price and float(c.close)>sweep.price
                choch=float(c.close)>structure.price
            else:
                depth=float(c.high)-sweep.price
                reclaimed=float(c.high)>sweep.price and float(c.close)<sweep.price
                choch=float(c.close)<structure.price
            if reclaimed and .05*atr<=depth<=.75*atr and choch:
                ev=evidence_fn(df,direction,'B'); ev['structure']=15
                score,parts=score_setup(ev)
                return {'engine':'B','symbol':symbol,'direction':direction,'level_name':'SWING_'+sweep.kind,
                        'level':sweep.price,'entry':float(c.close),'sweep_extreme':float(c.low if direction=='LONG' else c.high),
                        'choch_level':structure.price,'score':score,'grade':classify(score),
                        'components':parts,'time':str(df.index[-1])}
        return None
