from dataclasses import dataclass
@dataclass(frozen=True)
class Plan:
    direction:str; entry:float; stop:float; t1:float; t2:float; t3:float; risk:float
def build_plan(direction,entry,sweep_extreme,atr_value,buffer_atr=.15):
    if atr_value<=0: raise ValueError("ATR must be positive")
    if direction=="LONG":
        stop=min(sweep_extreme,entry)-buffer_atr*atr_value; risk=entry-stop
        return Plan(direction,entry,stop,entry+1.5*risk,entry+2.5*risk,entry+4*risk,risk)
    if direction=="SHORT":
        stop=max(sweep_extreme,entry)+buffer_atr*atr_value; risk=stop-entry
        return Plan(direction,entry,stop,entry-1.5*risk,entry-2.5*risk,entry-4*risk,risk)
    raise ValueError("direction must be LONG or SHORT")
