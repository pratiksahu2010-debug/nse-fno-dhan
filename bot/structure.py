from dataclasses import dataclass
import numpy as np

@dataclass(frozen=True)
class Pivot:
    index: int
    price: float
    kind: str

def confirmed_pivots(df,left=3,right=3):
    out=[]
    # At confirmation index j, pivot i=j-right is now knowable.
    for j in range(left+right,len(df)):
        i=j-right
        hs=df.high.iloc[i-left:i+right+1]; ls=df.low.iloc[i-left:i+right+1]
        if df.high.iloc[i]==hs.max() and (hs==df.high.iloc[i]).sum()==1:
            out.append(Pivot(i,float(df.high.iloc[i]),"HIGH"))
        if df.low.iloc[i]==ls.min() and (ls==df.low.iloc[i]).sum()==1:
            out.append(Pivot(i,float(df.low.iloc[i]),"LOW"))
    return out

def equal_level_groups(pivots,kind,tolerance):
    groups=[]
    for p in [p for p in pivots if p.kind==kind]:
        group=next((g for g in groups if abs(np.mean([q.price for q in g])-p.price)<=tolerance),None)
        if group is None: groups.append([p])
        else: group.append(p)
    return [g for g in groups if len(g)>=2]
