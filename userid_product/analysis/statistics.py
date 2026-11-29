"""Deterministic statistics; all inputs must already belong to the causal cut."""
from collections import Counter
import math
from statistics import median


def robust(values, *, multiplier=6., lower=False, count=False):
    if not values or any(not math.isfinite(x) for x in values):
        raise ValueError("FINITE_REFERENCE_REQUIRED")
    center = median(values)
    mad = median(abs(x-center) for x in values)
    # Explicit nonzero spread avoids zero-MAD threshold==constant false alerts.
    spread = max(multiplier*1.4826*mad,3*math.sqrt(center+1) if count else .05*abs(center),1e-9)
    bound=center-spread if lower else center+spread
    return (max(0.,bound) if lower and count else bound),center,mad


def js_distance(counts, baseline):
    total, ref = sum(counts.values()),sum(baseline.values())
    if total<=0 or ref<=0:
        return None
    result=0.
    for key in sorted(set(counts)|set(baseline)):
        p,q=counts.get(key,0)/total,baseline.get(key,0)/ref
        middle=(p+q)/2
        if p: result+=.5*p*math.log2(p/middle)
        if q: result+=.5*q*math.log2(q/middle)
    return math.sqrt(max(0.,result))


def distribution_test(current, history, *, minimum_windows=12, minimum_samples=30, minimum_current=10):
    """Chronological fit/calibration split; target never contributes to either."""
    if len(history)<minimum_windows or sum(map(lambda x:sum(x.values()),history))<minimum_samples or sum(current.values())<minimum_current:
        return None
    split=max(1,len(history)*2//3)
    train=Counter()
    for row in history[:split]:train.update(row)
    calibration=[x for row in history[split:] if (x:=js_distance(row,train)) is not None]
    score=js_distance(current,train)
    if not calibration or score is None:return None
    threshold,center,mad=robust(calibration)
    return score,max(.2,threshold),center,mad,sum(train.values())+sum(sum(x.values()) for x in history[split:])


def vector(row):
    n=row["count"]
    values=[row["services"][k] for k in sorted(row["services"])]
    return [math.log1p(n),math.log1p(len(values)),max(values,default=0)/max(n,1),
            -math.fsum((v/n)*math.log2(v/n) for v in values) if n else 0.]


def timing(times):
    if len(times)<2 or len(set(times))!=len(times):return None
    gaps=[(b-a)/1e9 for a,b in zip(times,times[1:])]
    mean=sum(gaps)/len(gaps)
    if mean<=0:return None
    return dict(cv=math.sqrt(sum((x-mean)**2 for x in gaps)/len(gaps))/mean,median=median(gaps),
                span=(times[-1]-times[0])/1e9,gaps=len(gaps))


def burst(times, seconds=30):
    left=best=0
    for right,at in enumerate(sorted(times)):
        # Half-open interval: events exactly 30s apart do not share a burst.
        while at-times[left]>=seconds*1_000_000_000:left+=1
        best=max(best,right-left+1)
    return best
