"""Exact complete-period reducers, shared by 1h/1d/7d detectors."""
from userid_product.storage.protocol import FIVE
from collections import Counter


def rolling_targets(end_ns,lookup,method,dimension,policy):
    """Maximum exact 300s interval across a grid boundary, with its own proof."""
    events=[];samples=total=0
    for at in (end_ns-2*FIVE,end_ns-FIVE):
        available,row=lookup(at)
        if not available:return None
        target=(row or {}).get("targets",{}).get(dimension)
        if target is None:continue
        if (target["limited"] or target.get("events_limited",True)
                or target["covered"]<policy.coverage*target["total"]):return None
        events.extend(target["events"]);samples+=target["covered"];total+=target["total"]
    events.sort(key=lambda e:(int(e[0]),e[2]));counts=Counter();left=0;best=0;winning=None;span=None
    for right,event in enumerate(events):
        counts[event[1]]+=1
        while int(event[0])-int(events[left][0])>=FIVE:
            token=events[left][1];counts[token]-=1
            if not counts[token]:del counts[token]
            left+=1
        if int(event[0])<end_ns-FIVE:continue
        token=min(counts,key=lambda k:(-counts[k],k))
        value=counts[token] if method=="repeated_target" else len(counts)
        if value>best:
            best=value;winning=token if method=="repeated_target" else None
            span=(left,right)
    selected=events[span[0]:span[1]+1] if span else []
    return dict(value=best,samples=samples,total=total,eligible=samples,subject_token=winning,
        start_ns=selected[0][0] if selected else str(end_ns-FIVE),
        end_ns=str(int(selected[-1][0])+1) if selected else str(end_ns),
        witnesses=[dict(behavior_key=e[2],behavior_revision=e[3]) for e in selected if winning is None or e[1]==winning][:64])


def collect(end_ns,horizon,lookup,method,dimension,policy):
    values=set();samples=0;counts=Counter()
    for at in range(end_ns-horizon*FIVE,end_ns,FIVE):
        available,row=lookup(at)
        if not available:return None
        if row is None:continue
        if method in ("multi_scale_rate","long_ip_rotation"):samples+=row["count"]
        if method=="multi_scale_rate":continue
        if method=="long_ip_rotation":
            if row["count"] and (row["ip_covered"]<policy.coverage*row["count"] or "ips" in row["limited"]):return None
            values.update(row["ips"])
        else:
            target=row["targets"].get(dimension)
            if target:
                samples+=target["covered"]
                if target["limited"] or not target["total"] or target["covered"]<policy.coverage*target["total"]:return None
                values.update(target["counts"]);counts.update(target["counts"])
        if len(values)>policy.distinct_values:return None
    return (samples if method=="multi_scale_rate" else max(counts.values(),default=0) if method=="repeated_target" else len(values)),samples
