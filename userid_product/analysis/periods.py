"""Exact complete-period reducers, shared by 1h/1d/7d detectors."""
from userid_product.storage.protocol import FIVE
from collections import Counter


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
