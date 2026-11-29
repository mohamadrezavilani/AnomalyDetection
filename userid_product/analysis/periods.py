"""Exact complete-period reducers, shared by 1h/1d/7d detectors."""
from userid_product.storage.protocol import FIVE


def collect(end_ns,horizon,lookup,method,dimension,policy):
    values=set();samples=0
    for at in range(end_ns-horizon*FIVE,end_ns,FIVE):
        available,row=lookup(at)
        if not available:return None
        if row is None:continue
        samples+=row["count"]
        if method=="multi_scale_rate":continue
        if method=="long_ip_rotation":
            if row["count"] and (row["ip_covered"]<policy.coverage*row["count"] or "ips" in row["limited"]):return None
            values.update(row["ips"])
        else:
            target=row["targets"].get(dimension)
            if target:
                if target["limited"] or not target["total"] or target["covered"]<policy.coverage*target["total"]:return None
                values.update(target["counts"])
        if len(values)>policy.distinct_values:return None
    return (samples if method=="multi_scale_rate" else len(values)),samples
