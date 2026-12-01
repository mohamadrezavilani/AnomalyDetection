"""Exact complete-period reducers, shared by 1h/1d/7d detectors."""
from userid_product.storage.protocol import FIVE
from collections import Counter
from heapq import heappush,heappop
from .target_evidence import empty_counts,add_operation,representative


def reference_peak_usable(signal):
    """A low covered interval cannot stand in for a higher censored peak.

    Current positive signals can use their own covered proof. Historical fits
    need a comparable maximum; otherwise missing inputs would lower the model.
    """
    return bool(signal is not None and signal['covered'] and signal['search_covered']
        and signal.get('incomplete_peak',0)<=signal['value'])


def rolling_targets(end_ns,lookup,method,dimension,policy):
    """Maximum exact 300s interval across a grid boundary, with its own proof."""
    events=[];operations=[];samples=total=0
    for at in (end_ns-2*FIVE,end_ns-FIVE):
        available,row=lookup(at)
        if not available:return None
        target=(row or {}).get("targets",{}).get(dimension)
        if target is None:continue
        if target["limited"] or target.get("events_limited",True) or target.get('operations_limited',True):return None
        events.extend(target["events"]);samples+=target["covered"];total+=target["total"]
        operations.extend(target['operations'])
    events.sort(key=lambda e:(int(e[0]),e[2]));operations.sort(key=lambda e:int(e[0]))
    # Compare the exact 300s interval ending at each observed target. Coverage
    # participates in selection, so an incomplete larger/tied peak cannot hide
    # a supported one. Each operation/target enters and leaves its counters once.
    ends={end_ns}
    ends.update(int(e[0])+1 for e in events)
    values=Counter();heap=[];left=right=op_left=op_right=0
    counts=empty_counts();best=0;winning=None;span=None;rank=None
    begin=end_ns-FIVE;finish=end_ns;selected_counts=None;incomplete_peak=0
    def change(token,delta):
        values[token]+=delta
        if not values[token]:del values[token]
        elif method=='repeated_target':heappush(heap,(-values[token],token))
    def remove_operation(event):
        counts['requests']-=1;counts['target_inputs']-=int(event[1])
        counts[event[2]]-=1;counts['reported_success']-=int(event[3])
    for end in sorted(at for at in ends if end_ns-FIVE<at<=end_ns):
        start=end-FIVE
        while right<len(events) and int(events[right][0])<end:
            change(events[right][1],1);right+=1
        while left<right and int(events[left][0])<start:
            change(events[left][1],-1);left+=1
        while op_right<len(operations) and int(operations[op_right][0])<end:
            add_operation(counts,operations[op_right]);op_right+=1
        while op_left<op_right and int(operations[op_left][0])<start:
            remove_operation(operations[op_left]);op_left+=1
        if not values:continue
        token=None
        if method=='repeated_target':
            while heap and -heap[0][0]!=values.get(heap[0][1],0):heappop(heap)
            token=heap[0][1]
        value=values[token] if token is not None else len(values)
        covered=counts['target_inputs']>=policy.coverage*counts['requests']
        if not covered:incomplete_peak=max(incomplete_peak,value)
        candidate=(covered,value,counts['target_inputs']/max(1,counts['requests']),counts['target_inputs'],end)
        if rank is None or candidate>rank:
            rank=candidate;best=value;winning=token;span=(left,right)
            begin=start;finish=end;selected_counts=dict(counts)
    selected=events[span[0]:span[1]] if span else []
    # With no known target, keep the final interval's actual unknown operations.
    counts=selected_counts if selected_counts is not None else counts
    proof=[e for e in selected if winning is None or e[1]==winning]
    if winning is None:proof=representative(proof,lambda e:e[1])
    return dict(value=best,samples=samples,total=counts['requests'],eligible=counts['target_inputs'],subject_token=winning,
        covered=not counts['requests'] or counts['target_inputs']>=policy.coverage*counts['requests'],
        search_covered=not total or samples>=policy.coverage*total,incomplete_peak=incomplete_peak,
        operation_counts=counts,start_ns=str(begin),end_ns=str(finish),
        witnesses=[dict(behavior_key=e[2],behavior_revision=e[3]) for e in proof[:64]])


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
