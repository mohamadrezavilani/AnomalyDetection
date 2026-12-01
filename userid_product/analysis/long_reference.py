"""Stream one actor's period contributions, retain only fitted scalar results.

Complete windows, exact target unions and request counts preserve the full
reader's semantics. Histories and sets are discarded between actors.
"""
from collections import Counter
from itertools import groupby
from userid_product.storage.protocol import FIVE
from .statistics import robust
from .periods import rolling_targets,reference_peak_usable
from .target_evidence import empty_counts,combine_counts


def ready(ref,policy):
    if ref['status']!='AVAILABLE':return False
    summary=ref['summary'];counts=summary['counts']
    total=sum(counts.get(k,0) for k in ('COMPLETE','PENDING','CONFLICT','EXPIRED'))
    return summary['source_complete'] and (not total or counts.get('COMPLETE',0)>=policy.coverage*total)


def _bucket():
    return dict(count=0,ips=set(),ip_bad=False,targets={},samples=Counter(),bad=set(),witnesses={},operations={})


def _add(bucket,row,names,policy,target_period,reserve):
    bucket['count']+=row['count']
    if row['count'] and (row['ip_covered']<policy.coverage*row['count'] or 'ips' in row['limited']):bucket['ip_bad']=True
    if not bucket['ip_bad']:
        for ip in row['ips']:
            if ip not in bucket['ips']:reserve(384);bucket['ips'].add(ip)
        if len(bucket['ips'])>policy.distinct_values:bucket['ip_bad']=True;bucket['ips'].clear()
    for name in names:
        target=row['targets'].get(name)
        if target is None:continue
        if target_period:
            bucket['operations'][name]=combine_counts([bucket['operations'].get(name,{}),target.get('operation_counts',{})])
        bucket['samples'][name]+=target['covered']
        if target['limited'] or not target['total'] or target['covered']<policy.coverage*target['total']:
            bucket['bad'].add(name)
        values=bucket['targets'].setdefault(name,Counter())
        if name not in bucket['bad']:
            for token,n in target['counts'].items():
                if token not in values:reserve(384)
                values[token]+=n
            if len(values)>policy.distinct_values:bucket['bad'].add(name);values.clear()
        if target_period:
            witnesses=bucket['witnesses'].setdefault(name,{})
            for w in target['witnesses']:
                token=target.get('witness_groups',{}).get(w['behavior_key'])
                if token and token not in witnesses and len(witnesses)<64:reserve(512);witnesses[token]=w


def reduce_rows(references,rows,current,end_ns,reference_start,policy,budget):
    available={int(r['start_ns']) for r in references if ready(r,policy)}
    horizons=policy.horizons
    complete={}
    for horizon in set(horizons)|{2}:
        starts=Counter((end_ns-at-1)//(horizon*FIVE) for at in available)
        # The current window is checked by evaluate's source gate.
        starts[0]+=1
        complete[horizon]={i for i,n in starts.items() if n==horizon
            and end_ns-(i+1)*horizon*FIVE>=reference_start}
    result={}
    grouped=iter(groupby(rows,key=lambda item:item['entity_id']))
    pending=next(grouped,None)
    for eid,row in sorted(current.items()):
        if row['kind']!='ACTOR':continue
        names=sorted(row['targets']);buckets={h:{} for h in horizons}
        rolling={};rolling_rows={};rolling_index=None;rolling_unavailable=set()
        def finish_rolling():
            if rolling_index not in complete[2]:return
            block_end=end_ns-rolling_index*2*FIVE
            def lookup(at):return at in available or at==end_ns-FIVE,rolling_rows.get(at)
            for name in names:
                for method in ('repeated_target','target_diversity'):
                    value=rolling_targets(block_end,lookup,method,name,policy)
                    if value is not None and (rolling_index==0 or reference_peak_usable(value)):
                        rolling.setdefault((method,name),{})[rolling_index]=(value if rolling_index==0 else
                            dict(value=value['value'],samples=value['samples']))
                    else:rolling_unavailable.add((method,name,rolling_index))
        retained=0
        def reserve(size):
            nonlocal retained
            retained+=size
            if retained>budget.limit-budget.bytes:
                from userid_product.storage import StorageError
                raise StorageError('LONG_REFERENCE_AGGREGATION_BYTES_BUDGET')
        while pending and pending[0]<eid:
            for _ in pending[1]:pass
            pending=next(grouped,None)
        def consume(at,body):
            nonlocal rolling_index,rolling_rows
            index=(end_ns-at-1)//(2*FIVE)
            if rolling_index is not None and index!=rolling_index:
                finish_rolling();rolling_rows={}
            rolling_index=index;rolling_rows[at]=body
            for h in horizons:
                i=(end_ns-at-1)//(h*FIVE)
                if i not in complete[h]:continue
                if i not in buckets[h]:reserve(1024+256*len(names));buckets[h][i]=_bucket()
                b=buckets[h][i]
                _add(b,body,names,policy,i==0,reserve)
        if pending and pending[0]==eid:
            for old in pending[1]:consume(old['start_ns'],old['body'])
            pending=next(grouped,None)
        consume(end_ns-FIVE,row)
        finish_rolling()
        fitted={}
        for h in horizons:
            combinations=[('multi_scale_rate',None),('long_ip_rotation',None)]+[('long_target_enumeration',name) for name in names]
            for method,name in combinations:
                def measurement(index):
                    b=buckets[h].get(index)
                    if b is None:return 0,0
                    if method=='multi_scale_rate':return b['count'],b['count']
                    if method=='long_ip_rotation':return (None if b['ip_bad'] else len(b['ips'])),b['count']
                    return (None if name in b['bad'] else len(b['targets'].get(name,{}))),b['samples'][name]
                observed=measurement(0)[0] if 0 in complete[h] else None
                history=[measurement(i) for i in sorted(complete[h],reverse=True) if i>0]
                history=[v for v in history if v[0] is not None]
                samples=sum(n for _,n in history)
                threshold,center,mad=robust([v for v,_ in history],multiplier=policy.mad_multiplier,count=True) if history else (None,None,None)
                current_bucket=buckets[h].get(0,{})
                fitted[str(h)+'|'+method+'|'+str(name)]=dict(observed=observed,threshold=threshold,center=center,mad=mad,
                    samples=samples,periods=len(history),windows=len(history)*h,
                    witnesses=list(current_bucket.get('witnesses',{}).get(name,{}).values()) if name else [],
                    witness_groups={w['behavior_key']:token for token,w in current_bucket.get('witnesses',{}).get(name,{}).items()} if name else {},
                    operation_counts=current_bucket.get('operations',{}).get(name,empty_counts()) if name and 0 in complete[h] else None)
        for name in names:
            for method in ('repeated_target','target_diversity'):
                values=rolling.get((method,name),{})
                # A completely absent actor contributes known zero only in a
                # fully covered period; limited events remain unavailable.
                history=[values.get(i,dict(value=0,samples=0)) for i in sorted(complete[2],reverse=True)
                    if i>0 and (method,name,i) not in rolling_unavailable]
                threshold,center,mad=robust([v['value'] for v in history],multiplier=policy.mad_multiplier,count=True) if history else (None,None,None)
                signal=values.get(0)
                fitted['2|'+method+'|'+name]=dict(observed=signal['value'] if signal else None,
                    threshold=threshold,center=center,mad=mad,samples=sum(v['samples'] for v in history),
                    periods=len(history),windows=2*len(history),witnesses=[],signal=signal)
        budget.add(fitted);result[eid]=fitted
    return result
