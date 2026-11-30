"""Count the operations behind a target metric and sample its distinct causes."""
from userid_product.eligibility import actor


COUNT_FIELDS=('requests','target_inputs','executed','reported_success','access_denied','rate_limited','other_attempts')


def empty_counts():
    return dict.fromkeys(COUNT_FIELDS,0)


def operation(body,eligible):
    attempt=body['observations']['attempt']
    kind=({'ACCESS_DENIED':'access_denied','RATE_LIMIT':'rate_limited'}.get(attempt['kind'],'other_attempts')
          if attempt else 'executed')
    success=not attempt and body['result']['api_outcome']=='REPORTED_SUCCESS'
    return [body['occurred_at_ns'],bool(eligible),kind,bool(success)]


def add_operation(counts,event):
    counts['requests']+=1;counts['target_inputs']+=int(event[1])
    counts[event[2]]+=1;counts['reported_success']+=int(event[3])


def combine_counts(values):
    result=empty_counts()
    for value in values:
        for name in COUNT_FIELDS:result[name]+=value.get(name,0)
    return result


def role(counts):
    attempted=counts['access_denied']+counts['rate_limited']+counts['other_attempts']
    return 'REQUESTED_OR_EXECUTED' if attempted and counts['executed'] else 'REQUESTED' if attempted else 'EXECUTED'


def representative(items,key,limit=64):
    """One example per cause before filling spare slots; stable input order."""
    first={};rest=[]
    for item in items:
        group=key(item)
        if group not in first:
            if len(first)<limit:
                first[group]=item
                if len(first)+len(rest)>limit:rest.pop()
        elif len(first)+len(rest)<limit:rest.append(item)
    return list(first.values())+rest


def retain(target,witness,token):
    """Keep a bounded historical sample with a representative per target."""
    groups=target['witness_groups'];proof=target['witnesses'];bid=witness['behavior_key']
    if bid in groups:return
    if len(proof)==64:
        if token in groups.values():return
        from collections import Counter
        counts=Counter(groups.values())
        victim=next((w for w in reversed(proof) if counts[groups[w['behavior_key']]]>1),None)
        if victim is None:return
        proof.remove(victim);groups.pop(victim['behavior_key'])
    proof.append(witness);groups[bid]=token


def witnesses(finding,bodies):
    from userid_product.evidence import applicability
    # Deduplicate before capping, including the source-wide population case.
    unique={b['behavior_key']:b for b in bodies if applicability(finding,b)[0]=='MATCHES_SIGNAL'}
    selected=list(unique.values())
    if finding['method']=='shared_targets':
        selected=representative(selected,actor)
    elif finding['method'] in ('target_diversity','long_target_enumeration') and finding['dimension']:
        axis=finding['dimension'].rpartition('::')[2]
        selected=representative(selected,lambda b:b['features']['input']['data']['inquiry_subjects_v1'][axis])
    return [dict(behavior_key=b['behavior_key'],behavior_revision=b['revision']) for b in selected[:64]]
