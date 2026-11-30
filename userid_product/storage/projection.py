"""Versioned SQL projections for bounded short and long analysis inputs."""
from compact_behavior.extract import digest
from dataclasses import replace
import hashlib
import hmac
import secrets

_ISSUER_KEY=secrets.token_bytes(32)

META=('version','policy','counts','source_complete')
MANIFEST=META+('actor_population','actor_vectors','actor_scalars','target_peers','peer_rates',
    'sequence_pool','sequence_profiles','sequence_limited')
FIELDS=('kind','key','count','services','ips','ip_covered','identity_covered','codes','code_covered','shapes',
    'shape_covered','numeric','latency','span','business','business_covered','workflows','workflow_covered',
    'attempts','attempt_groups','limited')


def object_sql(column,fields):
    return 'json_build_object('+','.join("'"+k+"',"+column+"->'"+k+"'" for k in fields)+')'


def entity_sql():
    base=','.join("'"+k+"',e.body->'"+k+"'" for k in FIELDS)
    target="""(SELECT COALESCE(json_object_agg(t.key,json_build_object(
        'total',t.value->'total','covered',t.value->'covered','identified_covered',t.value->'identified_covered',
        'attempt_requests',t.value->'attempt_requests','limited',t.value->'limited',
        'operation_counts',t.value->'operation_counts',
        'maximum',(SELECT COALESCE(max(value::text::bigint),0) FROM json_each(t.value->'counts')),
        'distinct',(SELECT count(*) FROM json_each(t.value->'counts')),
        'shared_max',(SELECT COALESCE(max(json_array_length(value)),0) FROM json_each(e.body->'shared_targets'->t.key)))),
        '{}'::json) FROM json_each(e.body->'targets') t)"""
    # Exact target events are needed only for the adjacent-window detector.
    return "json_build_object("+base+",'actors',json_build_array(),'actor_count',json_array_length(e.body->'actors'),"+\
        "'shared_targets','{}'::json,'targets',CASE WHEN e.start_ns=%s AND e.entity_id LIKE 'ACTOR:%%' THEN e.body->'targets' ELSE "+target+\
        " END,'events',CASE WHEN e.start_ns=%s AND json_array_length(e.body->'events')>0 THEN json_build_array(e.body->'events'->-1) ELSE '[]'::json END)"


def long_sql():
    fields=('kind','key','count','ips','ip_covered','limited')
    base=','.join("'"+k+"',e.body->'"+k+"'" for k in fields)
    return "json_build_object("+base+""",'targets',(SELECT COALESCE(json_object_agg(t.key,json_build_object(
        'total',t.value->'total','covered',t.value->'covered','limited',t.value->'limited','counts',t.value->'counts',
        'events',t.value->'events','events_limited',t.value->'events_limited',
        'operations',t.value->'operations','operations_limited',t.value->'operations_limited',
        'operation_counts',t.value->'operation_counts',
        'witness_groups',CASE WHEN e.start_ns>=%s THEN t.value->'witness_groups' ELSE '{}'::json END,
        'witnesses',CASE WHEN e.start_ns>=%s THEN (SELECT COALESCE(json_agg(w),'[]'::json) FROM
            (SELECT value AS w FROM json_array_elements(t.value->'witnesses') LIMIT 64) sample) ELSE '[]'::json END)),
        '{}'::json) FROM json_each(e.body->'targets') t))"""


def seal(work):
    # Hash bounded pieces instead of serializing the complete history again.
    root=hashlib.sha256(b'userid-reference-projection-1')
    for ref in work.references:
        root.update(digest([ref['start_ns'],ref['summary']]).encode())
        for eid,body in sorted(ref.get('entities',{}).items()):
            root.update(digest([eid,body,ref.get('entity_source_hashes',{}).get(eid)]).encode())
    for eid,metrics in sorted((work.long_metrics or {}).items()):root.update(digest([eid,metrics]).encode())
    if work.actor_references is not None:root.update(work.actor_references.descriptor.encode())
    return root.hexdigest()


def _issued(work):
    from .analysis import reference_fingerprint
    payload=digest([work.source_scope,work.start_ns,work.end_ns,work.model_version,
        work.summary_version,reference_fingerprint(work),seal(work)])
    return hmac.new(_ISSUER_KEY,payload.encode(),hashlib.sha256).hexdigest()


def issued_here(work):
    return (hmac.compare_digest(work.projection_digest or '',_issued(work))
        and (work.actor_references is None or work.actor_references.refs is work.references and work.actor_references.verified()))


def read(repository,work,policy,budget):
    from .analysis import streamed
    from userid_product.analysis.long_reference import ready,reduce_rows
    from userid_product.analysis.summary import build
    from userid_product.analysis.seasonality import select
    if policy.model_version!=work.model_version:raise ValueError('REFERENCE_POLICY_MISMATCH')
    good=[r for r in work.references if ready(r,policy)]
    statistical,_=select(good,work.start_ns,policy)
    stat={int(r['start_ns']) for r in statistical}
    manifests=stat|{int(r['start_ns']) for r in good[-288:]}
    previous=int(work.start_ns)-300_000_000_000
    current=build(work,policy).entities
    networks=sorted(eid for eid,row in current.items() if row['kind']=='NETWORK')
    actors=sorted({'ACTOR:'+b['identity']['actor_key'] for b in work.behaviors if b['identity']['actor_key']})
    by_start={int(r['start_ns']):r for r in work.references}
    for ref in work.references:
        ref['entities']={};ref['entity_source_hashes']={};ref['entity_projection_hashes']={};ref['projected']=True
    queries=4
    if manifests:
        for row in streamed(repository,'SELECT start_ns,'+object_sql('summary',MANIFEST)+''' AS summary
            FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=ANY(%s) ORDER BY start_ns''',
            (work.source_scope,sorted(manifests))):
            budget.add(row['summary']);by_start[row['start_ns']]['summary']=row['summary']
        queries+=1
    short=stat|({previous} if previous in by_start and ready(by_start[previous],policy) else set())
    if short:
        for row in streamed(repository,'SELECT e.start_ns,e.entity_id,e.body_hash,'+entity_sql()+''' AS body
            FROM userid.analysis_entities e WHERE e.source_scope=%s AND e.start_ns=ANY(%s)
            AND e.start_ns=ANY(%s) AND (e.entity_id LIKE 'SERVICE:%%' OR e.entity_id=ANY(%s))
            ORDER BY e.start_ns,e.entity_id''',(previous,previous,work.source_scope,sorted(short),sorted(stat),networks)):
            body=row['body'];ref=by_start[row['start_ns']]
            budget.add(body);ref['entities'][row['entity_id']]=body
            ref['entity_source_hashes'][row['entity_id']]=row['body_hash']
            ref['entity_projection_hashes'][row['entity_id']]=digest(body)
        queries+=1
    available=sorted(int(r['start_ns']) for r in good)
    rows=streamed(repository,'SELECT e.start_ns,e.entity_id,'+long_sql()+''' AS body
        FROM userid.analysis_entities e WHERE e.source_scope=%s AND e.start_ns=ANY(%s) AND e.entity_id=ANY(%s)
        ORDER BY e.entity_id,e.start_ns''',(int(work.end_ns)-max(policy.horizons)*300_000_000_000,
            int(work.end_ns)-max(policy.horizons)*300_000_000_000,work.source_scope,available,actors)) if actors and available else ()
    metrics=reduce_rows(work.references,rows,current,int(work.end_ns),int(work.reference_start_ns),policy,budget)
    queries+=int(bool(actors and available))
    from .actor_reference import ActorReferences
    actor_references=ActorReferences(repository,work,short,sorted(eid for eid,row in current.items() if row['kind']=='ACTOR'),previous,_ISSUER_KEY)
    budget.add([actor_references.descriptor,actor_references.roots,actor_references.batches])
    actor_references.configure(budget)
    queries+=int(bool(actor_references.batches and short))
    for ref in work.references:ref['summary_projection_hash']=digest(ref['summary'])
    result=replace(work,long_metrics=metrics,actor_references=actor_references,read_stats=(work.read_stats[0],work.read_stats[1],budget.rows,budget.bytes,queries))
    # An opaque process-local receipt: callers cannot accidentally make a
    # modified reference valid by recomputing its public content digest.
    # Restart/reconnect consumers obtain a new database snapshot.
    return replace(result,projection_digest=_issued(result))
