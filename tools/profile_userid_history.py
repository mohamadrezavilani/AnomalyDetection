"""Offline traffic-shape profile from final summaries in a disposable replay DB.

This profiles actual published actor membership, not independently re-extracted
files or cloned-user assumptions. It never contacts the source/production DB,
publishes a result, or certifies throughput. Actor keys stay in temporary local
SQLite; only aggregates leave this function. Actor-key memory is bounded by two
windows; metadata is limited to 40,320 windows.
"""
from collections import Counter
from itertools import groupby
from pathlib import Path
import sqlite3
import tempfile

from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.identity import scope as validate_scope
from userid_product.storage.analysis import streamed
from userid_product.storage.protocol import FIVE


def profile(repository,source_scope,*,required_windows=8064):
    info=repository.conn.info
    if not info.dbname.startswith('p24_userid_test_'):raise ValueError('DISPOSABLE_REPLAY_DATABASE_REQUIRED')
    if info.host not in ('','127.0.0.1','localhost','::1') and not info.host.startswith('/'):
        raise ValueError('LOCAL_OFFLINE_REPLAY_REQUIRED')
    if type(required_windows) is not int or not 1<=required_windows<=40320:raise ValueError('HISTORY_PROFILE_RANGE')
    validate_scope(source_scope);policy=Policy()
    with repository.transaction():
        repository.conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        repository.database.guard()
        windows=list(streamed(repository,'''SELECT w.start_ns,w.end_ns,w.dirty_version,w.acked_version,w.revision,
            w.certificate->>'complete' AS source_complete,a.model_version,a.summary_version,a.source_window_revision,
            a.summary->>'source_complete' AS analysis_source_complete,a.summary->'counts' AS counts
            FROM userid.windows w LEFT JOIN userid.analysis_windows a
            USING(source_scope,start_ns) WHERE w.source_scope=%s ORDER BY w.start_ns LIMIT 40321''',(source_scope,)))
        if len(windows)>40320:raise ValueError('HISTORY_PROFILE_WINDOWS_BUDGET')
        def is_current(window):
            return (window['revision']>0 and window['model_version']==policy.model_version
                and window['summary_version']==SUMMARY_VERSION and window['source_window_revision']==window['revision']
                and window['dirty_version']==window['acked_version'] and window['source_complete']=='true'
                and window['analysis_source_complete']=='true')
        assessed=[w['start_ns'] for w in windows if is_current(w)]
        assessed_set=set(assessed)
        published=[w for w in windows if w['revision']>0]
        kinds={}
        for row in streamed(repository,'''SELECT start_ns,split_part(entity_id,':',1) AS kind,count(*) AS n
            FROM userid.analysis_entities WHERE source_scope=%s AND start_ns=ANY(%s)
            GROUP BY start_ns,kind ORDER BY start_ns,kind''',(source_scope,assessed)):
            kinds.setdefault(row['start_ns'],{})[row['kind']]=row['n']
        actors=iter(groupby(streamed(repository,'''SELECT start_ns,entity_id FROM userid.analysis_entities
            WHERE source_scope=%s AND start_ns=ANY(%s) AND entity_id LIKE 'ACTOR:%%'
            ORDER BY start_ns,entity_id''',(source_scope,assessed)),key=lambda r:r['start_ns']))
        pending=next(actors,None);previous=set();previous_at=None;previous_valid=False
        streak=longest=0;coverage=[];rows=[];gaps=Counter()
        with tempfile.TemporaryDirectory(prefix='userid-private-recurrence-') as folder:
            with sqlite3.connect(Path(folder)/'actors.sqlite') as disk:
                disk.execute('CREATE TABLE actors (key TEXT PRIMARY KEY,last_ns INTEGER,n INTEGER) WITHOUT ROWID')
                for window in windows:
                    at=window['start_ns'];current=set()
                    while pending and pending[0]<at:
                        for _ in pending[1]:pass
                        pending=next(actors,None)
                    if pending and pending[0]==at:
                        for actor in pending[1]:
                            current.add(actor['entity_id'])
                            if len(current)>repository.limits.entity_rows:raise ValueError('HISTORY_PROFILE_CURRENT_ACTOR_BUDGET')
                        pending=next(actors,None)
                    compatible=at in assessed_set
                    consecutive=compatible and previous_valid and previous_at is not None and at==previous_at+FIVE
                    streak=(streak+1 if consecutive else 1) if compatible else 0
                    longest=max(longest,streak);coverage.append(compatible)
                    keys=sorted(current);returning=0
                    for start in range(0,len(keys),400):
                        part=keys[start:start+400]
                        old=dict(disk.execute('SELECT key,last_ns FROM actors WHERE key IN ('+','.join('?' for _ in part)+')',part))
                        returning+=len(old)
                        for last in old.values():gaps[(at-last)//FIVE]+=1
                        disk.executemany('INSERT INTO actors VALUES (?,?,1) ON CONFLICT(key) DO UPDATE SET last_ns=excluded.last_ns,n=n+1',
                            ((actor,at) for actor in part))
                    counts=window['counts'] or {}
                    requests=sum(counts.get(name,0) for name in ('COMPLETE','PENDING','CONFLICT','EXPIRED')) if compatible else None
                    rows.append(dict(start_ns=str(at),end_ns=str(window['end_ns']),logical_requests=requests,
                        active_actors=len(current) if compatible else None,
                        recurring_with_previous=len(current&previous) if consecutive else None,
                        returning_actors=returning if compatible else None,new_actors=len(current)-returning if compatible else None,
                        networks=kinds.get(at,{}).get('NETWORK',0) if compatible else None,
                        services=kinds.get(at,{}).get('SERVICE',0) if compatible else None,
                        final_current_analysis=compatible,data_available=window['revision']>0,
                        source_complete=window['source_complete']=='true'))
                    previous=current;previous_at=at;previous_valid=compatible
                histogram={str(n):count for n,count in disk.execute('SELECT n,count(*) FROM actors GROUP BY n ORDER BY n')}
                unique=sum(histogram.values())
        all_current=bool(rows) and all(coverage)
        valid=[w for w in windows if w['start_ns'] in assessed_set]
        return dict(status='OFFLINE_TRAFFIC_PROFILED',profile_version='userid-offline-profile-2',
            population_basis='Current compatible analysis_entities ACTOR membership only',
            population_status='CURRENT_ANALYSES_ONLY' if assessed else 'AWAITING_CURRENT_ANALYSIS',
            data_windows=len(published),data_minutes=len(published)*5,
            source_complete_minutes=sum(w['source_complete']=='true' for w in published)*5,
            data_time_span_minutes=(published[-1]['end_ns']-published[0]['start_ns'])//60_000_000_000 if published else 0,
            measured_windows=len(assessed),unassessed_windows=len(windows)-len(assessed),
            required_windows=required_windows,longest_contiguous_current_windows=longest,
            covered_minutes=len(assessed)*5,time_span_minutes=(valid[-1]['end_ns']-valid[0]['start_ns'])//60_000_000_000 if valid else 0,
            history_coverage='SUFFICIENT_TIME_COVERAGE' if longest>=required_windows else 'PARTIAL_HISTORY',
            all_analyses_current=all_current,distinct_actors=unique if assessed else None,
            actors_present_in_every_window=histogram.get(str(len(rows)),0) if all_current else None,
            actors_present_in_every_assessed_window=histogram.get(str(len(assessed)),0) if assessed else None,
            appearance_count_histogram=histogram,
            return_gap_windows_histogram={str(n):count for n,count in sorted(gaps.items())},windows=rows,
            representative_28_day_capacity='NOT_RUN',labelled_accuracy='NOT_RUN',production_contacted=False,
            limitations='A traffic-shape profile is not throughput, accuracy or concurrent-pilot acceptance. All population statistics use assessed windows only. Missing/stale intervals are unknown, not zero traffic. Return gaps measure distance between assessed appearances, not proven inactivity.')
