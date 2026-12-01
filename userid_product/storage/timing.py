"""Revision-bound first/current post-commit observations, never a fallback ACK."""

TIMING_SQL='''WITH recent AS (
    SELECT * FROM userid.windows WHERE source_scope=%s AND revision>0
    ORDER BY start_ns DESC LIMIT %s)
    SELECT w.start_ns,w.revision,a.revision AS analysis_revision,
        h.revision AS first_analysis_revision,p.observed_at_ns AS publication_ns,
        f.observed_at_ns AS first_ack_ns,c.observed_at_ns AS current_ack_ns,
        CASE WHEN f.observed_at_ns>=p.observed_at_ns THEN (f.observed_at_ns-p.observed_at_ns)/1e9 END AS first_seconds,
        CASE WHEN c.observed_at_ns>=p.observed_at_ns THEN (c.observed_at_ns-p.observed_at_ns)/1e9 END AS seconds
    FROM recent w
    LEFT JOIN userid.analysis_windows a ON a.source_scope=w.source_scope AND a.start_ns=w.start_ns
        AND a.source_window_revision=w.revision AND w.dirty_version=w.acked_version
        AND a.model_version=%s AND a.summary_version=%s
    LEFT JOIN userid.commit_observations p ON p.source_scope=w.source_scope AND p.start_ns=w.start_ns
        AND p.window_revision=w.revision AND p.kind='PUBLICATION'
    LEFT JOIN LATERAL (SELECT revision FROM userid.analysis_history h
        WHERE h.source_scope=w.source_scope AND h.start_ns=w.start_ns
        AND h.body->>'source_window_revision'=w.revision::text ORDER BY h.revision LIMIT 1) h ON true
    LEFT JOIN userid.commit_observations f ON f.source_scope=w.source_scope AND f.start_ns=w.start_ns
        AND f.window_revision=w.revision AND f.analysis_revision=h.revision AND f.kind='ANALYSIS'
    LEFT JOIN userid.commit_observations c ON c.source_scope=w.source_scope AND c.start_ns=w.start_ns
        AND c.window_revision=w.revision AND c.analysis_revision=a.revision AND c.kind='ANALYSIS'
    ORDER BY w.start_ns DESC'''


def timing_query(source_scope,*,model_version=None,summary_version=None,limit=1000):
    from userid_product.identity import scope
    from userid_product.analysis import MODEL_VERSION,SUMMARY_VERSION
    scope(source_scope)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('TIMING_WINDOW_LIMIT')
    return TIMING_SQL,(source_scope,limit,model_version or MODEL_VERSION,summary_version or SUMMARY_VERSION)


def percentile(values):
    if not values:return None
    import math
    values=sorted(values);point=(len(values)-1)*.95;lo,hi=math.floor(point),math.ceil(point)
    return values[lo]+(values[hi]-values[lo])*(point-lo)


def timing_summary(rows):
    total=len(rows)
    def metric(column,ack):
        measured=[r for r in rows if r[column] is not None]
        values=[float(r[column]) for r in measured]
        timestamps=[int(r[ack]) for r in measured if r[ack] is not None]
        return dict(total_windows=total,samples=len(values),unmeasured_windows=total-len(values),
            p95_seconds=percentile(values),max_seconds=max(values) if values else None,
            last_ack_ns=str(max(timestamps)) if timestamps else None,
            measurement_status='NO_WINDOWS' if not total else 'MEASURED' if len(values)==total else 'PARTIAL' if values else 'UNMEASURED')
    first=metric('first_seconds','first_ack_ns');current=metric('seconds','current_ack_ns')
    latest=None
    if rows:
        row=rows[0]
        latest=dict(window_start_ns=str(row['start_ns']),source_revision=row['revision'],analysis_revision=row['analysis_revision'],
            first_analysis_revision=row['first_analysis_revision'],first_seconds=float(row['first_seconds']) if row['first_seconds'] is not None else None,
            seconds=float(row['seconds']) if row['seconds'] is not None else None,
            observed_ack_ns=str(row['current_ack_ns']) if row['current_ack_ns'] is not None else None)
    return dict(samples=current['samples'],p95_seconds=current['p95_seconds'],last_ack_ns=current['last_ack_ns'],
        first_analysis=first,current_analysis=current,latest_analysis=latest)
