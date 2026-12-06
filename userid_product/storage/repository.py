"""Atomic complete-source publication, bounded checkpoints and revision journal.

Only the explicitly supplied independent Database is used. Analysis algorithms,
collector scheduling and production lifecycle are deliberately outside storage.
"""
from __future__ import annotations

from copy import deepcopy
import re
import time

from psycopg.types.json import Jsonb
from compact_behavior.extract import canonical, digest
from contracts.userid import CONTRACT_VERSION, FEATURE_VERSION, IDENTITY_POLICY_VERSION
from contracts.userid.validate import validate_record
from userid_product import EXTRACTOR_VERSION
from userid_product import extraction, identity
from . import StorageError, StaleFence
from .database import lock_key
from .protocol import FIVE, StorageLimits, aligned, bounded_int, ns


# Keep the behavior lookup parameterized by each due request. OFFSET 0 prevents
# flattening this lookup into a hash join over every historical behavior. TIDs
# are used only inside this one statement, never as persisted request identity.
EXPIRY_DUE = """WITH due AS MATERIALIZED(SELECT r.ctid AS row_tid FROM userid.requests r
    JOIN LATERAL(SELECT b.body->>'state' AS state FROM userid.behaviors b
        WHERE b.source_scope=r.source_scope AND b.behavior_key=r.behavior_key OFFSET 0) b ON true
    WHERE r.source_scope=%s AND r.lifecycle='OPEN' AND r.deadline_ns<=%s AND b.state<>'PENDING'
    ORDER BY r.deadline_ns,r.request_id LIMIT %s)
    """
EXPIRY_SEAL = EXPIRY_DUE + """UPDATE userid.requests r SET state=NULL,lifecycle='SEALED'
    WHERE r.source_scope=%s AND r.ctid=ANY(ARRAY(SELECT row_tid FROM due)) RETURNING 1"""
EXPIRY_SEAL_READ = EXPIRY_DUE + """SELECT r.ctid FROM userid.requests r
    WHERE r.source_scope=%s AND r.ctid=ANY(ARRAY(SELECT row_tid FROM due))"""
EXPIRY_REMAINING = """SELECT r.*,b.body FROM userid.requests r
    JOIN LATERAL(SELECT b.body FROM userid.behaviors b
        WHERE b.source_scope=r.source_scope AND b.behavior_key=r.behavior_key OFFSET 0) b ON true
    WHERE r.source_scope=%s AND r.lifecycle='OPEN' AND r.deadline_ns<=%s
    ORDER BY r.deadline_ns,r.request_id LIMIT %s"""

# Select the identical priority/order before mutating any requests. The body
# predicate is inside the lookup so a partial covering index can satisfy it
# without reading/decompressing the JSON behavior for every due request.
EXPIRY_SELECT = """SELECT r.request_id FROM userid.requests r
    JOIN LATERAL(SELECT 1 FROM userid.behaviors b
        WHERE b.source_scope=r.source_scope AND b.behavior_key=r.behavior_key
        AND b.body->>'state'<>'PENDING' OFFSET 0) b ON true
    WHERE r.source_scope=%s AND r.lifecycle='OPEN' AND r.deadline_ns<=%s
    ORDER BY r.deadline_ns,r.request_id LIMIT %s"""
EXPIRY_UPDATE = """UPDATE userid.requests SET state=NULL,lifecycle='SEALED'
    WHERE source_scope=%s AND request_id=ANY(%s) RETURNING request_id"""
EXPIRY_UPDATE_BATCH = 512
PERSIST_BATCH = 512


class Repository:
    def __init__(self, database, *, limits=StorageLimits()):
        database.guard()
        self.database = database
        self.conn = database.conn
        self.limits = limits

    def transaction(self):
        from psycopg.pq import TransactionStatus
        if self.conn.info.transaction_status != TransactionStatus.IDLE:
            raise StorageError("STORAGE_MUST_OWN_TRANSACTION")
        return self.conn.transaction()

    def _lock(self, source_scope):
        identity.scope(source_scope)
        self.database.guard()
        self.conn.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("userid:source:" + source_scope),))
        row = self.conn.execute("SELECT * FROM userid.sources WHERE source_scope=%s FOR UPDATE", (source_scope,)).fetchone()
        if row is None:
            raise StorageError("SOURCE_NOT_INITIALIZED")
        if (row["contract_version"], row["extractor_version"], row["feature_version"], row["identity_policy_version"]) != (
                CONTRACT_VERSION, EXTRACTOR_VERSION, FEATURE_VERSION, IDENTITY_POLICY_VERSION):
            raise StorageError("SOURCE_CONTRACT_MISMATCH")
        return row

    def create_source(self, source_scope, start_ns, *, pending_wait_windows=6, overlap_windows=2):
        identity.scope(source_scope)
        begin = aligned(start_ns)
        bounded_int(pending_wait_windows, 1, 24, "PENDING_HORIZON_INVALID")
        bounded_int(overlap_windows, 0, 6, "OVERLAP_INVALID")
        with self.transaction():
            self.database.guard()
            self.conn.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("userid:source:" + source_scope),))
            self.conn.execute("""INSERT INTO userid.sources(source_scope,start_ns,next_ns,pending_wait_windows,
                overlap_windows,extractor_version,contract_version,feature_version,identity_policy_version)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (source_scope, begin, begin, pending_wait_windows, overlap_windows, EXTRACTOR_VERSION,
                 CONTRACT_VERSION, FEATURE_VERSION, IDENTITY_POLICY_VERSION))
            row = self._lock(source_scope)
            if (row["start_ns"], row["pending_wait_windows"], row["overlap_windows"]) != (begin, pending_wait_windows, overlap_windows):
                raise StorageError("SOURCE_CONFIGURATION_MISMATCH")
        return self.source_status(source_scope)

    def source_status(self, source_scope):
        identity.scope(source_scope)
        self.database.guard()
        row = self.conn.execute("SELECT * FROM userid.sources WHERE source_scope=%s", (source_scope,)).fetchone()
        if row is None:
            raise StorageError("SOURCE_NOT_INITIALIZED")
        return {k: str(v) if k.endswith("_ns") else v for k, v in row.items()}

    @staticmethod
    def _fault(fault, stage):
        if fault:
            fault(stage)

    def _validate_batch(self, certificate, batch):
        validate_record(certificate)
        if certificate["record_type"] != "SourceWindow":
            raise StorageError("SOURCE_WINDOW_REQUIRED")
        documents = getattr(batch, "source_documents", None)
        if not isinstance(documents, dict) or len(documents) != certificate["source_records"] or batch.records != len(documents):
            raise StorageError("CERTIFIED_DOCUMENT_MANIFEST_REQUIRED")
        if len(documents) > self.limits.source_documents:
            raise StorageError("SOURCE_DOCUMENT_BUDGET")
        if any(not isinstance(v, str) or not re.fullmatch(r"[a-f0-9]{64}", v) for pair in documents.items() for v in pair):
            raise StorageError("DOCUMENT_MANIFEST_INVALID")
        if digest(sorted(documents.items())) != certificate["document_digest"]:
            raise StorageError("DOCUMENT_MANIFEST_DIGEST_MISMATCH")
        if len(batch.states) > self.limits.extraction.requests:
            raise StorageError("REQUEST_BUDGET")
        size = 0
        for rid, state in batch.states.items():
            if (state["source_scope"], state["request_id"]) != (certificate["source_scope"], rid):
                raise StorageError("BATCH_REQUEST_SCOPE_MISMATCH")
            encoded = len(canonical(state).encode("utf-8"))
            if encoded > self.limits.extraction.state_bytes:
                raise StorageError("REQUEST_STATE_BUDGET")
            size += encoded
        if size > self.limits.extraction.total_state_bytes:
            raise StorageError("WINDOW_STATE_BUDGET")

    def _documents(self, source_scope, start, documents):
        self.conn.execute("CREATE TEMP TABLE userid_incoming_documents(document_key text,content_hash text) ON COMMIT DROP")
        with self.conn.cursor().copy("COPY userid_incoming_documents FROM STDIN") as copier:
            for item in documents.items():
                copier.write_row(item)
        self.conn.execute("CREATE UNIQUE INDEX ON userid_incoming_documents(document_key)")
        self.conn.execute("ANALYZE userid_incoming_documents")
        invalid = self.conn.execute("""SELECT 1 FROM userid.source_documents old
            LEFT JOIN userid_incoming_documents new USING(document_key)
            WHERE old.source_scope=%s AND old.window_ns=%s
            AND (new.document_key IS NULL OR new.content_hash<>old.content_hash) LIMIT 1""", (source_scope, start)).fetchone()
        moved = self.conn.execute("""SELECT 1 FROM userid.source_documents old JOIN userid_incoming_documents new USING(document_key)
            WHERE old.source_scope=%s AND old.window_ns<>%s LIMIT 1""", (source_scope, start)).fetchone()
        if invalid or moved:
            raise StorageError("SOURCE_DOCUMENT_REMOVED_MUTATED_OR_MOVED")
        self.conn.execute("""INSERT INTO userid.source_documents SELECT %s,%s,document_key,content_hash
            FROM userid_incoming_documents ON CONFLICT DO NOTHING""", (source_scope, start))

    def _existing(self, source_scope, request_ids):
        rows = self.conn.execute("""SELECT r.*,b.body FROM userid.requests r JOIN userid.behaviors b
            USING(source_scope,behavior_key) WHERE r.source_scope=%s AND r.request_id=ANY(%s)""",
            (source_scope, list(request_ids))).fetchall()
        return {r["request_id"]: r for r in rows}

    def _prepared(self, state, previous, first_window, deadline, now):
        state_signature = extraction.state_hash(state)
        if previous and state_signature == previous["state_hash"]:
            return None
        body = extraction.materialize(state, revision=previous["revision"] if previous else 1)
        signature = extraction.behavior_hash(body)
        changed = previous is None or signature != previous["behavior_hash"]
        revision = previous["revision"] + int(changed) if previous else 1
        if changed:
            body["revision"] = revision
            validate_record(body)
        else:
            body = previous["body"]  # A behavior revision is immutable, including its sampled provenance.
        at = body["occurred_at_ns"]
        bucket = int(at) // FIVE * FIVE if at is not None else (
            state["facts"]["first_ns"] // FIVE * FIVE if state["facts"]["first_ns"] is not None else first_window)
        lifecycle = "EXPIRED" if body["state"] == "EXPIRED" else "OPEN"
        if len(canonical(state).encode("utf-8")) > self.limits.extraction.state_bytes:
            raise StorageError("MERGED_REQUEST_STATE_BUDGET")
        return dict(state=state if lifecycle == "OPEN" else None, state_hash=state_signature, body=body,
                    behavior_hash=signature, revision=revision, logical_window_ns=bucket,
                    first_window_ns=first_window, deadline_ns=deadline, lifecycle=lifecycle,
                    previous=previous, changed=changed, now=now)

    def _persist(self, source_scope, prepared):
        # All batches remain inside the caller's publication transaction.
        # COPY's server deadline also covers its FK/index work; a whole-window
        # stream can time out even when every individual request is valid.
        for offset in range(0,len(prepared),PERSIST_BATCH):
            self._persist_batch(source_scope,prepared[offset:offset+PERSIST_BATCH])

    def _persist_batch(self, source_scope, prepared):
        if not prepared:
            return
        self.conn.execute("CREATE TEMP TABLE IF NOT EXISTS userid_prepared_requests(LIKE userid.requests) ON COMMIT DROP")
        self.conn.execute("CREATE TEMP TABLE IF NOT EXISTS userid_prepared_behaviors(LIKE userid.behaviors) ON COMMIT DROP")
        self.conn.execute("TRUNCATE userid_prepared_requests,userid_prepared_behaviors")
        with self.conn.cursor().copy("COPY userid_prepared_requests FROM STDIN") as copier:
            for p in prepared:
                b = p["body"]
                copier.write_row((source_scope,b["request_id"],b["behavior_key"],canonical(p["state"]) if p["state"] is not None else None,
                    p["state_hash"],p["behavior_hash"],p["revision"],p["logical_window_ns"],p["first_window_ns"],p["deadline_ns"],p["lifecycle"]))
        self.conn.execute("""INSERT INTO userid.requests SELECT * FROM userid_prepared_requests
            ON CONFLICT(source_scope,request_id) DO UPDATE SET state=excluded.state,state_hash=excluded.state_hash,
            behavior_hash=excluded.behavior_hash,revision=excluded.revision,logical_window_ns=excluded.logical_window_ns,
            lifecycle=excluded.lifecycle""")
        with self.conn.cursor().copy("COPY userid_prepared_behaviors FROM STDIN") as copier:
            for p in prepared:
                if p["changed"]:
                    b = p["body"]
                    copier.write_row((source_scope,b["behavior_key"],canonical(b),b["identity"]["actor_key"],b["occurred_at_ns"]))
        self.conn.execute("""INSERT INTO userid.behaviors SELECT * FROM userid_prepared_behaviors
            ON CONFLICT(source_scope,behavior_key) DO UPDATE SET body=excluded.body,actor_key=excluded.actor_key,
            occurred_at_ns=excluded.occurred_at_ns""")
        history = []
        changes = []
        for p in prepared:
            if not p["changed"]:
                continue
            b, old = p["body"], p["previous"]
            history.append((source_scope,b["behavior_key"],p["revision"],canonical(b),p["now"]))
            changes.append((source_scope,b["behavior_key"],p["revision"],old["body"]["identity"]["actor_key"] if old else None,
                b["identity"]["actor_key"],old["body"]["features"]["actor_eligible"] if old else False,b["features"]["actor_eligible"],
                old["logical_window_ns"] if old else None,p["logical_window_ns"]))
        with self.conn.cursor().copy("COPY userid.behavior_history FROM STDIN") as copier:
            for row in history:
                copier.write_row(row)
        with self.conn.cursor().copy("COPY userid.behavior_changes FROM STDIN") as copier:
            for row in changes:
                copier.write_row(row)

    def _expire(self, source_scope, watermark, now):
        targets = self.conn.execute(EXPIRY_SELECT,
            (source_scope,watermark,self.limits.expiry_batch)).fetchall()
        sealed = []
        for offset in range(0,len(targets),EXPIRY_UPDATE_BATCH):
            keys=[row['request_id'] for row in targets[offset:offset+EXPIRY_UPDATE_BATCH]]
            updated=self.conn.execute(EXPIRY_UPDATE,(source_scope,keys)).fetchall()
            if len(updated)!=len(keys):raise StorageError('EXPIRY_TARGET_CHANGED')
            sealed.extend(updated)
        budget = max(0,self.limits.expiry_batch-len(sealed))
        rows = self.conn.execute(EXPIRY_REMAINING,
            (source_scope,watermark,budget)).fetchall()
        expired = []
        for previous in rows:
            state = deepcopy(previous["state"])
            state["facts"]["issues"] = sorted(set(state["facts"]["issues"]) | {"prior_fragments_expired"})
            state["known_at_ns"] = str(now)
            prepared = self._prepared(state,previous,previous["first_window_ns"],previous["deadline_ns"],now)
            if prepared:
                expired.append(prepared)
        self._persist(source_scope,expired)
        return len(sealed), expired

    def _invalidate(self, source_scope, source_windows, *, reference_only=False):
        if not source_windows:
            return 0
        seeds = sorted(source_windows)
        if not reference_only:
            self.conn.execute("""UPDATE userid.windows SET dirty_since_ns=CASE WHEN dirty_version=acked_version THEN %s ELSE dirty_since_ns END,revision=revision+1,dirty_version=dirty_version+1
                WHERE source_scope=%s AND start_ns=ANY(%s)""", (time.time_ns(),source_scope,seeds))
        dependents = self.conn.execute("""WITH RECURSIVE affected(start_ns) AS (
            SELECT unnest(%s::bigint[]) UNION SELECT d.consumer_window_ns FROM userid.analysis_dependencies d
            JOIN affected a ON d.reference_window_ns=a.start_ns WHERE d.source_scope=%s)
            SELECT start_ns FROM affected LIMIT %s""", (seeds,source_scope,self.limits.dirty_windows+1)).fetchall()
        if len(dependents) > self.limits.dirty_windows:
            raise StorageError("DIRTY_WINDOW_BUDGET")
        keys = [r["start_ns"] for r in dependents if r["start_ns"] not in source_windows]
        if keys:
            self.conn.execute("UPDATE userid.windows SET dirty_since_ns=CASE WHEN dirty_version=acked_version THEN %s ELSE dirty_since_ns END,dirty_version=dirty_version+1 WHERE source_scope=%s AND start_ns=ANY(%s)", (time.time_ns(),source_scope,keys))
        count = self.conn.execute("""SELECT count(*) AS n FROM (SELECT 1 FROM userid.windows WHERE source_scope=%s
            AND dirty_version>acked_version LIMIT %s) q""", (source_scope,self.limits.dirty_windows+1)).fetchone()["n"]
        if count > self.limits.dirty_windows:
            raise StorageError("DIRTY_WINDOW_BUDGET")
        return len(dependents)

    def _purge_manifests(self, source_scope, cutoff):
        removed = self.conn.execute("""WITH old AS(SELECT document_key FROM userid.source_documents
            WHERE source_scope=%s AND window_ns<=%s ORDER BY window_ns,document_key LIMIT %s)
            ,gone AS(DELETE FROM userid.source_documents d USING old WHERE d.source_scope=%s AND d.document_key=old.document_key RETURNING 1)
            SELECT count(*) AS n FROM gone""",
            (source_scope,cutoff,self.limits.manifest_purge_batch,source_scope)).fetchone()["n"]
        self.conn.execute("""WITH old AS(SELECT window_ns,request_id FROM userid.request_fragments
            WHERE source_scope=%s AND window_ns<=%s ORDER BY window_ns,request_id LIMIT %s)
            DELETE FROM userid.request_fragments f USING old WHERE f.source_scope=%s AND f.window_ns=old.window_ns AND f.request_id=old.request_id""",
            (source_scope,cutoff,self.limits.expiry_batch,source_scope))
        return removed

    def publish(self, certificate, batch, *, expected_publication_epoch, history=False, fault=None):
        self._validate_batch(certificate,batch)
        if type(history) is not bool:
            raise StorageError("HISTORY_FLAG_INVALID")
        bounded_int(expected_publication_epoch,0,2**31-1,"PUBLICATION_EPOCH_INVALID")
        source_scope = certificate["source_scope"]
        start,end = int(certificate["window_start_ns"]),int(certificate["window_end_ns"])
        now = time.time_ns()
        with self.transaction():
            source = self._lock(source_scope)
            if source["publication_epoch"] != expected_publication_epoch:
                raise StaleFence("PUBLICATION_FENCE_CHANGED")
            if start < source["start_ns"] or start > source["next_ns"]:
                raise StorageError("SOURCE_CURSOR_GAP_OR_BEFORE_START")
            old_window = self.conn.execute("SELECT * FROM userid.windows WHERE source_scope=%s AND start_ns=%s", (source_scope,start)).fetchone()
            if old_window and old_window["document_digest"] == certificate["document_digest"]:
                return dict(status="REPLAY_UNCHANGED",source_scope=source_scope,next_ns=str(source["next_ns"]),publication_epoch=source["publication_epoch"],changed_behaviors=0,late_requests=0)
            horizon = source["pending_wait_windows"]*FIVE
            if old_window and source["next_ns"] >= start+horizon:
                inserted = self.conn.execute("""INSERT INTO userid.late_windows VALUES(%s,%s,%s,%s,%s)
                    ON CONFLICT DO NOTHING RETURNING 1""", (source_scope,start,certificate["document_digest"],certificate["source_records"],now)).fetchone()
                if inserted:
                    self.conn.execute("UPDATE userid.sources SET publication_epoch=publication_epoch+1 WHERE source_scope=%s",(source_scope,))
                return dict(status="LATE_WINDOW_DISCARDED",source_scope=source_scope,next_ns=str(source["next_ns"]),publication_epoch=source["publication_epoch"]+bool(inserted),changed_behaviors=0,late_requests=0)
            # Live jobs publish the fresh window before rechecking N predecessors.
            # next_ns already points *after* that fresh window, so exclude it from
            # the overlap count. Zero overlap still prohibits backward changes.
            overlap = source["overlap_windows"]
            live_cutoff = source["next_ns"]-(overlap+bool(overlap))*FIVE
            if start < live_cutoff and not history:
                raise StorageError("OUTSIDE_OVERLAP_REQUIRES_EXPLICIT_HISTORY")
            capture_revision = old_window["capture_revision"]+1 if old_window else 1
            self.conn.execute("""INSERT INTO userid.windows(source_scope,start_ns,end_ns,certificate,document_digest,quarantine,capture_revision,published_at_ns)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(source_scope,start_ns) DO UPDATE SET
                certificate=excluded.certificate,document_digest=excluded.document_digest,quarantine=excluded.quarantine,
                capture_revision=excluded.capture_revision,published_at_ns=excluded.published_at_ns""",
                (source_scope,start,end,Jsonb(certificate),certificate["document_digest"],Jsonb(batch.quarantine),capture_revision,now))
            self._documents(source_scope,start,batch.source_documents)
            self.conn.execute("INSERT INTO userid.window_history VALUES(%s,%s,%s,%s,%s)", (source_scope,start,capture_revision,Jsonb(certificate),now))
            self._fault(fault,"after_source")
            old_fragments = {r["request_id"]:r["fragment_hash"] for r in self.conn.execute(
                "SELECT request_id,fragment_hash FROM userid.request_fragments WHERE source_scope=%s AND window_ns=%s",(source_scope,start)).fetchall()}
            incoming = {rid:state for rid,state in batch.states.items() if extraction.state_hash(state) != old_fragments.get(rid)}
            existing = self._existing(source_scope,incoming)
            prepared = []
            late = []
            # A changed capture certificate is itself new coverage evidence,
            # even when an extra document leaves the logical Behavior unchanged.
            touched = {start}
            merged_bytes = 0
            for rid,state in incoming.items():
                previous = existing.get(rid)
                signature = extraction.state_hash(state)
                if previous and (previous["lifecycle"] != "OPEN" or previous["deadline_ns"] <= source["next_ns"]):
                    late.append((source_scope,start,rid,signature,"REQUEST_HORIZON_CLOSED",now))
                    continue
                combined = extraction.merge(previous["state"] if previous else None,state,self.limits.extraction)
                first = previous["first_window_ns"] if previous else start
                deadline = previous["deadline_ns"] if previous else first+horizon
                p = self._prepared(combined,previous,first,deadline,now)
                if p:
                    merged_bytes += len(canonical(combined).encode("utf-8"))
                    if merged_bytes > self.limits.extraction.total_state_bytes:
                        raise StorageError("MERGED_WINDOW_STATE_BUDGET")
                    prepared.append(p)
                    if p["changed"]:
                        touched.add(p["logical_window_ns"])
                        if previous:
                            touched.add(previous["logical_window_ns"])
            self._persist(source_scope,prepared)
            with self.conn.cursor() as cursor:
                cursor.executemany("""INSERT INTO userid.request_fragments VALUES(%s,%s,%s,%s)
                    ON CONFLICT(source_scope,window_ns,request_id) DO UPDATE SET fragment_hash=excluded.fragment_hash""",
                    [(source_scope,start,rid,extraction.state_hash(state)) for rid,state in incoming.items()])
                cursor.executemany("INSERT INTO userid.late_evidence VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",late)
            self._fault(fault,"after_behaviors")
            watermark = max(source["next_ns"],end)
            sealed,expired = self._expire(source_scope,watermark,now)
            touched.update(p["logical_window_ns"] for p in expired)
            invalidated = self._invalidate(source_scope,touched)
            self._fault(fault,"after_dirty")
            purged = self._purge_manifests(source_scope,watermark-horizon)
            self.conn.execute("""UPDATE userid.sources SET next_ns=%s,publication_epoch=publication_epoch+1,
                source_epoch=source_epoch+1 WHERE source_scope=%s""", (watermark,source_scope))
            self._fault(fault,"before_commit")
        from .observations import record
        windows=self.conn.execute("SELECT start_ns,revision FROM userid.windows WHERE source_scope=%s AND start_ns=ANY(%s)",
            (source_scope,sorted(touched|{start}))).fetchall()
        observed=record(self,source_scope,[(r["start_ns"],r["revision"]) for r in windows])
        return dict(status="PUBLISHED",source_scope=source_scope,next_ns=str(watermark),publication_epoch=source["publication_epoch"]+1,
                    source_epoch=source["source_epoch"]+1,changed_behaviors=sum(p["changed"] for p in prepared)+len(expired),
                    late_requests=len(late),sealed_requests=sealed,expired_requests=len(expired),invalidated_windows=invalidated,
                    purged_document_hashes=purged,capture_revision=capture_revision,committed_at_ns=str(observed) if observed else None)

    def maintain(self, source_scope, *, expected_publication_epoch):
        bounded_int(expected_publication_epoch,0,2**31-1,"PUBLICATION_EPOCH_INVALID")
        now = time.time_ns()
        with self.transaction():
            source = self._lock(source_scope)
            if source["publication_epoch"] != expected_publication_epoch:
                raise StaleFence("PUBLICATION_FENCE_CHANGED")
            sealed,expired = self._expire(source_scope,source["next_ns"],now)
            touched = {p["logical_window_ns"] for p in expired}
            self._invalidate(source_scope,touched)
            purged = self._purge_manifests(source_scope,source["next_ns"]-source["pending_wait_windows"]*FIVE)
            if sealed or expired or purged:
                self.conn.execute("UPDATE userid.sources SET publication_epoch=publication_epoch+1,source_epoch=source_epoch+%s WHERE source_scope=%s", (int(bool(touched)),source_scope))
        return dict(sealed_requests=sealed,expired_requests=len(expired),purged_document_hashes=purged)

    def load_request_state(self, source_scope, request_id):
        identity.scope(source_scope)
        row = self.conn.execute("SELECT state,lifecycle FROM userid.requests WHERE source_scope=%s AND request_id=%s",(source_scope,request_id)).fetchone()
        if row and row["lifecycle"] != "OPEN":
            raise StorageError("REQUEST_HORIZON_CLOSED")
        return row["state"] if row else None

    def get_behavior(self, source_scope, request_id, *, revision=None):
        identity.scope(source_scope)
        behavior_key = extraction.key("userid-behavior-1",source_scope,request_id)
        if revision is None:
            row = self.conn.execute("SELECT body FROM userid.behaviors WHERE source_scope=%s AND behavior_key=%s",(source_scope,behavior_key)).fetchone()
        else:
            bounded_int(revision,1,2**31-1,"REVISION_INVALID")
            row = self.conn.execute("SELECT body FROM userid.behavior_history WHERE source_scope=%s AND behavior_key=%s AND revision=%s",(source_scope,behavior_key,revision)).fetchone()
        return row["body"] if row else None

    def select_work(self, source_scope, *, model_version=None, summary_version=None):
        identity.scope(source_scope)
        if model_version is not None:
            from .protocol import version
            version(model_version);version(summary_version)
            # One persisted item per tick, oldest first. Restart can rediscover
            # unfinished model upgrades without an in-memory rebuild queue.
            with self.transaction():
                self._lock(source_scope)
                row = self.conn.execute("""SELECT w.start_ns,w.revision,w.dirty_version,w.acked_version
                    FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
                    WHERE w.source_scope=%s AND w.revision>0 AND
                    (w.dirty_version>w.acked_version OR a.model_version IS DISTINCT FROM %s
                     OR a.summary_version IS DISTINCT FROM %s) ORDER BY w.start_ns LIMIT 1 FOR UPDATE OF w""",
                    (source_scope,model_version,summary_version)).fetchone()
                if row and row["dirty_version"]==row["acked_version"]:
                    row["dirty_version"]+=1
                    self.conn.execute("UPDATE userid.windows SET dirty_since_ns=%s,dirty_version=%s WHERE source_scope=%s AND start_ns=%s",
                        (time.time_ns(),row["dirty_version"],source_scope,row["start_ns"]))
                return {k:str(row[k]) if k=="start_ns" else row[k] for k in ("start_ns","revision","dirty_version")} if row else None
        row = self.conn.execute("""SELECT start_ns,revision,dirty_version FROM userid.windows
            WHERE source_scope=%s AND dirty_version>acked_version ORDER BY start_ns LIMIT 1""",(source_scope,)).fetchone()
        return dict(row,start_ns=str(row["start_ns"])) if row else None

    def snapshot(self, source_scope, start_ns, *, model_version, summary_version, reference_windows=12, include_entities=False,analysis_policy=None):
        from .analysis import snapshot
        return snapshot(self,source_scope,start_ns,model_version=model_version,summary_version=summary_version,reference_windows=reference_windows,include_entities=include_entities,analysis_policy=analysis_policy)

    def request_reanalysis(self, source_scope, start_ns):
        start = aligned(start_ns)
        with self.transaction():
            self._lock(source_scope)
            row = self.conn.execute("UPDATE userid.windows SET dirty_since_ns=CASE WHEN dirty_version=acked_version THEN %s ELSE dirty_since_ns END,dirty_version=dirty_version+1 WHERE source_scope=%s AND start_ns=%s RETURNING dirty_version",(time.time_ns(),source_scope,start)).fetchone()
            if row is None:
                raise StorageError("PUBLISHED_WINDOW_REQUIRED")
            # Consumers are invalidated by commit_analysis only if this
            # recomputation changes the effective reference summary.
        return row["dirty_version"]

    def commit_analysis(self, snapshot, summary, findings, *, entities=None, fault=None):
        from .analysis import commit
        return commit(self,snapshot,summary,findings,entities=entities,fault=fault)

    def add_feedback(self, source_scope, finding_key, finding_revision, verdict, note, *, reviewer):
        identity.scope(source_scope)
        bounded_int(finding_revision,1,2**31-1,"REVISION_INVALID")
        if verdict not in ("CONFIRMED","DISMISSED","NEEDS_REVIEW") or not isinstance(note,str) or len(note)>4000 or not isinstance(reviewer,str) or not 1<=len(reviewer)<=128:
            raise StorageError("FEEDBACK_INVALID")
        with self.transaction():
            self._lock(source_scope)
            return self._record_feedback(source_scope,finding_key,finding_revision,verdict,note,reviewer)

    def _record_feedback(self,source_scope,finding_key,finding_revision,verdict,note,reviewer):
        """Caller owns the transaction/source lock and has validated the input."""
        previous=self.conn.execute("""SELECT verdict FROM userid.feedback WHERE source_scope=%s
            AND finding_key=%s AND finding_revision=%s ORDER BY feedback_id DESC LIMIT 1""",
            (source_scope,finding_key,finding_revision)).fetchone()
        row=self.conn.execute("""INSERT INTO userid.feedback(source_scope,finding_key,finding_revision,verdict,note,reviewer,recorded_at_ns)
            VALUES(%s,%s,%s,%s,%s,%s,%s) RETURNING feedback_id""",(source_scope,finding_key,finding_revision,verdict,note,reviewer,time.time_ns())).fetchone()
        from userid_product.read_model import feedback_changed
        feedback_changed(self.conn,source_scope,finding_key,finding_revision,previous["verdict"] if previous else None,verdict)
        return str(row["feedback_id"])
