"""Read bounded actor batches against the original snapshot's content roots.

Only one batch is resident. The preflight retains hashes, not historical DTOs.
Every actor is evaluated before one final output/ACK; no partial AD publication.
"""
import hashlib
import hmac
import time

from compact_behavior.extract import canonical,digest
from . import StorageError,StaleFence


def _root(rows):
    count=0;root=hashlib.sha256()
    for row in rows:
        root.update(canonical([row['start_ns'],row['entity_id'],row['body_hash']]).encode())
        count+=1
    return count,root.hexdigest()


class ActorReferences:
    def __init__(self,repository,work,starts,actors,previous,key):
        from .analysis import streamed,reference_fingerprint
        size=repository.limits.reference_actor_batch
        if type(size) is not int or not 1<=size<=64:raise StorageError('REFERENCE_ACTOR_BATCH_INVALID')
        self.repository=repository;self._key=key
        self.starts=tuple(sorted(starts));self.previous=previous
        self.batches=tuple(tuple(actors[i:i+size]) for i in range(0,len(actors),size))
        self.scope=work.source_scope;self.refs=work.references
        self.binding=(work.source_scope,work.start_ns,work.model_version,reference_fingerprint(work))
        by_actor={eid:i for i,batch in enumerate(self.batches) for eid in batch}
        self._by_actor=by_actor;roots=[hashlib.sha256() for _ in self.batches];counts=[0]*len(roots)
        if actors and starts:
            for row in streamed(repository,self.hash_sql(),(self.scope,list(self.starts),actors)):
                index=by_actor[row['entity_id']]
                roots[index].update(canonical([row['start_ns'],row['entity_id'],row['body_hash']]).encode())
                counts[index]+=1
        self.roots=tuple((count,root.hexdigest()) for count,root in zip(counts,roots))
        self.descriptor=digest([self.binding,self.starts,self.previous,self.batches,self.roots])
        self._plan_signature=self._mac(self.descriptor)
        self._active=None;self._active_signature=None;self._loaded=set();self._complete=None
        self.stats=dict(batch_size=size,batches=len(self.batches),actors=len(actors),
            reference_rows=sum(counts),loaded_rows=0,read_seconds=0.,peak_retained_bytes=0,completed_batches=0)

    @staticmethod
    def hash_sql():
        return '''SELECT start_ns,entity_id,body_hash FROM userid.analysis_entities
            WHERE source_scope=%s AND start_ns=ANY(%s) AND entity_id=ANY(%s) ORDER BY entity_id,start_ns'''

    def _mac(self,value):
        return hmac.new(self._key,digest(value).encode(),hashlib.sha256).hexdigest()

    def _valid_plan(self):
        descriptor=digest([self.binding,self.starts,self.previous,self.batches,self.roots])
        return (self.scope==self.binding[0]
            and self._by_actor=={eid:i for i,batch in enumerate(self.batches) for eid in batch}
            and descriptor==self.descriptor and hmac.compare_digest(self._plan_signature,self._mac(descriptor)))

    def configure(self,budget):
        self.base_bytes=budget.bytes;self.base_rows=budget.rows
        self.byte_limit=budget.limit;self.row_limit=budget.rows_limit
        self.stats['peak_retained_bytes']=budget.bytes

    def _cache_digest(self):
        actors=set(self.batches[self._active]) if self._active is not None else set()
        return digest([(ref['start_ns'],eid,digest(body),ref['entity_source_hashes'].get(eid))
            for ref in self.refs for eid,body in sorted(ref['entities'].items()) if eid in actors])

    def _clear(self):
        if self._active is None:return
        if not hmac.compare_digest(self._active_signature,self._mac([self.descriptor,self._active,self._cache_digest()])):
            raise StorageError('REFERENCE_ENTITY_SNAPSHOT_MUTATED')
        actors=set(self.batches[self._active])
        for ref in self.refs:
            for eid in actors:
                for name in ('entities','entity_source_hashes','entity_projection_hashes'):ref[name].pop(eid,None)
        self._active=None;self._active_signature=None

    def begin(self,references):
        if references is not self.refs:raise StorageError('REFERENCE_ACTOR_SNAPSHOT_REQUIRED')
        if not self._valid_plan():raise StorageError('REFERENCE_ACTOR_PLAN_MUTATED')
        self._clear();self._loaded=set();self._complete=None
        self.stats.update(loaded_rows=0,read_seconds=0.,completed_batches=0,peak_retained_bytes=self.base_bytes)

    def load(self,eid):
        from .analysis import streamed,ReadBudget
        from .projection import entity_sql
        index=self._by_actor[eid]
        if self._active==index:return
        self._clear()
        if index in self._loaded:raise StorageError('REFERENCE_ACTOR_BATCH_ORDER')
        budget=ReadBudget(self.byte_limit,self.row_limit,'REFERENCE_SNAPSHOT')
        budget.bytes=self.base_bytes;budget.rows=self.base_rows
        by_start={int(r['start_ns']):r for r in self.refs}
        actual=hashlib.sha256();count=0;started=time.perf_counter();items=[]
        with self.repository.transaction():
            self.repository.conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            for item in streamed(self.repository,'SELECT e.start_ns,e.entity_id,e.body_hash,'+entity_sql()+''' AS body
                FROM userid.analysis_entities e WHERE e.source_scope=%s AND e.start_ns=ANY(%s)
                AND e.entity_id=ANY(%s) ORDER BY e.entity_id,e.start_ns''',
                (self.previous,self.previous,self.scope,list(self.starts),list(self.batches[index]))):
                body=item['body'];budget.add(body)
                actual.update(canonical([item['start_ns'],item['entity_id'],item['body_hash']]).encode());count+=1
                items.append(item)
        self.stats['read_seconds']+=time.perf_counter()-started
        if (count,actual.hexdigest())!=self.roots[index]:
            raise StaleFence('REFERENCE_ACTOR_BATCH_CHANGED')
        for item in items:
            body=item['body'];ref=by_start[item['start_ns']]
            ref['entities'][item['entity_id']]=body
            ref['entity_source_hashes'][item['entity_id']]=item['body_hash']
            ref['entity_projection_hashes'][item['entity_id']]=digest(body)
        self.stats['loaded_rows']+=count
        self.stats['peak_retained_bytes']=max(self.stats['peak_retained_bytes'],budget.bytes)
        self._active=index;self._active_signature=self._mac([self.descriptor,index,self._cache_digest()])
        self._loaded.add(index);self.stats['completed_batches']=len(self._loaded)

    def finish(self):
        self._clear()
        if self._loaded!=set(range(len(self.batches))):raise StorageError('REFERENCE_ACTOR_BATCH_INCOMPLETE')
        self._complete=self._mac([self.descriptor,sorted(self._loaded)])

    def verified(self):
        return (self._valid_plan() and self._active is None and self._loaded==set(range(len(self.batches)))
            and self._complete is not None and hmac.compare_digest(self._complete,self._mac([self.descriptor,sorted(self._loaded)])))

    def validate_database(self,repository):
        from .analysis import streamed
        if not self.verified():raise StorageError('REFERENCE_ACTOR_BATCH_INCOMPLETE')
        for index,actors in enumerate(self.batches):
            actual=_root(streamed(repository,self.hash_sql(),(self.scope,list(self.starts),list(actors))))
            if actual!=self.roots[index]:raise StaleFence('REFERENCE_ACTOR_BATCH_CHANGED')
