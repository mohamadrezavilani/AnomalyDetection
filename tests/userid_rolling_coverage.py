"""Independent exact-window coverage oracles for the 9058b65 review."""
from collections import Counter
import random
import unittest

from userid_product.analysis import Policy
from userid_product.analysis.periods import rolling_targets
from userid_product.storage.protocol import FIVE

SECOND=1_000_000_000
DIMENSION='Services.v1/WaterBills::WaterBillID'


def target_rows(operations):
    rows={}
    for at,token in operations:
        start=at//FIVE*FIVE
        target=rows.setdefault(start,dict(targets={DIMENSION:dict(limited=False,events_limited=False,
            operations_limited=False,covered=0,total=0,events=[],operations=[])}))['targets'][DIMENSION]
        target['total']+=1;target['covered']+=int(token is not None)
        target['operations'].append([str(at),token is not None,'executed',True])
        if token is not None:target['events'].append([str(at),token,str(at)+'-'+str(len(target['events'])),1])
    return rows


def oracle(operations,method):
    """Enumerate target-anchored intervals; deliberately rescan each interval."""
    candidates=[]
    for end in {at+1 for at,token in operations if token is not None and at>=FIVE}|{2*FIVE}:
        selected=[token for at,token in operations if end-FIVE<=at<end]
        known=[token for token in selected if token is not None]
        if not known:continue
        counts=Counter(known);token=min(counts,key=lambda k:(-counts[k],k))
        value=counts[token] if method=='repeated_target' else len(counts)
        rank=(len(known)>=.9*len(selected),value,len(known)/len(selected),len(known),end)
        candidates.append((rank,token if method=='repeated_target' else None,len(selected)))
    return max(candidates)


class RollingCoverageOracles(unittest.TestCase):
    def check(self,operations,method):
        rows=target_rows(operations)
        value=rolling_targets(2*FIVE,lambda at:(True,rows.get(at)),method,DIMENSION,Policy())
        rank,token,total=oracle(operations,method)
        self.assertEqual((value['covered'],value['value'],value['eligible'],value['total'],value['end_ns'],value['subject_token']),
            (rank[0],rank[1],rank[3],total,str(rank[4]),token))
        for witness in value['witnesses']:
            at=int(witness['behavior_key'].split('-')[0])
            self.assertTrue(int(value['start_ns'])<=at<int(value['end_ns']))
        return value

    def test_supported_peak_beats_equal_or_larger_incomplete_peaks_for_both_methods(self):
        for method in ('target_diversity','repeated_target'):
            for extra in (False,True):
                with self.subTest(method=method,extra=extra):
                    values=[(second*SECOND,None) for second in (11,12,13)]
                    values.extend(((150+n)*SECOND,str(n) if method=='target_diversity' else 'same') for n in range(5))
                    values.extend(((301+n)*SECOND,str(5+n) if method=='target_diversity' else 'same') for n in range(5))
                    values.append((330*SECOND,'9' if method=='target_diversity' else 'other'))
                    if extra:values.append((20*SECOND,'early' if method=='target_diversity' else 'same'))
                    result=self.check(values,method)
                    self.assertEqual((result['value'],result['eligible'],result['total']),(10,11,11))

    def test_incremental_sweep_agrees_with_exhaustive_coverage_oracle(self):
        rng=random.Random(9058)
        for n in range(120):
            operations=[(rng.randrange(2*FIVE),rng.choice((None,None,'a','b','c','d'))) for _ in range(40)]
            operations.append((FIVE+1,'a'))
            for method in ('target_diversity','repeated_target'):
                with self.subTest(case=n,method=method):self.check(operations,method)

    def test_all_incomplete_candidates_remain_uncovered(self):
        operations=[(FIVE+SECOND,None)]*20+[(FIVE+2*SECOND,'a')]
        for method in ('target_diversity','repeated_target'):
            result=self.check(operations,method)
            self.assertFalse(result['covered']);self.assertFalse(result['search_covered'])

    def test_supported_normal_does_not_hide_a_higher_incomplete_peak(self):
        from .userid_analysis_fixtures import behavior,reference,work,history
        from .userid_storage_fixtures import T
        from userid_product.analysis.engine import evaluate
        for method in ('target_diversity','repeated_target'):
            at=T+12*FIVE;rows={at:[],at+FIVE:[]}
            for n,(second,token) in enumerate(uncertain_peak(method)):
                start=at+(second//300)*FIVE
                body=behavior(500000+n,start=start,offset=(second%300)*SECOND,target=token or 'unknown')
                if token is None:
                    body['features']['input']['eligibility']['targets']=False
                    body['features']['input']['data'].pop('inquiry_subjects_v1')
                rows[start].append(body)
            refs=history(actors=1,requests=1)+[reference(rows[at],start=at)]
            seen=[];evaluate(work(rows[at+FIVE],start=at+FIVE,refs=refs),observe=seen.append)
            decision=next(d for d in seen if d['method']==method and d['details']['horizon_windows']==2)
            self.assertLess(decision['observed'],decision['threshold'])
            self.assertEqual(decision['status'],'INSUFFICIENT_DATA')
            self.assertEqual(decision['reason_code'],'ROLLING_SEARCH_COVERAGE_UNAVAILABLE')
            self.assertIn('ROLLING_SEARCH_INPUTS_INCOMPLETE',decision['details']['limitations'])

    def test_historical_reducer_and_full_reader_fit_the_same_supported_peak(self):
        from dataclasses import replace
        from .userid_analysis_fixtures import behavior,reference,work
        from userid_product.analysis.engine import evaluate
        from userid_product.analysis.long_reference import reduce_rows
        from userid_product.analysis.summary import build
        from userid_product.storage.analysis import ReadBudget
        from .userid_storage_fixtures import T
        policy=replace(Policy(),minimum_windows=2,minimum_samples=1,minimum_current=1,
            minimum_periods=1,minimum_period_samples=1,horizons=(2,))
        for method in ('target_diversity','repeated_target'):
            refs=[]
            for pair in range(3):
                at=T+pair*2*FIVE
                values=[(second,None) for second in (11,12,13)]
                values.extend((150+n,str(n) if method=='target_diversity' else 'same') for n in range(5))
                values.extend((301+n,str(n+5) if method=='target_diversity' else 'same') for n in range(5))
                values.append((330,'9' if method=='target_diversity' else 'other'))
                values.append((20,'extra' if method=='target_diversity' else 'same'))
                # Increase search coverage to >=90% without increasing the
                # best supported peak, so the historical period is eligible.
                tail='9' if method=='target_diversity' else 'tail'
                values.extend((second,tail) for second in list(range(1,9))+list(range(590,598)))
                windows={at:[],at+FIVE:[]}
                for n,(second,token) in enumerate(values):
                    start=at+(second//300)*FIVE
                    body=behavior(pair*1000+n+1,start=start,offset=(second%300)*SECOND,target=token or 'unknown')
                    if token is None:
                        body['features']['input']['eligibility']['targets']=False
                        body['features']['input']['data'].pop('inquiry_subjects_v1')
                    windows[start].append(body)
                for start,bodies in windows.items():refs.append(reference(bodies,start=start,policy=policy))
            refs.append(reference([behavior(99998,start=T+6*FIVE)],start=T+6*FIVE,policy=policy))
            at=T+7*FIVE;snapshot=work([behavior(99999,start=at)],start=at,refs=refs,policy=policy)
            current=build(snapshot,policy).entities
            rows=[dict(start_ns=int(ref['start_ns']),entity_id=eid,body=body) for ref in refs
                for eid,body in ref['entities'].items() if body['kind']=='ACTOR']
            rows.sort(key=lambda r:(r['entity_id'],r['start_ns']))
            metrics=reduce_rows(snapshot.references,rows,current,at+FIVE,T,policy,ReadBudget(128*1024*1024,200000,'TEST'))
            actor=next(eid for eid in current if eid.startswith('ACTOR:'))
            metric=metrics[actor]['2|'+method+'|'+DIMENSION]
            full=[];evaluate(snapshot,policy,observe=full.append)
            decision=next(d for d in full if d['method']==method and d['details']['horizon_windows']==2)
            self.assertEqual(metric['center'],10)
            self.assertEqual(decision['details']['baseline_median'],metric['center'])
            self.assertEqual(decision['threshold'],metric['threshold'])


def uncertain_peak(method):
    """90% global coverage, but the larger local peak is below 90%."""
    diverse=method=='target_diversity'
    return ([(s,None) for s in (11,12,13)]+
        [(150+n,str(n) if diverse else 'same') for n in range(5)]+
        [(301+n,str(5+n) if diverse else 'same') for n in range(2)]+
        [(500,'6' if diverse else 'other')]+
        [(s,'0' if diverse else 'early-'+str(s%3)) for s in range(1,11)]+
        [(s,'6' if diverse else 'late-'+str(s%3)) for s in range(590,599)])
