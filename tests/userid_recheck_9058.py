"""PostgreSQL acceptance for covered rolling peaks and selective IP history."""
import json
from dataclasses import replace

from compact_behavior.extract import iso
from userid_product.analysis.engine import evaluate
from userid_product.analysis.runner import run_one
from .userid_storage_fixtures import T,FIVE,hit
from .userid_recheck_scenarios import inquiry,DIMENSION


class Recheck9058Oracles:
    def test_recheck_9058_supported_normal_cannot_hide_a_higher_incomplete_peak(self):
        from .userid_rolling_coverage import uncertain_peak
        for w in range(12):
            at=T+w*FIVE;self.publish(self.rows(1,start=at,first=100+w),start=at)
            run_one(self.repo,self.scope,self.policy)
        for index,method in enumerate(('target_diversity','repeated_target')):
            at=T+(12+index*2)*FIVE;previous=[];current=[]
            for n,(second,token) in enumerate(uncertain_peak(method)):
                (previous if second<300 else current).extend(inquiry(950000+index*100+n,at+second*10**9,token))
            self.publish(previous,start=at);run_one(self.repo,self.scope,self.policy)
            self.publish(current,start=at+FIVE)
            seen=[];full=[];snapshot=self.recheck_work(at+FIVE)
            result=evaluate(snapshot,self.policy,observe=seen.append)
            evaluate(self.snapshot(at+FIVE),self.policy,observe=full.append)
            pick=lambda values:next(d for d in values if d['method']==method and d['dimension']==DIMENSION and d['details']['horizon_windows']==2)
            decision=pick(seen)
            self.assertEqual(decision['status'],'INSUFFICIENT_DATA')
            self.assertEqual(decision['reason_code'],'ROLLING_SEARCH_COVERAGE_UNAVAILABLE')
            self.assertEqual(decision['threshold'],pick(full)['threshold'])
            self.assertEqual(decision['status'],pick(full)['status'])
            self.repo.commit_analysis(snapshot,result.summary,result.findings,entities=result.entities)

    def test_recheck_9058_network_density_commits_ordinary_and_recurring_ip(self):
        from tools.qualify_userid_network import qualify
        report=qualify(self.config)
        self.assertTrue(report['ordinary_queue_idle'] and report['recurring_queue_idle'])
        print(json.dumps(dict(stage='NETWORK_REFERENCE_CAPACITY',**report)),flush=True)

    def test_recheck_9058_both_rolling_methods_choose_covered_interval_and_witnesses(self):
        # One warm-up request/window keeps the repeated-target threshold useful.
        self.policy=replace(self.policy,minimum_samples=1)
        for w in range(12):
            at=T+w*FIVE;self.publish(self.rows(1,start=at,first=100+w),start=at)
            run_one(self.repo,self.scope,self.policy)
        for method in ('target_diversity','repeated_target'):
            for extra in (False,True):
                with self.subTest(method=method,extra=extra):
                    at=T+(12+(method=='repeated_target')*4+extra*2)*FIVE
                    operations=[(second,None) for second in (11,12,13)]
                    operations.extend((150+n,str(n) if method=='target_diversity' else 'same') for n in range(5))
                    operations.extend((301+n,str(n+5) if method=='target_diversity' else 'same') for n in range(5))
                    operations.append((330,'9' if method=='target_diversity' else 'other'))
                    if extra:operations.append((20,'extra' if method=='target_diversity' else 'same'))
                    previous=[];current=[];base=800000+(at-T)//FIVE*100
                    for n,(second,token) in enumerate(operations):
                        docs=inquiry(base+n,at+second*10**9,token,denied=token is None)
                        (previous if second<300 else current).extend(docs)
                    self.publish(previous,start=at);run_one(self.repo,self.scope,self.policy)
                    self.publish(current,start=at+FIVE)
                    full=self.snapshot(at+FIVE);projected=self.recheck_work(at+FIVE)
                    complete=[];small=[]
                    whole=evaluate(full,self.policy,observe=complete.append)
                    result=evaluate(projected,self.policy,observe=small.append)
                    pick=lambda values:next(d for d in values if d['method']==method and d['dimension']==DIMENSION
                        and d['details']['horizon_windows']==2)
                    decision=pick(small)
                    normalize=lambda d:{k:v for k,v in d.items() if k!='analyzed_at_ns'}
                    self.assertEqual(normalize(decision),normalize(pick(complete)))
                    self.assertEqual((decision['status'],decision['observed']),('ANOMALY',10))
                    detail=decision['details']
                    self.assertEqual((detail['coverage_eligible'],detail['coverage_total']),(11,11))
                    self.assertEqual(detail['operation_counts']['access_denied'],0)
                    self.assertEqual(detail['operation_counts']['executed'],11)
                    self.assertIn('ROLLING_SEARCH_INPUTS_INCOMPLETE',detail['limitations'])
                    keys=[w['behavior_key'] for w in decision['witnesses']]
                    bodies=self.db.conn.execute('SELECT body FROM userid.behaviors WHERE source_scope=%s AND behavior_key=ANY(%s)',(self.scope,keys)).fetchall()
                    for row in bodies:
                        self.assertTrue(int(detail['signal_start_ns'])<=int(row['body']['occurred_at_ns'])<int(detail['signal_end_ns']))
                    tokens={r['body']['features']['input']['data']['inquiry_subjects_v1']['WaterBillID'] for r in bodies}
                    self.assertEqual(len(tokens),1 if method=='repeated_target' else 10)
                    self.repo.commit_analysis(projected,result.summary,result.findings,entities=result.entities)
                    self.assertIsNone(self.repo.select_work(self.scope))

    def test_recheck_9058_returning_network_matches_full_reader_and_keeps_absent_service(self):
        def refused(at,n,ip,count):
            result=[]
            for index in range(count):
                row=hit(None,rid=n+index,doc=f'{n+index}-refused',start=at,path='Core.v1/LoginByOTP',
                    message='POST https://example.test/api HTTP/1.1 (G00002 | SessionIsNotValid)')
                row['_source'].update(IP=ip,**{'@timestamp':iso(at+(index+1)*10**9)})
                result.append(row)
            return result
        for w in range(12):
            at=T+w*FIVE
            docs=self.rows(12,start=at,first=10000+w*100)
            for net in range(3):docs+=refused(at,200000+w*1000+net*20,f'198.18.0.{net+1}',10)
            self.publish(docs,start=at);run_one(self.repo,self.scope,self.policy)
        at=T+12*FIVE;self.publish(refused(at,900000,'198.18.0.1',120),start=at)
        full=self.snapshot(at);projected=self.recheck_work(at)
        self.assertEqual({e for r in projected.references for e in r['entities'] if e.startswith('NETWORK:')},
            {e for e in evaluate(projected,self.policy).entities if e.startswith('NETWORK:')})
        a=[];b=[]
        whole=evaluate(full,self.policy,observe=a.append)
        # A lazy actor plan is single-use; take a fresh projected snapshot.
        projected=self.recheck_work(at);result=evaluate(projected,self.policy,observe=b.append)
        clean=lambda values:[{k:v for k,v in d.items() if k!='analyzed_at_ns'} for d in values]
        self.assertEqual(clean(a),clean(b))
        network=next(d for d in b if d['method']=='invalid_session_attempts')
        self.assertEqual((network['status'],network['observed'],network['reference']['basis']),('ANOMALY',120,'PAST_DATA'))
        drop=next(d for d in b if d['method']=='service_rate')
        self.assertEqual(drop['observed'],0)
        self.assertTrue(drop['details']['lower_is_anomalous'])
        self.assertEqual(drop['status'],'ANOMALY')
        self.repo.commit_analysis(projected,result.summary,result.findings,entities=result.entities)

    def test_recheck_9058_offline_profile_uses_final_actors_and_does_not_fill_gaps(self):
        from tools.profile_userid_history import profile
        for w,users in ((0,('12','13')),(1,('13','14')),(3,('13',))):
            at=T+w*FIVE
            if w==3:self.db.conn.execute('UPDATE userid.sources SET next_ns=%s WHERE source_scope=%s',(at,self.scope))
            self.publish([doc for n,uid in enumerate(users) for doc in self.rows(1,start=at,uid=uid,first=700000+w*10+n)],start=at)
            run_one(self.repo,self.scope,self.policy)
        report=profile(self.repo,self.scope)
        self.assertEqual(report['history_coverage'],'PARTIAL_HISTORY')
        self.assertEqual(report['measured_windows'],3)
        self.assertEqual(report['longest_contiguous_current_windows'],2)
        self.assertEqual(report['distinct_actors'],3)
        self.assertEqual(report['actors_present_in_every_window'],1)
        self.assertEqual(report['appearance_count_histogram'],{'1':2,'3':1})
        self.assertEqual([w['recurring_with_previous'] for w in report['windows']],[None,1,None])
        self.assertEqual(report['return_gap_windows_histogram'],{'1':1,'2':1})
        self.assertNotIn('ACTOR:',json.dumps(report))
        self.repo.request_reanalysis(self.scope,str(T+FIVE))
        stale=profile(self.repo,self.scope)
        self.assertFalse(stale['all_analyses_current'])
        self.assertEqual(stale['longest_contiguous_current_windows'],1)
