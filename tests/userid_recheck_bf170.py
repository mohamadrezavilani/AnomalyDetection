"""Independent PostgreSQL oracles for historical censoring and stale profiling."""
from userid_product.analysis.engine import evaluate
from userid_product.analysis.runner import run_one
from tools.profile_userid_history import profile
from .userid_storage_fixtures import T,FIVE,hit
from .userid_recheck_scenarios import inquiry,DIMENSION


class RecheckBf170Oracles:
    def test_recheck_bf170_incomplete_history_cannot_lower_target_baseline(self):
        # Give every paired control a fresh source, preserving every operation
        # while changing only the recorded target on the three historical rows.
        import uuid
        for method in ('target_diversity','repeated_target'):
            for missing,spike,expected in ((True,False,'INSUFFICIENT_DATA'),(False,False,'NORMAL'),(False,True,'ANOMALY')):
                with self.subTest(method=method,missing=missing,spike=spike):
                    self.scope='p24:recheck:'+uuid.uuid4().hex;self.repo.create_source(self.scope,str(T))
                    for pair in range(7):
                        base=T+pair*2*FIVE;diverse=method=='target_diversity'
                        operations=[(0,'0' if diverse else 'f'+str(n),False) for n in range(17)]
                        operations.extend((second,None if missing and pair<6 else '0' if diverse else 'missing-'+str(second),True)
                            for second in (11,12,13))
                        operations.extend((150+n,str(n) if diverse else 'repeat',False) for n in range(9))
                        operations.append((301,'9' if diverse else 'repeat',False))
                        if spike and pair==6:operations.extend((302+n,str(10+n) if diverse else 'repeat',False) for n in range(20))
                        docs=[[],[]]
                        for n,(second,token,denied) in enumerate(operations):
                            docs[second//300].extend(inquiry(1000*pair+n+1,base+second*10**9,token,denied=denied))
                        for part in range(2):
                            at=base+part*FIVE;self.publish(docs[part],start=at)
                            if pair<6 or part==0:
                                self.assertEqual(run_one(self.repo,self.scope,self.policy)['status'],'ANALYSIS_COMMITTED')
                                continue
                            full=[];small=[];evaluate(self.snapshot(at),self.policy,observe=full.append)
                            projected=self.recheck_work(at);result=evaluate(projected,self.policy,observe=small.append)
                            pick=lambda values:next(d for d in values if d['method']==method and d['dimension']==DIMENSION
                                and d['details']['horizon_windows']==2)
                            a,b=pick(full),pick(small)
                            clean=lambda d:{k:v for k,v in d.items() if k!='analyzed_at_ns'}
                            self.assertEqual(clean(a),clean(b))
                            self.assertEqual(b['status'],expected)
                            self.assertEqual(b['observed'],30 if spike else 10)
                            if missing:
                                self.assertIsNone(b['details']['baseline_median']);self.assertIsNone(b['threshold'])
                                self.assertEqual((b['reference']['windows'],b['reference']['samples']),(0,0))
                            else:
                                self.assertEqual(b['details']['baseline_median'],10)
                                self.assertAlmostEqual(b['threshold'],19.9498743710662)
                            self.repo.commit_analysis(projected,result.summary,result.findings,entities=result.entities)
                            self.assertIsNone(self.repo.select_work(self.scope))

    def test_recheck_bf170_late_conflict_profile_waits_for_current_analysis(self):
        first=self.rows(1,start=T,uid='12',first=1)+self.rows(1,start=T,uid='13',first=2)
        self.publish(first,start=T);run_one(self.repo,self.scope)
        self.publish(self.rows(1,start=T+FIVE,uid='12',first=3),start=T+FIVE);run_one(self.repo,self.scope)
        initial=profile(self.repo,self.scope);self.assertEqual(initial['distinct_actors'],2)
        self.publish(first+[hit('99',rid=2,doc='late-conflict',start=T,message='Input:{}')],start=T)
        stale=profile(self.repo,self.scope)
        self.assertFalse(stale['all_analyses_current']);self.assertIsNone(stale['distinct_actors'])
        self.assertEqual((stale['data_minutes'],stale['covered_minutes'],stale['measured_windows']),(10,0,0))
        self.assertEqual(stale['appearance_count_histogram'],{})
        for row in stale['windows']:
            for field in ('active_actors','recurring_with_previous','returning_actors','new_actors','logical_requests','networks','services'):
                self.assertIsNone(row[field])
        while self.repo.select_work(self.scope):self.assertEqual(run_one(self.repo,self.scope)['status'],'ANALYSIS_COMMITTED')
        final=profile(self.repo,self.scope)
        self.assertEqual((final['distinct_actors'],final['covered_minutes'],final['data_minutes']),(1,10,10))
        self.assertEqual([w['active_actors'] for w in final['windows']],[1,1])
        self.assertEqual(final['appearance_count_histogram'],{'2':1})

    def test_recheck_bf170_profile_uses_only_current_windows_across_a_stale_gap(self):
        for w,uid in enumerate(('12','13','12')):
            at=T+w*FIVE;self.publish(self.rows(1,start=at,uid=uid,first=100+w),start=at)
            run_one(self.repo,self.scope)
        self.repo.request_reanalysis(self.scope,str(T+FIVE))
        partial=profile(self.repo,self.scope)
        self.assertEqual((partial['data_minutes'],partial['covered_minutes'],partial['measured_windows']),(15,10,2))
        self.assertEqual(partial['distinct_actors'],1)
        self.assertEqual(partial['appearance_count_histogram'],{'2':1})
        self.assertEqual(partial['return_gap_windows_histogram'],{'2':1})
        self.assertEqual([w['recurring_with_previous'] for w in partial['windows']],[None,None,None])
        self.assertEqual([w['active_actors'] for w in partial['windows']],[1,None,1])
        self.assertIsNone(partial['actors_present_in_every_window'])
        self.assertEqual(partial['actors_present_in_every_assessed_window'],1)
        self.assertEqual(partial['longest_contiguous_current_windows'],1)

    def test_recheck_bf170_unanalyzed_or_incompatible_window_is_unknown_not_zero(self):
        self.publish(self.rows(1),start=T)
        pending=profile(self.repo,self.scope)
        self.assertEqual((pending['data_minutes'],pending['covered_minutes']),(5,0))
        self.assertIsNone(pending['distinct_actors']);self.assertIsNone(pending['windows'][0]['active_actors'])
        run_one(self.repo,self.scope)
        self.db.conn.execute("UPDATE userid.analysis_windows SET model_version='older-model' WHERE source_scope=%s",(self.scope,))
        old=profile(self.repo,self.scope)
        self.assertIsNone(old['distinct_actors']);self.assertEqual(old['covered_minutes'],0)
