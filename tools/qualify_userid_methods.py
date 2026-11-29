"""Execute the synthetic method oracles and record measured examples for all IDs.

No production settings, database, source capture or network is opened.
"""
import argparse
import inspect
import json
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report',type=Path,required=True)
    args=parser.parse_args(argv)
    from tests import test_userid_analysis as detectors,test_userid_completion as repairs
    from userid_product.analysis.engine import evaluate
    from userid_product.analysis.policy import METHODS
    cases={m:{} for m in METHODS}
    def capture(work,*pos,**kw):
        caller=inspect.currentframe().f_back.f_locals.get('self')
        oracle=getattr(caller,'_testMethodName','direct')
        observer=kw.get('observe')
        def decision(d):
            sample=dict(oracle=oracle,status=d['status'],observed=d['observed'],threshold=d['threshold'],
                horizon_windows=d['details']['horizon_windows'],reference_windows=d['reference']['windows'],
                coverage_total=d['details']['coverage_total'],coverage_eligible=d['details']['coverage_eligible'],reason=d['reason_code'])
            cases[d['method']].setdefault(d['status'],sample)
            gap=d['threshold']-d['observed'] if d['threshold'] is not None and d['observed'] is not None else None
            if d['status'] in ('INSUFFICIENT_DATA','OUT_OF_SCOPE') or d['status']=='NORMAL' and gap is not None and 0<gap<=1:
                cases[d['method']].setdefault('BOUNDARY',sample)
            if observer:observer(d)
        kw['observe']=decision
        return evaluate(work,*pos,**kw)
    old=(detectors.evaluate,repairs.evaluate)
    try:
        detectors.evaluate=repairs.evaluate=capture
        suite=unittest.TestSuite([unittest.defaultTestLoader.loadTestsFromTestCase(detectors.DetectorOracles),
            unittest.defaultTestLoader.loadTestsFromTestCase(repairs.CompletionOracles)])
        result=unittest.TextTestRunner(verbosity=1).run(suite)
    finally:detectors.evaluate,repairs.evaluate=old
    if not result.wasSuccessful():return 1
    for method,examples in cases.items():
        required=('OUT_OF_SCOPE',) if method=='payment_result' else ('ANOMALY','NORMAL','BOUNDARY')
        if any(kind not in examples for kind in required):raise RuntimeError('METHOD_ORACLE_COVERAGE_INCOMPLETE:'+method)
    args.report.write_text(json.dumps(dict(status='SYNTHETIC_METHOD_ORACLES_VERIFIED',methods=cases,tests=result.testsRun),ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(dict(status='SYNTHETIC_METHOD_ORACLES_VERIFIED',methods=len(cases),tests=result.testsRun,production_accuracy='NOT_EVALUATED')))
    return 0


if __name__=='__main__':raise SystemExit(main())
