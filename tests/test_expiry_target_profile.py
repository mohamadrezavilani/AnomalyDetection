import json
import unittest
from tools import inspect_userid_expiry as tool


class ExpiryTargetProfile(unittest.TestCase):
    def test_candidate_removes_only_the_redundant_outer_source_filter(self):
        value='SELECT scope=%s AND at=%s LIMIT %s; UPDATE r WHERE r.source_scope=%s AND r.ctid=ANY(x)'
        changed=tool.candidate(value)
        self.assertEqual(changed.count('%s'),3)
        self.assertTrue(changed.endswith('UPDATE r WHERE r.ctid=ANY(x)'))
        with self.assertRaises(ValueError):tool.candidate('unrecognized private query')

    def test_plans_never_export_conditions_or_raw_values(self):
        plan={'Node Type':'ModifyTable','Operation':'Update','Relation Name':'requests','Plans':[
            {'Node Type':'Seq Scan','Relation Name':'requests','Plan Rows':1000000,'Filter':"scope='private-sentinel'"}]}
        result=tool.nodes(plan)
        self.assertEqual(result[-1]['Plan Rows'],1000000)
        self.assertNotIn('private-sentinel',json.dumps(result))

