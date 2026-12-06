import unittest
from tools import set_userid_web_timeout as tool


class WebOnlyTimeout(unittest.TestCase):
    def test_control_cannot_stop_a_source_role_or_a_shared_configuration(self):
        class Fake:
            def read(self,path):return dict(runtime=dict(enabled_roles=['ingest','analysis','web']),legacy=None)
            def control(self,e):raise AssertionError('must not reach controller')
        for action in ('stop-ingest','stop-web'):
            with self.assertRaises(ValueError):
                tool.control(dict(sha=tool.OLD_SHA,action=action,config='synthetic'),Fake())

    def test_processing_preservation_ignores_the_replaced_web_role(self):
        def row(pid,role):return dict(pid=pid,created_at=1.0,argv=['python','-m','userid_product.runtime','run','--role',role])
        self.assertEqual(tool.processing([row(1,'web'),row(2,'analysis'),row(3,'ingest')]),[(2,1.0,'analysis'),(3,1.0,'ingest')])
