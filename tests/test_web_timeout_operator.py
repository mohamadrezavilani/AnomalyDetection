import unittest
import io
import json
from unittest.mock import patch
from urllib.error import HTTPError
from tools import set_userid_web_timeout as tool


class WebOnlyTimeout(unittest.TestCase):
    def test_requested_page_error_keeps_only_the_public_code_and_reference(self):
        class Opener:
            def open(self,*a,**kw):
                self.timeout=kw['timeout']
                raise HTTPError('http://127.0.0.1:5022/cases',503,'private-value',
                    {'X-P24-Read-Budget-Ms':'60000'},io.BytesIO(b'<bdi>READ_TIMEOUT</bdi><code>1234abcd</code>'))
        opener=Opener()
        with patch.object(tool,'build_opener',return_value=opener):result=tool.http(dict(bind_host='127.0.0.1'),'/cases')
        self.assertEqual(opener.timeout,90)
        self.assertEqual(result['error_code'],'READ_TIMEOUT');self.assertEqual(result['reference'],'1234abcd')
        self.assertNotIn('private',json.dumps(result))

    def test_requested_check_is_confined_to_a_relative_cases_page(self):
        value='/cases?view=services&days=3&state=ALL'
        self.assertEqual(tool.checked_path(value),value)
        for value in ('https://example.test/cases','//example.test/cases','/private','/cases#fragment','/cases\n?view=all'):
            with self.assertRaises(ValueError):tool.checked_path(value)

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
