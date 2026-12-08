"""Recorded first-turn source differential; the full runner also checks 100 turns."""
import copy
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmarks/harness'))
from verify import compare_profile


class SdkBenchmarkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture=json.loads((Path(__file__).parent/'fixtures/sdk-profile.json').read_text())
        cls.reference,cls.python=fixture['reference'],fixture['python']

    def test_executed_source_profile_matches_python(self):
        result=compare_profile(self.reference,self.python)
        self.assertEqual((result['requests'],result['toolCalls']),(2,8))

    def test_request_stream_notification_and_record_mutations_reject(self):
        def event(report,kind):
            return next(e for e in report['events'] if e['type']==kind)
        changes=(
            lambda r:r['requests'][0].update(items='wrong history'),
            lambda r:r['requests'][0]['tools'][0].update(description='changed'),
            lambda r:r['streams'].__setitem__(0,'wrong stream'),
            lambda r:r['runs'][0]['notifications'].pop(),
            lambda r:r['runs'][0].update(finalResponse='wrong response'),
            lambda r:event(r,'tool/result')['data'].update(call_seq=0),
            lambda r:event(r,'tool/call')['data'].update(arguments='{}'),
            lambda r:event(r,'session/title')['data'].update(messageSeqs=[0]),
            lambda r:event(r,'queue/pop')['data'].update(ids=['wrong id']),
            lambda r:event(r,'request/config')['data']['config'].update(model='wrong model'),
            lambda r:event(r,'user/message').update(source='wrong session'),
        )
        for change in changes:
            mutated=copy.deepcopy(self.python)
            change(mutated)
            with self.assertRaises(AssertionError):
                compare_profile(self.reference,mutated)
