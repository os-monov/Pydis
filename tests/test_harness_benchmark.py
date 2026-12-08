"""The benchmark must detect mismatches, not merely produce timing numbers."""
import copy
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmarks/harness'))
from workload import history, signature, update, normalized, ScriptedProvider, digest
from verify import compare, compare_catalog, conversation, bookkeeping
from pydis.plugins.llm import ResponseAccumulator, LlmRequest
from pydis.plugins.sessions import AssistantMessageEvent, ToolCallEvent, ToolResultEvent


class BenchmarkFixtureTests(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads((Path(__file__).parent / 'fixtures/harness-history.json').read_text())

    def test_reference_history_retains_streams_messages_ids_and_links(self):
        events = history(self.fixture)
        raw = self.fixture['history']
        self.assertEqual([(e.seq,e.time,e.type) for e in events], [(e['seq'],e['time'],e['type']) for e in raw])
        left = conversation(raw, 'typescript')
        right = conversation([e.to_dict() for e in events], 'python')
        self.assertEqual(left, right)
        self.assertEqual(len(right), 13)
        self.assertEqual(sum(isinstance(e, ToolCallEvent) for e in events), 4)
        for event in events:
            if isinstance(event, AssistantMessageEvent):
                expected = [signature(update(r['chunk'])) for r in self.fixture['streams'][str(event.seq)]]
                actual = [signature(value) for _,value in ResponseAccumulator.expand(event.stream)]
                self.assertEqual(actual, expected)
                self.assertEqual(event.id, raw[event.seq]['data']['message']['id'])
            elif isinstance(event, ToolResultEvent):
                self.assertEqual(events[event.call_seq].call.call_id, event.call_id)

    def test_corrupt_final_content_rejected_during_translation(self):
        event = next(e for e in self.fixture['history'] if e['type']=='assistant/message')
        event['data']['message']['content'][1]['text'] = 'wrong response'
        with self.assertRaisesRegex(ValueError, 'changed its response'):
            history(self.fixture)

    def test_unknown_chunks_and_blocks_rejected(self):
        with self.assertRaisesRegex(ValueError, 'Unsupported chunk'):
            update({'type':'new-provider-event'})

    def test_equivalence_gate_rejects_request_stream_order_and_schema_changes(self):
        # Small valid witness: 40 empty-history requests, no tools. Each independent
        # mutation must fail; timing is gated on the same verifier.
        reference = {'requests':[{'model':'bench', 'system':'', 'items':'hash', 'count':0,
            'tools':[{'name':'read','parameters':{'type':'object'}}]} for _ in range(40)],
            'calls':[], 'events':[], 'streams':['first', 'second']}
        python = copy.deepcopy(reference)
        for request in python['requests']:
            request['tools'][0]['type'] = 'function'
        fixture = {'scenarios':{'test':{'results':{}}}}
        self.assertEqual(compare(reference,python,fixture,'test')['requests'],40)
        for change in ('history','schema','stream','extra_request','tool'):
            candidate = copy.deepcopy(python)
            if change == 'history': candidate['requests'][3]['items'] = 'changed'
            elif change == 'schema': candidate['requests'][0]['tools'][0]['parameters']['additionalProperties'] = False
            elif change == 'stream': candidate['streams'].reverse()
            elif change == 'extra_request': candidate['requests'].append(candidate['requests'][0])
            else: candidate['calls'].append(1)
            with self.subTest(change=change), self.assertRaises((AssertionError, ValueError)):
                compare(reference,candidate,fixture,'test')

    def test_bookkeeping_gate_checks_payloads_admission_and_user_identity(self):
        events = [
            {'type':'queue/append','data':{'id':'q1','message':'hello','max_steps':10}},
            {'type':'queue/pop','data':{'ids':['q1'],'reason':'admitted','turn':1}},
            {'type':'user/message','data':{'message':{'id':'q1','items':[{'content':'hello'}]}}},
            {'type':'request/config','data':{'config':{'provider':'bench','model':'bench','tools':[]},'reason':'initial'}},
        ]
        expected = bookkeeping(events, 'python')
        for mutation in ('missing_pop','wrong_pop','different_user_id','changed_user_content'):
            candidate = copy.deepcopy(events)
            if mutation == 'missing_pop': del candidate[1]
            elif mutation == 'wrong_pop': candidate[1]['data']['ids'] = ['other']
            elif mutation == 'different_user_id': candidate[2]['data']['message']['id'] = 'other'
            else: candidate[2]['data']['message']['items'][0]['content'] = 'different'
            with self.subTest(mutation=mutation), self.assertRaises(AssertionError):
                bookkeeping(candidate,'python')
        for index, field, value in ((0,'message','different'), (3,'model','other'), (3,'tools',[{'name':'changed'}])):
            candidate = copy.deepcopy(events)
            target = candidate[index]['data']['config'] if index == 3 else candidate[index]['data']
            target[field] = value
            if index == 0:
                candidate[2]['data']['message']['items'][0]['content'] = value
            self.assertNotEqual(bookkeeping(candidate,'python'), expected)

    def test_catalog_gate_checks_rows_metadata_and_every_log(self):
        from catalog import inputs
        fixture = {**self.fixture, 'id':'parent','time':100,'version':4,'descriptorVersion':3,
            'dimensions':{'childHistoryTurns':1}, 'children':[{'id':'child','createdAt':101,'label':'child'}],
            'catalog':[{'type':'subagent/catalog','seq':0,'time':100,
                'data':{'version':0,'childId':'child','childCreatedAt':101,'mode':'continuable','label':'child'}}]}
        rows = [{'id':'child','createdAt':101,'mode':'continuable','label':'child'}]
        views = {'subagentCatalog':rows,'subagent':None,'subagentTiming':{'settledMs':0},
                 'sessionListMetadata':{'blank':True,'lastPromptAt':None}}
        reference = {'first':views,'repeated':copy.deepcopy(views),'logs':[]}
        names = {'subagentCatalog':'subagents.list','subagentTiming':'subagents.timing','subagent':'subagents.identity','sessionListMetadata':'session_list_metadata'}
        python = {'first':{names.get(k,k):v for k,v in views.items()},'logs':[]}
        python['repeated'] = copy.deepcopy(python['first'])
        n = len(fixture['history'])
        rawchild = [*fixture['history'],{'type':'session/end-seed','seq':n,'time':100+n,'data':{'inherited':True}},
                    {'type':'subagent/descriptor','seq':n+1,'time':101+n,
                     'data':{'version':3,'mode':'continuable','provider':'fork','label':'child'}}]
        fields = {'created_at':'createdAt','parent_session':'parentSession','is_seeded':'isSeeded','delegation_depth':'delegationDepth'}
        for id,events,metadata in inputs(fixture):
            self.assertEqual([event.source for event in events],
                ['parent'] * n + ['child'] * 2 if id == 'child' else ['parent'])
            python['logs'].append({'id':id,'metadata':metadata,'count':len(events),'eventsSha256':digest([e.to_dict() for e in events])})
            reference['logs'].append({'header':{'version':4,'id':id,**{fields.get(k,k):v for k,v in metadata.items()}},
                'inherited':n if id=='child' else 0,'count':len(events),
                'eventsSha256':digest(rawchild if id=='child' else fixture['catalog'])})
        self.assertEqual(compare_catalog(reference,python,fixture)['logs'],2)
        for mutation in ('row','repeat','header','boundary','hash','missing_child'):
            left,right=copy.deepcopy(reference),copy.deepcopy(python)
            if mutation=='row': right['first']['subagents.list'][0]['label']='wrong'
            elif mutation=='repeat': right['repeated']['subagents.list']=[]
            elif mutation=='header': right['logs'][0]['metadata']['parent_session']='other'
            elif mutation=='boundary': left['logs'][0]['inherited']=0
            elif mutation=='hash': right['logs'][0]['eventsSha256']='corrupt'
            else: right['logs'].pop(0)
            with self.subTest(mutation=mutation),self.assertRaises(AssertionError):
                compare_catalog(left,right,fixture)

    def test_configuration_normalization_rejects_lost_fields(self):
        config = {'provider':'bench', 'model':'bench', 'tools':[]}
        reference = [
            {'type':'request/header', 'data':{'header':{'config':{'provider':'bench','model':'bench'}, 'tools':[]}, 'reason':'initial'}},
            {'type':'request/context', 'data':{'provider':'bench','model':'bench'}},
        ]
        python = [{'type':'request/config', 'data':{'config':config, 'reason':'initial'}}]
        self.assertEqual(bookkeeping(reference, 'typescript'), bookkeeping(python, 'python'))
        for change in ('missing_context', 'changed_context', 'extra_context', 'reason', 'extra_config'):
            left, right = copy.deepcopy(reference), copy.deepcopy(python)
            if change == 'missing_context': left.pop()
            elif change == 'changed_context': left[1]['data']['model'] = 'other'
            elif change == 'extra_context': left[1]['data']['contextWindow'] = 1000
            elif change == 'reason': right[0]['data']['reason'] = 'change'
            else: right[0]['data']['config']['extra'] = True
            with self.subTest(change=change), self.assertRaises(AssertionError):
                self.assertEqual(bookkeeping(left, 'typescript'), bookkeeping(right, 'python'))


class BenchmarkProviderTests(unittest.IsolatedAsyncioTestCase):
    async def test_provider_emits_exact_fixture_chunks_and_rejects_extra_requests(self):
        chunks = [{'type':'block-start','index':0,'blockType':'text'},
            {'type':'text-delta','index':0,'text':'Hi'},
            {'type':'block-end','index':0,'block':{'type':'text','text':'Hi'}},
            {'type':'usage','usage':{'inputTokens':10000,'outputTokens':100}},
            {'type':'finish','reason':{'kind':'stop'}}]
        provider = ScriptedProvider({'replies':[{'chunks':chunks,'content':[{'type':'text','text':'Hi'}]}]}, verify=True)
        updates = []
        response = await provider.generate(LlmRequest('bench', (), on_update=updates.append))
        self.assertEqual([signature(value) for value in updates], [signature(update(c)) for c in chunks])
        self.assertEqual(normalized(response.output), [['text','assistant','Hi']])
        self.assertEqual(len(provider.requests),1)
        with self.assertRaises(IndexError):
            await provider.generate(LlmRequest('bench', ()))
