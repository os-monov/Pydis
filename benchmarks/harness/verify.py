"""Fail closed on request, stream, history, tool or restart mismatches."""
from collections import Counter

from workload import digest, item, normalized
from pydis.plugins.sessions import ConversationItem


def compare_profile(reference: dict, python: dict) -> dict:
    """Audit the exercised SDK profile, including wire delivery and real file data."""
    fixture = reference['fixture']
    turns, batch = fixture['dimensions']['profileTurns'], fixture['dimensions']['toolsPerLiveTurn']
    assert reference['cwd'] == python['cwd']
    assert len(reference['requests']) == len(python['requests']) == turns * 2
    for left, right in zip(reference['requests'],python['requests'],strict=True):
        right = {**right,'tools':[{k:v for k,v in tool.items() if k!='type'} for tool in right['tools']]}
        assert left == right, 'SDK model request differs'
        assert left['tools'] == fixture['tools']
    assert reference['streams'] == python['streams'] and len(reference['streams']) == turns*2
    assert conversation(reference['events'],'typescript') == conversation(python['events'],'python')
    left, right = bookkeeping(reference['events'],'typescript'), bookkeeping(python['events'],'python')
    assert len(left['configs']) == len(right['configs']) == 1
    assert left == right, 'SDK durable queue/configuration differs'
    expected_ids=[f'profile-call-{turn*2}-{index}' for turn in range(turns) for index in range(batch)]
    import json
    expected_args=json.dumps({'command':'view','path':reference['cwd']+'/synthetic.txt'},separators=(',',':'))
    lines=fixture['text'].split('\n')
    output=f"Here's the content of {reference['cwd']}/synthetic.txt with line numbers (which has a total of {len(lines)} lines):\n"
    output+='\n'.join(f'{index:6}  {line}' for index,line in enumerate(lines,1))+'\n'
    counts={}
    for language,report in (('typescript',reference),('python',python)):
        events=report['events']
        assert [e['seq'] for e in events]==list(range(len(events)))
        counts[language]=Counter(e['type'] for e in events)
        expected={'turn/start':turns,'turn/end':turns,'step/start':turns*2,'step/end':turns*2,
            'system/message':1,'user/message':turns+1,'assistant/message':turns*2,
            'tool/call':turns*batch,'tool/result':turns*batch,'session/title':1}
        if language=='typescript':
            expected.update({'agent/inbox/spliced':turns*2,'request/header':1,'request/context':1})
        else:
            expected.update({'queue/append':turns,'queue/pop':turns,'model/selected':1,'request/config':1})
            assert all(e.get('source') == fixture['id'] for e in events), 'SDK event source differs'
        assert counts[language]==expected, 'SDK durable event vocabulary/count differs'
        tools=[e for e in events if e['type'] in ('tool/call','tool/result')]
        assert [e['type'] for e in tools]==['tool/call','tool/result']*(turns*batch), 'exclusive tool ordering changed'
        for index,identity in enumerate(expected_ids):
            call,result=tools[index*2:index*2+2]
            a,b=call['data'],result['data']
            assert a['callId' if language=='typescript' else 'call_id']==identity
            assert a['name']=='str_replace_editor' and a['arguments']==expected_args
            assert (a['turn'],a['step'])==(index//batch+1,1)==(b['turn'],b['step'])
            if language=='typescript':
                assert result['sourceEventSeqs']==[call['seq']]
                assert b['message']['toolCallId']==identity and not b['message']['isError']
                assert b['message']['content']==[{'type':'text','text':output}]
            else:
                assert b['call_seq']==call['seq'] and not b['is_error']
                assert b['message']['source']=={'kind':'tool','call_id':identity}
                assert b['message']['items']==[{'type':'function_call_output','call_id':identity,'output':output}]
                assistant=events[a['assistant_seq']]
                assert assistant['type']=='assistant/message'
                assert {'type':'function_call','call_id':identity,'name':a['name'],'arguments':a['arguments']} in assistant['data']['message']['items']
        users=[e for e in events if e['type']=='user/message']
        messages=[e['data'] if language=='typescript' else e['data']['message'] for e in users]
        assert sum(m['source']=={'kind':'user'} for m in messages)==turns
        context=[m for m in messages if m['source']['kind']=='runtime-context']
        assert len(context)==1
        assert context[0]['source']=={'kind':'runtime-context','form':'snapshot','sections':[
            {'name':'working-directory:current','text':'Current working directory: '+json.dumps(reference['cwd'])+'.'}]}
        title=next(e['data'] for e in events if e['type']=='session/title')
        assert title=={'title':'Read the synthetic file 0','messageSeqs':[users[0]['seq']],'source':{'kind':'fallback'}}
        assert len(report['runs'])==turns
        wire=[]
        for index,run in enumerate(report['runs']):
            assert run['sessionId']==fixture['id'] and run['finishReason']=='completed'
            assert run['finalResponse']==''.join(b['text'] for b in fixture['final']['content'] if b['type']=='text')
            assert [n['method'] for n in run['notifications'] if n['method']!='session.event']==['session.status','session.status']
            assert [n['params']['status'] for n in run['notifications'] if n['method']=='session.status']==['running','idle']
            delivered=[n['params']['event'] for n in run['notifications'] if n['method']=='session.event']
            assert run['events']==delivered
            assert all(n['params']['sessionId']==fixture['id'] for n in run['notifications'])
            assert sum(e['type']=='turn/start' for e in delivered)==sum(e['type']=='turn/end' for e in delivered)==1
            assert next(e for e in delivered if e['type']=='turn/start')['data']['turn']==index+1
            wire.extend(delivered)
        assert wire==events, 'SDK dropped, duplicated or reordered stored-event notifications'
    return {'turns':turns,'requests':turns*2,'toolCalls':turns*batch,'eventCounts':counts,
        'conversationSha256':digest(conversation(reference['events'],'typescript')),
        'checks':['every actual model request/hash/full tool schema','every stored stream hash','full projected conversation',
            '800 real file-view outputs and exact call/result links','exclusive tool ordering','durable queue identity and configuration',
            'working-directory source and fallback title','every SDK event notification exactly once in log order','all final responses and running/idle transitions']}


def compare_catalog(reference: dict, python: dict, fixture: dict) -> dict:
    """Check every projected field and all 17 durable logs, not just child counts."""
    from catalog import inputs
    keys = {'sessionListMetadata':'session_list_metadata', 'subagentCatalog':'subagents.list', 'subagentTiming':'subagents.timing', 'subagent':'subagents.identity'}
    for phase in ('first', 'repeated'):
        assert {keys[key]:value for key,value in reference[phase].items()} == python[phase], 'catalog projection differs'
    assert reference['first'] == reference['repeated']
    assert python['first'] == python['repeated']
    expected_rows = [{'id':child['id'],'createdAt':child['createdAt'],'mode':'continuable','label':child['label']} for child in fixture['children']]
    assert python['first']['subagents.list'] == expected_rows
    expected = {id:(events, metadata) for id,events,metadata in inputs(fixture)}
    assert len(reference['logs']) == len(python['logs']) == len(expected)
    assert {row['id'] for row in python['logs']} == set(expected)
    assert {row['header']['id'] for row in reference['logs']} == set(expected)
    pylogs = {row['id']:row for row in python['logs']}
    children = {row['id']:row for row in fixture['children']}
    fields = {'created_at':'createdAt','parent_session':'parentSession','is_seeded':'isSeeded','delegation_depth':'delegationDepth'}
    for row in reference['logs']:
        id = row['header']['id']
        events, metadata = expected[id]
        assert pylogs[id]['metadata'] == metadata
        assert row['header'] == {'version':fixture['version'],'id':id,**{fields.get(k,k):v for k,v in metadata.items()}}
        assert row['inherited'] == (len(fixture['history']) if id in children else 0)
        assert row['count'] == pylogs[id]['count'] == len(events)
        assert pylogs[id]['eventsSha256'] == digest([e.to_dict() for e in events])
        if id == fixture['id']:
            raw = fixture['catalog']
        else:
            child, n = children[id], len(fixture['history'])
            raw = [*fixture['history'], {'type':'session/end-seed','seq':n,'time':fixture['time']+n,'data':{'inherited':True}},
                   {'type':'subagent/descriptor','seq':n+1,'time':fixture['time']+n+1,'data':{'version':fixture['descriptorVersion'],
                        'mode':'continuable','provider':'fork','label':child['label']}}]
        assert row['eventsSha256'] == digest(raw)
    return {'children':len(children),'logs':len(expected),'inheritedTurnsPerChild':fixture['dimensions']['childHistoryTurns'],
            'checks':['every catalog row in order','every exported projection on first and repeat reads',
                      'exact parent/child metadata and inheritance boundary','every persisted event/stream in all 17 logs']}


def conversation(events: list[dict], language: str) -> list:
    result = []
    system = []
    for event in events:
        kind, data = event['type'], event['data']
        if kind not in ('system/message', 'user/message', 'assistant/message', 'tool/result'):
            continue
        if language == 'python':
            values = normalized(ConversationItem.parse(value) for value in data['message']['items'])
        else:
            message = data if kind == 'user/message' else data['message']
            if kind == 'tool/result':
                values = [['result', message['toolCallId'], b['text']] for b in message['content']]
            else:
                values = normalized(item(b, message['role']) for b in message['content'])
        if kind == 'system/message':
            system = values
        else:
            result.extend(values)
    return system + result


def bookkeeping(events: list[dict], language: str) -> dict:
    """Compare durable queue transitions/configuration, preserving their order/content.

    Queue names differ by public API; runtime-generated identifiers are mapped
    through their exact pending entry. No tool schema or request config is dropped.
    """
    transitions, configs, contexts = [], [], []
    pending = []
    admitted = {}
    for event in events:
        kind, data = event['type'], event['data']
        if kind == 'agent/inbox/spliced':
            assert data['target'] == 'next-turn', 'unexpected benchmark inbox target'
            start, count = data['start'], data.get('removedCount', 0)
            assert 0 <= start <= len(pending) and 0 <= count <= len(pending) - start
            for identity, content in pending[start:start + count]:
                transitions.append(['pop', content])
                admitted[identity] = content
            inserted = []
            for message in data['inserted']:
                assert message['role'] == 'user' and message['source'] == {'kind':'user'}
                assert all(part['type'] == 'text' for part in message['content'])
                content = ''.join(part['text'] for part in message['content'])
                inserted.append((message['id'], content))
                transitions.append(['append', content])
            pending[start:start + count] = inserted
        elif kind == 'queue/append':
            assert data['max_steps'] == 10
            assert data['id'] not in {entry[0] for entry in pending}
            pending.append((data['id'], data['message']))
            transitions.append(['append', data['message']])
        elif kind == 'queue/pop':
            assert data['reason'] == 'admitted' and len(data['ids']) == 1
            identity, content = pending.pop(0)
            assert data['ids'][0] == identity
            admitted[identity] = content
            transitions.append(['pop', content])
        elif kind == 'user/message':
            message = data if language == 'typescript' else data['message']
            if message['id'] in admitted:
                content = (''.join(part['text'] for part in message['content']) if language == 'typescript'
                           else ''.join(part['content'] for part in message['items']))
                assert admitted.pop(message['id']) == content
        elif kind == 'request/header':
            assert language == 'typescript', 'obsolete pydis request/header'
            assert set(data) <= {'header', 'reason', 'startsSeries'}
            assert data['reason'] == 'initial' and data.get('startsSeries', True) is True
            header = data['header']
            assert set(header) == {'config', 'tools'}
            assert set(header['config']) == {'provider', 'model'}
            configs.append({**header['config'], 'tools': header['tools']})
        elif kind == 'request/context':
            assert language == 'typescript', 'obsolete pydis request/context'
            assert set(data) == {'provider', 'model'}, 'unexercised request context fields'
            contexts.append(data)
        elif kind == 'request/config':
            assert language == 'python'
            assert set(data) == {'config', 'reason'} and data['reason'] == 'initial'
            assert set(data['config']) == {'provider', 'model', 'tools'}
            configs.append(data['config'])
    if language == 'typescript':
        assert contexts == [{key: config[key] for key in ('provider', 'model')} for config in configs], 'request context differs'
    assert not pending, 'benchmark left queued inputs'
    assert not admitted, 'consumed input did not become its identified user message'
    return {'queue': transitions, 'configs': configs}


def compare(reference: dict, python: dict, fixture: dict, scenario: str) -> dict:
    for index, (left, right) in enumerate(zip(reference['requests'], python['requests'], strict=True)):
        right = {**right, 'tools':[{k:v for k,v in tool.items() if k != 'type'} for tool in right['tools']]}
        if left != right:
            raise AssertionError(f'Request {index} differs: {left!r} != {right!r}')
    assert len(reference['requests']) == 40
    expected_calls = [int(key) for key in fixture['scenarios'][scenario]['results']]
    assert reference['calls'] == python['calls'] == expected_calls
    assert reference['streams'] == python['streams'], 'Stored stream chunks differ'
    assert bookkeeping(reference['events'], 'typescript') == bookkeeping(python['events'], 'python'), 'Durable bookkeeping differs'
    left = conversation(reference['events'], 'typescript')
    right = conversation(python['events'], 'python')
    assert left == right, 'Final conversation differs'
    counts = {lang:Counter(e['type'] for e in report['events']) for lang,report in [('typescript', reference),('python', python)]}
    for kind in ('turn/start','turn/end','step/start','step/end','user/message','assistant/message','tool/call','tool/result'):
        assert counts['typescript'][kind] == counts['python'][kind], f'{kind} count differs'
    for language, report in [('typescript', reference), ('python', python)]:
        calls = {}
        settled = set()
        for event in report['events']:
            data = event['data']
            if event['type'] == 'tool/call':
                calls[event['seq']] = data['callId' if language == 'typescript' else 'call_id']
            elif event['type'] == 'tool/result':
                seq = event['sourceEventSeqs'][0] if language == 'typescript' else data['call_seq']
                identity = data['message']['toolCallId'] if language == 'typescript' else data['message']['source']['call_id']
                assert seq not in settled and calls[seq] == identity
                assert not (data['message'].get('isError', False) if language == 'typescript' else data['is_error'])
                settled.add(seq)
        assert set(calls) == settled
    return {'requests':40,'toolCalls':len(expected_calls),'conversationItems':len(left),
        'conversationSha256':digest(left),'streamResponses':len(reference['streams']), 'eventCounts':counts,
        'checks':['all request hashes and schemas','all stored stream chunk hashes','ordered tool invocations',
                  'tool result references and success','queue transitions and input identity','full request configuration (reference header/context; pydis request/config)','final conversation','turn/step/message/tool counts']}
