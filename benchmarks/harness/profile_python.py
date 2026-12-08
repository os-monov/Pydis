"""SDK-shaped subprocess workload using the production pydis execution path.

The small stdio adapter is benchmark infrastructure, not a public SDK. The
file-view callback implements the exercised regular-file/full-view case only;
unsupported tool operations fail rather than returning canned results.
"""
import asyncio
import json
from pathlib import Path
import stat
import subprocess
import sys
from time import perf_counter

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1]))


def send(value):
    sys.stdout.write(json.dumps(value, ensure_ascii=False, separators=(',', ':')) + '\n')
    sys.stdout.flush()


async def serve(root: Path, fixture: dict, cwd: Path, verify: str):
    from pydis.harness import Harness
    from pydis.plugins import (Sessions, Projection, SystemPrompt, Tools, ToolCalls,
                               LlmRuntime, Loops, MessageQueue)
    from pydis.plugins.persistence import JsonlPersistence
    from pydis.plugins.durability import Durability
    from pydis.plugins.working_directory import WorkingDirectory
    from pydis.plugins.titles import SessionTitle
    from pydis.plugins.tools import ToolDefinition
    from pydis.plugins.system_prompt import PromptSection
    from pydis.plugins.llm import (ItemStarted, ItemFinished, ToolArgumentsDelta,
                                   ResponseFinished, LlmResponse, ResponseAccumulator)
    from pydis.plugins.sessions import FunctionCall
    from workload import update, item, normalized, digest, signature

    class Provider:
        count = 0

        def __init__(self):
            self.requests = []

        async def generate(self, request):
            serial = self.count
            self.count += 1
            if verify:
                values = normalized(request.input)
                self.requests.append(dict(model=request.model, system=request.instructions,
                    items=digest(values), count=len(values), tools=[t.to_dict() for t in request.tools]))
            if serial % 2:
                reply = fixture['final']
                updates = [update(chunk) for chunk in reply['chunks']]
                response = LlmResponse(tuple(item(block) for block in reply['content']), updates[-2], updates[-1])
            else:
                updates, calls = [], []
                arguments = json.dumps({'command':'view', 'path':str(cwd/'synthetic.txt')}, separators=(',', ':'))
                for index in range(fixture['dimensions']['toolsPerLiveTurn']):
                    call = FunctionCall(f'profile-call-{serial}-{index}', 'str_replace_editor', arguments)
                    identity = f'item-{index}'
                    updates.extend((ItemStarted(identity,index,'function_call'),
                        ToolArgumentsDelta(identity,index,arguments,call.call_id,call.name), ItemFinished(identity,index,call)))
                    calls.append(call)
                updates.append(ResponseFinished('tool-calls'))
                response = LlmResponse(tuple(calls), finish=updates[-1])
            for change in updates:
                if request.on_update:
                    request.on_update(change)
            return response

    harness = await (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
        .plugin(Tools, {'scheduling':True,'concurrent':10}).plugin(ToolCalls).plugin(LlmRuntime)
        .plugin(Loops).plugin(MessageQueue)
        .plugin(JsonlPersistence, {'directory':str(root/'profile-sessions'),'compression':'zstd'})
        .plugin(WorkingDirectory).plugin(SessionTitle).plugin(Durability).build())
    ctx, provider = harness.ctx, Provider()
    ctx.llm.register('bench',provider)
    ctx.system_prompt.section(PromptSection('identity',fixture['systemPrompt']))
    calls = 0

    async def view(arguments):
        nonlocal calls
        if set(arguments) != {'command','path'} or arguments['command'] != 'view':
            raise ValueError('profile only exercises a full regular-file view')
        path = Path(arguments['path'])
        info = await asyncio.to_thread(path.stat)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError('not a regular file')
        text = await asyncio.to_thread(path.read_text, encoding='utf-8')
        lines = text.split('\n')
        numbered = '\n'.join(f'{index:6}  {line}' for index,line in enumerate(lines,1))
        calls += 1
        return f"Here's the content of {path} with line numbers (which has a total of {len(lines)} lines):\n{numbered}\n"

    def unsupported(_arguments):
        raise AssertionError('unexercised SDK tool invoked')

    for declaration in fixture['tools']:
        ctx.tools.register(ToolDefinition(**declaration,
            execute=view if declaration['name']=='str_replace_editor' else unsupported, concurrent=False))
    session = None

    def notify(session, event):
        params = {'sessionId':session.id}
        if event.type=='turn/start':
            send({'jsonrpc':'2.0','method':'session.status','params':{**params,'status':'running'}})
        send({'jsonrpc':'2.0','method':'session.event','params':{**params,'event':event.to_dict()}})
        if event.type=='turn/end':
            send({'jsonrpc':'2.0','method':'session.status','params':{**params,'status':'idle'}})

    ctx.on('session/event',notify)
    try:
        while line := await asyncio.to_thread(sys.stdin.readline):
            request = json.loads(line)
            method = request['method']
            if method == 'initialize':
                send({'jsonrpc':'2.0','id':request['id'],'result':{'ready':True}})
            elif method == 'query':
                if session is None:
                    session=ctx.sessions.create(fixture['id'],provider='bench',model='bench',metadata={'cwd':str(cwd)})
                    await ctx.persistence.save(session)
                session.queue.push(request['params']['message'])
                send({'jsonrpc':'2.0','id':request['id'],'result':{'accepted':True}})
                await session.idle()
            elif method == 'shutdown':
                await harness.aclose()
                send({'jsonrpc':'2.0','id':request['id'],'result':{'requests':provider.count,'toolCalls':calls}})
                break
            else:
                raise ValueError(f'unsupported method: {method}')
    finally:
        await harness.aclose()
    if verify:
        events = session.events
        Path(verify).write_text(json.dumps({'cwd':str(cwd),'events':[e.to_dict() for e in events],
            'requests':provider.requests,'streams':[digest([signature(u) for _,u in ResponseAccumulator.expand(e.stream)])
                for e in events if e.type=='assistant/message']}))


def client(root: Path, fixture_path: Path, cwd: Path, verify: str):
    root, fixture_path, cwd = root.resolve(), fixture_path.resolve(), cwd.resolve()
    verify = str(Path(verify).resolve()) if verify else ''
    fixture = json.loads(fixture_path.read_text())
    cwd.mkdir(parents=True,exist_ok=True)
    (cwd/'synthetic.txt').write_text(fixture['text'])
    child = None
    runs, serial = [], 0
    start = perf_counter()
    try:
        child = subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'serve',str(root),str(fixture_path),str(cwd),verify],
            cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)

        def request(method, params=None):
            nonlocal serial
            serial += 1
            child.stdin.write(json.dumps({'jsonrpc':'2.0','id':serial,'method':method,'params':params})+'\n')
            child.stdin.flush()
            notifications, result = [], None
            idle = method != 'query'
            while result is None or not idle:
                line = child.stdout.readline()
                if not line:
                    raise RuntimeError(f'profile subprocess exited: {child.poll()}')
                message = json.loads(line)
                if 'method' in message:
                    notifications.append({k:v for k,v in message.items() if k!='jsonrpc'})
                    if message['method']=='session.status' and message['params']['status']=='idle':
                        idle = True
                else:
                    if message.get('id') != serial or 'error' in message:
                        raise RuntimeError(f'invalid RPC response: {message}')
                    result = message['result']
            return result, notifications

        request('initialize')
        booted = perf_counter()
        requests = tools = 0
        for turn in range(fixture['dimensions']['profileTurns']):
            _, notifications = request('query',{'message':f'Read the synthetic file {turn}'})
            events=[n['params']['event'] for n in notifications if n['method']=='session.event']
            requests += sum(e['type']=='assistant/message' for e in events)
            results = [e for e in events if e['type']=='tool/result']
            tools += len(results)
            if any(e['data']['is_error'] or 'export const synthetic = 42;' not in e['data']['message']['items'][0]['output'] for e in results):
                raise RuntimeError('file view failed')
            assistant = next(e for e in reversed(events) if e['type']=='assistant/message')
            final = ''.join(i['content'] for i in assistant['data']['message']['items'] if i['type']=='message')
            reason = next(e for e in reversed(events) if e['type']=='turn/end')['data']['status']
            if verify:
                runs.append({'sessionId':fixture['id'],'finalResponse':final,'finishReason':reason,'events':events,'notifications':notifications})
        turns_done = perf_counter()
        counts, _ = request('shutdown')
        child.stdin.close()
        expected_requests = fixture['dimensions']['profileTurns'] * 2
        expected_tools = fixture['dimensions']['profileTurns'] * fixture['dimensions']['toolsPerLiveTurn']
        if child.wait(timeout=20) != 0 or counts != {'requests':expected_requests,'toolCalls':expected_tools} or (requests,tools)!=(expected_requests,expected_tools):
            raise RuntimeError('incomplete profile workload')
        end = perf_counter()
        if verify:
            output=json.loads(Path(verify).read_text())
            output['runs']=runs
            Path(verify).write_text(json.dumps(output))
        print(json.dumps({'totalMs':(end-start)*1000,'bootMs':(booted-start)*1000,
            'turnsMs':(turns_done-booted)*1000,'closeMs':(end-turns_done)*1000,'requests':requests,'toolCalls':tools}))
    finally:
        if child is not None:
            if child.poll() is None:
                child.kill()
                child.wait()
            child.stdout.close()
            if not child.stdin.closed:
                child.stdin.close()


if __name__=='__main__':
    mode, root, fixture_path, cwd, verify = sys.argv[1:]
    if mode=='serve':
        asyncio.run(serve(Path(root),json.loads(Path(fixture_path).read_text()),Path(cwd),verify))
    elif mode=='run':
        client(Path(root),Path(fixture_path),Path(cwd),verify)
    elif mode=='inspect':
        from pydis.plugins.persistence.codec import JsonlCodec
        from pydis.plugins.sessions import Session
        paths=list((Path(root)/'profile-sessions').glob('*.zst'))
        if len(paths)!=1:
            raise ValueError('expected one persisted session')
        decoded=JsonlCodec('zstd').decode(paths[0].read_bytes())
        session=Session(decoded.header.id,None,events=decoded.events,metadata=dict(decoded.header.metadata))
        Path(verify).write_text(json.dumps({'events':[e.to_dict() for e in session.events]}))
        print(json.dumps({'events':session.seq}))
    else:
        raise ValueError(mode)
