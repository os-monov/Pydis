"""Fresh-process pydis adapter: production queue/loop/tool/stream/persistence path."""
import asyncio
import gc
import json
from pathlib import Path
import resource
import sys
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pydis.harness import Harness
from pydis.plugins import Sessions, Projection, SystemPrompt, Tools, ToolCalls, LlmRuntime, Loops, MessageQueue
from pydis.plugins.persistence import JsonlPersistence
from pydis.plugins.tools import ToolDefinition
from pydis.plugins.system_prompt import PromptSection
from workload import ScriptedProvider, history, digest, signature
from pydis.plugins.llm import ResponseAccumulator


async def main(command: str, fixture_path: str, root: str, scenario: str = '', verify_path: str = ''):
    fixture = json.loads(Path(fixture_path).read_text())
    harness = await (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
        .plugin(Tools, {'scheduling':True, 'concurrent':10}).plugin(ToolCalls).plugin(LlmRuntime)
        .plugin(Loops).plugin(MessageQueue).plugin(JsonlPersistence, {'directory':root, 'compression':'zstd'}).build())
    ctx = harness.ctx
    try:
        if command == 'seed':
            historical = json.loads(Path(fixture_path).with_name('history.json').read_text())
            session = ctx.sessions.create(fixture['id'], events=history(historical), provider='bench', model='bench')
            await ctx.persistence.save(session)
            print(json.dumps({'seeded':True}))
            return
        script = fixture['scenarios'][scenario]
        provider = ScriptedProvider(script, verify=bool(verify_path))
        ctx.llm.register('bench', provider)
        ctx.system_prompt.section(PromptSection('identity', fixture['systemPrompt']))
        calls = []
        async def execute(arguments):
            calls.append(arguments['ordinal'])
            return script['results'][str(arguments['ordinal'])]
        ctx.tools.register(ToolDefinition('bench_tool', 'Read a bounded synthetic module.',
            {'type':'object', 'properties':{'ordinal':{'type':'number'}}, 'required':['ordinal']}, execute, concurrent=True))
        session = None
        if scenario == 'request-history':
            session = await ctx.persistence.load(fixture['id'])
        gc.collect()
        cpu = resource.getrusage(resource.RUSAGE_SELF)
        start = perf_counter()
        if session is None:
            session = await ctx.persistence.load(fixture['id'])
        resumed = perf_counter()
        for prompt in ([] if command == 'inspect' else script['prompts']):
            session.queue.push(prompt)
            await session.idle()
        turns_done = perf_counter()
        await ctx.persistence.flush(session)
        end = perf_counter()
        usage = resource.getrusage(resource.RUSAGE_SELF)
        if command != 'inspect' and (provider.count != 40 or len(calls) != len(script['results'])):
            raise ValueError('Incomplete workload')
        if verify_path:
            Path(verify_path).write_text(json.dumps({'requests':provider.requests, 'calls':calls,
                'events':[event.to_dict() for event in session.events],
                'streams':[digest([signature(u) for _, u in ResponseAccumulator.expand(e.stream)])
                    for e in session.events if e.type == 'assistant/message']}))
        print(json.dumps({'totalMs':(end-start)*1000, 'resumeMs':(resumed-start)*1000,
            'turnsMs':(turns_done-resumed)*1000, 'flushMs':(end-turns_done)*1000,
            'cpuUserMs':(usage.ru_utime-cpu.ru_utime)*1000, 'cpuSystemMs':(usage.ru_stime-cpu.ru_stime)*1000,
            'peakRssMb':usage.ru_maxrss/(1024**2 if sys.platform == 'darwin' else 1024),
            'requests':provider.count, 'toolCalls':len(calls), 'events':session.seq}))
    finally:
        await harness.aclose()


if __name__ == '__main__':
    asyncio.run(main(*sys.argv[1:]))
