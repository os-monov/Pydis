"""Catalog workload through production immutable session snapshots."""
import asyncio
import json
from pathlib import Path
import resource
import sys
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pydis.harness import Harness
from pydis.plugins import Sessions, Projection, JsonlPersistence
from pydis.plugins.events import Event
from pydis.plugins.session_snapshots import SessionSnapshots
from pydis.plugins.subagents import Subagents
from pydis.plugins.sessions import SessionEvent
from workload import history, digest


def inputs(fixture):
    """Shared source-authored events; representation adaptation preserves envelopes."""
    inherited = [event.update(seq=event.seq, time=event.time, source=fixture['id']) for event in history(fixture)]
    for child in fixture['children']:
        n = len(inherited)
        events = [*inherited, SessionEvent('session/end-seed', {'inherited':True}, seq=n,time=fixture['time']+n,source=child['id']),
            SessionEvent('subagent/descriptor', {'version':fixture['descriptorVersion'], 'mode':'continuable',
                'provider':'fork', 'label':child['label']},seq=n+1,time=fixture['time']+n+1,source=child['id'])]
        yield child['id'], events, {'created_at':child['createdAt'], 'cwd':'/bench', 'parent_session':fixture['id'],
            'is_seeded':True,'origin':'subagent','delegation_depth':1}
    yield fixture['id'], [SessionEvent.from_dict({**event, 'source':fixture['id']}) for event in fixture['catalog']], {'created_at':fixture['time'],'cwd':'/bench','is_seeded':False,'delegation_depth':0}


async def main(command, fixture_path, root, verify_path=''):
    fixture = json.loads(Path(fixture_path).read_text()) if command == 'seed' or verify_path else None
    harness = await (Harness().plugin(Sessions).plugin(Projection)
        .plugin(JsonlPersistence, {'directory':root,'compression':'zstd'})
        .plugin(SessionSnapshots).plugin(Subagents).build())
    ctx = harness.ctx
    try:
        if command == 'seed':
            for id, events, metadata in inputs(fixture):
                session = ctx.sessions.create(id,events=events,metadata=metadata)
                await ctx.persistence.save(session)
                await session.aclose()
            print(json.dumps({'seeded':True}))
            return
        async def read():
            return (await ctx.sessions.snapshots.get('bench-parent')).views
        cpu = resource.getrusage(resource.RUSAGE_SELF)
        start = perf_counter()
        first = await read()
        first_done = perf_counter()
        repeated = await read()
        end = perf_counter()
        usage = resource.getrusage(resource.RUSAGE_SELF)
        assert len(first['subagents.list']) == len(repeated['subagents.list']) == 16
        report = {'totalMs':(end-start)*1000,'firstMs':(first_done-start)*1000,'repeatMs':(end-first_done)*1000,
            'cpuUserMs':(usage.ru_utime-cpu.ru_utime)*1000,'cpuSystemMs':(usage.ru_stime-cpu.ru_stime)*1000,
            'peakRssMb':usage.ru_maxrss/(1024**2 if sys.platform=='darwin' else 1024),'children':16}
        if verify_path:
            logs = []
            for id in [fixture['id'], *(c['id'] for c in fixture['children'])]:
                snapshot = await ctx.sessions.snapshots.get(id, projections=False)
                metadata = Event('metadata',0,0,snapshot.metadata).to_dict()['data']
                logs.append({'id':id,'metadata':metadata,'eventsSha256':digest([e.to_dict() for e in snapshot.events]),'count':len(snapshot.events)})
            plain = lambda data: Event('views',0,0,data).to_dict()['data']
            Path(verify_path).write_text(json.dumps({'first':plain(first),'repeated':plain(repeated),'logs':logs}))
        print(json.dumps(report))
    finally:
        await harness.aclose()


if __name__ == '__main__':
    asyncio.run(main(*sys.argv[1:]))
