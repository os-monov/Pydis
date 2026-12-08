/** Catalog differential: unchanged production query/projection/persistence plugins. */
import {createRequire} from 'node:module';
import {pathToFileURL} from 'node:url';
import {readFileSync, writeFileSync, readdirSync} from 'node:fs';
import {join, relative} from 'node:path';
import {createHash} from 'node:crypto';
const [source, command, fixturePath, root, verifyPath] = process.argv.slice(2);
const require = createRequire(join(source, 'benchmarks/package.json'));
const pkg = name => import(pathToFileURL(require.resolve(name)));
const {Context} = await pkg('@deepseek-ai/cordis');
const {default:Sessions, SESSION_FORMAT_VERSION} = await pkg('@deepseek-ai/dsh-session');
const {default:Projection} = await pkg('@deepseek-ai/dsh-session-projection');
const Persistence = await pkg('@deepseek-ai/dsh-session-persistence-jsonl');
const {default:Query} = await pkg('@deepseek-ai/dsh-session-query');
const {default:Subagents, SUBAGENT_DESCRIPTOR_VERSION} = await pkg('@deepseek-ai/dsh-subagent');
const {provideWorkingDirectoryFixture} = await pkg('@deepseek-ai/dsh-agent-loop-testkit');
const {expandAssistantStream} = await pkg('@deepseek-ai/dsh-llm/assistant-stream');
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
class CatalogQuery extends Query {
  searchSessions() {throw Error('outside benchmark');}
  searchEvents() {throw Error('outside benchmark');}
}
if (command === 'fixture') {
  const directory = join(source, 'benchmarks/.dsh-build/agent-continuation');
  const workload = join(directory, readdirSync(directory).find(name => /^workload-.*\.js$/.test(name)));
  const {r:dimensions, o:history, n:time, t:id} = await import(pathToFileURL(workload));
  const inherited = history(dimensions.childHistoryTurns);
  const streams = Object.fromEntries(inherited.filter(e=>e.type==='assistant/message').map(e=>[e.seq,expandAssistantStream(e.data.stream)]));
  const children = Array.from({length:dimensions.children}, (_, index)=>({id:`bench-child-${index}`, createdAt:time+index,
    label:`Synthetic child ${index}`}));
  const fixture = {id,time,dimensions,version:SESSION_FORMAT_VERSION,descriptorVersion:SUBAGENT_DESCRIPTOR_VERSION,
    children,history:inherited,streams, catalog:children.map((child,seq)=>({type:'subagent/catalog',seq,time:time+seq,
      data:{version:0,childId:child.id,childCreatedAt:child.createdAt,mode:'continuable',label:child.label}}))};
  writeFileSync(fixturePath, JSON.stringify(fixture));
  console.log(JSON.stringify({sha256:createHash('sha256').update(readFileSync(fixturePath)).digest('hex'), sourceArtifact:relative(source, workload),
    sourceArtifactSha256:createHash('sha256').update(readFileSync(workload)).digest('hex')}));
} else {
  // Fixture is needed only by seed/verification, never decoded in measured workers.
  const fixture = command === 'seed' || verifyPath ? JSON.parse(readFileSync(fixturePath)) : undefined;
  const ctx = new Context();
  try {
    await ctx.plugin(Sessions); await ctx.plugin(Projection);
    await ctx.plugin(Persistence,{root,compression:'zstd'});
    await ctx.plugin(CatalogQuery); provideWorkingDirectoryFixture(ctx,'/bench'); await ctx.plugin(Subagents);
    if (command === 'seed') {
      for (const child of fixture.children) {
        const n=fixture.history.length;
        const events=[...fixture.history,{type:'session/end-seed',seq:n,time:fixture.time+n,data:{inherited:true}},
          {type:'subagent/descriptor',seq:n+1,time:fixture.time+n+1,data:{version:fixture.descriptorVersion,mode:'continuable',provider:'fork',label:child.label}}];
        const handle=await ctx.sessionPersistence.create({version:fixture.version,id:child.id,createdAt:child.createdAt,cwd:'/bench',
          parentSession:fixture.id,isSeeded:true,origin:'subagent',delegationDepth:1},{inheritedEventCount:n});
        try {await handle.append(events); await handle.flush();} finally {await handle.close();}
      }
      const handle=await ctx.sessionPersistence.create({version:fixture.version,id:fixture.id,createdAt:fixture.time,cwd:'/bench',isSeeded:false});
      try {await handle.append(fixture.catalog);await handle.flush();} finally {await handle.close();}
      console.log(JSON.stringify({seeded:true}));
    } else {
      const read=async()=>{using observation=await ctx.sessionQuery.observeSession('bench-parent');return observation.projections.values;};
      const cpuStart=process.cpuUsage(),start=performance.now();
      const first=await read(),firstDone=performance.now(),repeated=await read(),end=performance.now(),cpu=process.cpuUsage(cpuStart);
      if (first.subagentCatalog.length!==16 || repeated.subagentCatalog.length!==16) throw Error('incomplete catalog');
      const result={totalMs:end-start,firstMs:firstDone-start,repeatMs:end-firstDone,cpuUserMs:cpu.user/1000,cpuSystemMs:cpu.system/1000,
        peakRssMb:process.resourceUsage().maxRSS/1024,children:first.subagentCatalog.length};
      if (verifyPath) {
        const logs=[];
        for (const id of [fixture.id,...fixture.children.map(c=>c.id)]) {
          const handle=await ctx.sessionPersistence.open(id,'read');
          try {const {events}=await handle.read(0); logs.push({header:handle.header,inherited:handle.inheritedEventCount,eventsSha256:digest(events),count:events.length});}
          finally {await handle.close();}
        }
        writeFileSync(verifyPath,JSON.stringify({first,repeated,logs}));
      }
      console.log(JSON.stringify(result));
    }
  } finally {await ctx.fiber.dispose();}
}
