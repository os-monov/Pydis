/** Inspect the shipped SDK profile without modifying its plugins or worker sources. */
import {createRequire} from 'node:module';
import {pathToFileURL} from 'node:url';
import {mkdir,writeFile,readdir,readFile} from 'node:fs/promises';
import {join,resolve} from 'node:path';
import {createHash} from 'node:crypto';
import {signature} from './semantics.mjs';
const [sourceArg,rootArg,verifyPath,cwdArg] = process.argv.slice(2);
const source=resolve(sourceArg),root=resolve(rootArg);
const require=createRequire(join(source,'benchmarks/package.json'));
const pkg=name=>import(pathToFileURL(require.resolve(name)));
const {DeepSeekHarness}=await pkg('@deepseek-ai/dsh-sdk-client');
const built=join(source,'benchmarks/.dsh-build/agent-continuation');
const workload=join(built,(await readdir(built)).find(name=>/^workload-.*\.js$/.test(name)));
const {a:resultText,r:dimensions,t:id,i:response}=await import(pathToFileURL(workload));
const home=join(root,'home'),cwd=cwdArg?resolve(cwdArg):join(root,'workspace');
await mkdir(home,{recursive:true});await mkdir(cwd,{recursive:true});
await writeFile(join(cwd,'synthetic.txt'),resultText(0));
const patch=join(root,'profile.patch.yml');
const observer=join(root,'observer.mjs'),requestsPath=join(root,'requests.jsonl');
if(verifyPath) await writeFile(observer,`
import {appendFileSync} from 'node:fs';
import {createHash} from 'node:crypto';
import {items} from ${JSON.stringify(new URL('./semantics.mjs',import.meta.url).href)};
export const name='benchmark-request-audit';
export const inject=['llm'];
export function apply(ctx) {
  ctx.on('llm/stream',(options,next)=>{
    const values=items(options.messages);
    appendFileSync(${JSON.stringify(requestsPath)},JSON.stringify({model:options.model,system:options.system??'',
      items:createHash('sha256').update(JSON.stringify(values)).digest('hex'),count:values.length,tools:options.tools})+'\\n');
    return next();
  });
}
`);
await writeFile(patch,[
  '- id: llm-deepseek','  disabled: true','- id: sessions','  config:',
  '    root: '+JSON.stringify(join(root,'profile-sessions')),'    compression: zstd',
  '- insert:',"    - id: fs-local","      name: '@deepseek-ai/dsh-fs-local'",
  "    - id: str-replace-editor","      name: '@deepseek-ai/dsh-tool-str-replace-editor'",
  '    - id: benchmark-model','      name: '+JSON.stringify(join(built,'profile-adapter.js')),
  ...(verifyPath?['    - id: benchmark-request-audit','      name: '+JSON.stringify(observer)]:[]),'',
].join('\n'));
const harness=new DeepSeekHarness({dshBin:join(source,'apps/cli/lib/bin.js'),profile:'sdk-minimal',dshHome:home,processCwd:cwd,cwd,
  provider:'bench',model:'bench',patches:[patch],env:{PATH:process.env.PATH,HOME:home,USERPROFILE:home,DSH_AGENTS_HOME:join(home,'agents')},
  initializeTimeoutMs:15000,requestTimeoutMs:15000});
let closing;
const close=()=>closing??=harness.close();
const deadline=setTimeout(()=>void close().catch(()=>{}),40000);
const runs=[];
let requests=0,toolCalls=0;
const start=performance.now();
let report;
try {
  await harness.start(); const booted=performance.now();
  for(let turn=0;turn<dimensions.profileTurns;turn++) {
    const result=await harness.run(`Read the synthetic file ${turn}`,{sessionId:id});
    requests+=result.events.filter(e=>e.type==='assistant/message').length;
    for (const e of result.events) if(e.type==='tool/result') {
      if(e.data.message.isError || !e.data.message.content.some(b=>b.type==='text' && b.text.includes('export const synthetic = 42;'))) throw Error('tool read failed');
      toolCalls++;
    }
    if(verifyPath) runs.push(result);
  }
  const turnsDone=performance.now(); await close(); const end=performance.now();
  if(requests!==200 || toolCalls!==800) throw Error('incomplete profile workload');
  report={totalMs:end-start,bootMs:booted-start,turnsMs:turnsDone-booted,closeMs:end-turnsDone,requests,toolCalls};
} finally {clearTimeout(deadline);await close();}
if(verifyPath) {
  const {Context}=await pkg('@deepseek-ai/cordis');
  const {default:Sessions}=await pkg('@deepseek-ai/dsh-session');
  const Persistence=await pkg('@deepseek-ai/dsh-session-persistence-jsonl');
  const ctx=new Context();
  try {
    await ctx.plugin(Sessions);await ctx.plugin(Persistence,{root:join(root,'profile-sessions'),compression:'zstd'});
    const handle=await ctx.sessionPersistence.open(id,'read');
    try {
      const {events}=await handle.read(0);
      const {expandAssistantStream}=await pkg('@deepseek-ai/dsh-llm/assistant-stream');
      const digest=value=>createHash('sha256').update(JSON.stringify(value)).digest('hex');
      await writeFile(verifyPath,JSON.stringify({root,cwd,header:handle.header,events,runs,
        requests:(await readFile(requestsPath,'utf8')).trim().split('\n').map(line=>JSON.parse(line)),
        streams:events.filter(e=>e.type==='assistant/message').map(e=>digest(expandAssistantStream(e.data.stream).map(r=>signature(r.chunk)))),
        fixture:{id,dimensions,text:resultText(0),final:response(200001,0),systemPrompt:'You are a helpful software engineer assistant.',
          tools:events.find(e=>e.type==='request/header').data.header.tools}}));
    } finally {await handle.close();}
  } finally {await ctx.fiber.dispose();}
}
console.log(JSON.stringify(report));
