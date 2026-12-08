/** Compiled reference adapter. Uses production packages, never a TS runtime loader. */
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { readFileSync, writeFileSync, readdirSync } from 'node:fs';
import { join, dirname, relative } from 'node:path';
import { createHash } from 'node:crypto';
import { scheduler } from 'node:timers/promises';

const [source, command, fixturePath, root, scenario, verifyPath] = process.argv.slice(2);
const require = createRequire(join(source, 'benchmarks/package.json'));
const entries = {};
async function pkg(name) {
  const entry = require.resolve(name);
  if (!entry.includes('/lib/') || !entry.endsWith('.js')) throw Error(`Not compiled: ${entry}`);
  entries[name] = relative(source, entry);
  return import(pathToFileURL(entry));
}
const { Context } = await pkg('@deepseek-ai/cordis');
const { default: AgentLoop } = await pkg('@deepseek-ai/dsh-agent-loop');
const { mountAgentLoopTestDependencies } = await pkg('@deepseek-ai/dsh-agent-loop-testkit');
const { LlmAdapter, createUserMessage } = await pkg('@deepseek-ai/dsh-llm');
const { SESSION_FORMAT_VERSION } = await pkg('@deepseek-ai/dsh-session');
const { expandAssistantStream } = await pkg('@deepseek-ai/dsh-llm/assistant-stream');
const Persistence = await pkg('@deepseek-ai/dsh-session-persistence-jsonl');
const { defineContentToolFixture } = await pkg('@deepseek-ai/dsh-tool-testkit');
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');

import {items, signature} from './semantics.mjs';

if (command === 'fixture') {
  const directory = join(source, 'benchmarks/.dsh-build/agent-continuation');
  const workload = join(directory, readdirSync(directory).find(name => /^workload-.*\.js$/.test(name)));
  // Export aliases are checked against the pinned source dimensions.
  const { r: dimensions, o: history, i: response, a: resultText, n: time, t: id } = await import(pathToFileURL(workload));
  if (dimensions.historyTurns !== 800 || dimensions.toolsPerLiveTurn !== 8) throw Error('Unexpected workload artifact');
  const fixture = { systemPrompt: 'You are an AI agent powered by DeepSeek Harness.', dimensions, time, id, history: history(dimensions.historyTurns), scenarios: {} };
  for (const name of ['request-history', 'tool-continuation']) {
    const toolHeavy = name === 'tool-continuation';
    const replies = Array.from({length:40}, (_, index) => response(100000 + index, toolHeavy && index % 2 === 0 ? 8 : 0));
    const results = Object.fromEntries(replies.flatMap(reply => reply.content.filter(b => b.type === 'tool-call').map(b => {
      const ordinal = JSON.parse(b.arguments).ordinal;
      return [ordinal, resultText(ordinal)];
    })));
    fixture.scenarios[name] = { replies, results, prompts: Array.from({length:toolHeavy ? 20 : 40}, (_, i) => `Continue synthetic task ${i}`) };
  }
  fixture.streams = Object.fromEntries(fixture.history.filter(e => e.type === "assistant/message").map(e => [e.seq, expandAssistantStream(e.data.stream)]));
  const historyEvents = fixture.history.length;
  const historyPath = join(dirname(fixturePath), 'history.json');
  writeFileSync(historyPath, JSON.stringify({history:fixture.history, streams:fixture.streams}));
  delete fixture.history; delete fixture.streams;
  writeFileSync(fixturePath, JSON.stringify(fixture));
  console.log(JSON.stringify({ sha256: createHash('sha256').update(readFileSync(fixturePath)).digest('hex'), historyEvents, historySha256:createHash('sha256').update(readFileSync(historyPath)).digest('hex'),
    sourceArtifact:relative(source, workload), sourceArtifactSha256:createHash('sha256').update(readFileSync(workload)).digest('hex'), entries }));
} else {
  const fixture = JSON.parse(readFileSync(fixturePath));
  const ctx = new Context();
  let handle;
  try {
    await mountAgentLoopTestDependencies(ctx);
    await ctx.plugin(Persistence, {root, compression:'zstd'});
    if (command === 'seed') {
      const {history} = JSON.parse(readFileSync(join(dirname(fixturePath), 'history.json')));
      const storage = await ctx.sessionPersistence.create({version:SESSION_FORMAT_VERSION,id:fixture.id,createdAt:fixture.time,cwd:'/bench',isSeeded:false}, {});
      try { await storage.append(history); await storage.flush(); }
      finally { await storage.close(); }
      console.log(JSON.stringify({seeded:true}));
    } else {
      const script = fixture.scenarios[scenario];
      delete fixture.history; delete fixture.streams;
      const requests = [];
      const calls = [];
      class Adapter extends LlmAdapter {
        count = 0;
        resolveModel(provider, model) { return Promise.resolve({provider,id:model,name:model}); }
        async *stream(options) {
          if (verifyPath) requests.push({model:options.model, system:options.system ?? '', items:digest(items(options.messages)), count:items(options.messages).length,
            tools:options.tools});
          const reply = script.replies[this.count++];
          if (!reply) throw Error('Unexpected model request');
          yield* reply.chunks;
        }
      }
      const adapter = new Adapter();
      await ctx.plugin(AgentLoop, {agents:[]});
      ctx.effect(() => ctx.llm.registerAdapter(['bench'], adapter));
      ctx.effect(() => ctx.tools.register(defineContentToolFixture({name:'bench_tool',description:'Read a bounded synthetic module.',
        parameters:{ordinal:{type:'number',required:true}}, isConcurrencySafe:() => true,
        execute(args) { calls.push(args.ordinal); return Promise.resolve([{type:'text',text:script.results[args.ordinal]}]); },
      })));
      const resume = () => ctx.agents.resume({resumeSessionId:fixture.id,agentOptions:{provider:'bench',model:'bench'}});
      if (scenario === 'request-history') handle = await resume();
      globalThis.gc(); await scheduler.yield(); globalThis.gc();
      const cpuStart = process.cpuUsage(), start = performance.now();
      if (!handle) handle = await resume();
      const resumed = performance.now();
      for (const prompt of command === 'inspect' ? [] : script.prompts) {
        handle.agent.followup(createUserMessage({content:[{type:'text',text:prompt}],source:{kind:'user'}}));
        await handle.agent.whenIdle();
      }
      const turnsDone = performance.now();
      await ctx.sessions.flush(handle.agent.session);
      const end = performance.now(), cpu = process.cpuUsage(cpuStart);
      if (command !== 'inspect' && (adapter.count !== 40 || calls.length !== Object.keys(script.results).length)) throw Error('Incomplete workload');
      const events = handle.agent.session.snapshotEvents();
      if (verifyPath) writeFileSync(verifyPath, JSON.stringify({requests,calls,events, entries,
        streams: events.filter(e => e.type === 'assistant/message').map(e => digest(expandAssistantStream(e.data.stream).map(r => signature(r.chunk))))}));
      console.log(JSON.stringify({totalMs:end-start,resumeMs:resumed-start,turnsMs:turnsDone-resumed,flushMs:end-turnsDone,
        cpuUserMs:cpu.user/1000,cpuSystemMs:cpu.system/1000,peakRssMb:process.resourceUsage().maxRSS/1024,
        requests:adapter.count,toolCalls:calls.length,events:handle.agent.session.seq}));
    }
  } finally { await handle?.dispose(); await ctx.fiber.dispose(); }
}
