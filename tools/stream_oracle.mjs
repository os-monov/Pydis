// Execute the pinned benchmark artifact; preserve source/artifact hashes with the fixture.
import { readFileSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { execFileSync } from 'node:child_process';
const [upstream, destination] = process.argv.slice(2);
if (!upstream || !destination) throw new Error('usage: node tools/stream_oracle.mjs UPSTREAM OUTPUT');
const revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e';
if (execFileSync('git', ['rev-parse', 'HEAD'], {cwd: upstream, encoding: 'utf8'}).trim() !== revision
    || execFileSync('git', ['status', '--porcelain', '--untracked-files=no'], {cwd: upstream, encoding: 'utf8'}).trim()) {
  throw new Error('oracle requires the clean pinned upstream revision');
}
const artifact = 'benchmarks/.dsh-build/agent-continuation/workload-B27BjbXQ.js';
const paths = [artifact, 'benchmarks/agent-continuation/workload.ts',
  'packages/llm/llm/src/assistant-stream.ts', 'packages/llm/llm/src/assembler.ts'];
const hashes = Object.fromEntries(paths.map(path => [path, createHash('sha256').update(readFileSync(resolve(upstream, path))).digest('hex')]));
const {o: history, i: response} = await import(pathToFileURL(resolve(upstream, artifact)).href);
const fixture = {revision, hashes, cases: history(1).filter(e => e.type === 'assistant/message').map(event => ({
  time0: 1700000000000 + 1000 + event.data.step * 100,
  chunks: response(2 + event.data.step, event.data.step === 1 ? 4 : 0).chunks,
  stream: event.data.stream,
  content: event.data.message.content,
}))};
writeFileSync(destination, JSON.stringify(fixture, null, 2) + '\n');
