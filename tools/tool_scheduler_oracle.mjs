// Execute the pinned scheduler, with a controlled pipeline (not full plugin parity).
// node --experimental-vm-modules tools/tool_scheduler_oracle.mjs CHECKOUT OUTPUT
import {readFileSync, writeFileSync} from 'node:fs';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {stripTypeScriptTypes} from 'node:module';
import {SourceTextModule, SyntheticModule} from 'node:vm';
import {resolve} from 'node:path';
const [root, output] = process.argv.slice(2);
const revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e';
const git = (...args) => execFileSync('git', args, {cwd: root, encoding: 'utf8'}).trim();
if (git('rev-parse', 'HEAD') !== revision || git('status', '--porcelain', '--untracked-files=no'))
  throw new Error('Requires clean pinned checkout');
const path = 'packages/core/tools/src/batch.ts';
const source = readFileSync(resolve(root, path), 'utf8');
const code = stripTypeScriptTypes(source, {mode: 'transform'});
const hash = value => createHash('sha256').update(value).digest('hex');
const module = new SourceTextModule(code);
// Runtime imports outside scheduling are inert in these successful, unlogged cases.
const imports = {
  './executor.ts': {ToolBatchExecutionError: class extends Error {}},
  './contracts.ts': {TOOL_ABORTED_BEFORE_DISPATCH: 'TOOL_ABORTED_BEFORE_DISPATCH'},
  '@deepseek-ai/dsh-llm': {createToolResultMessage: () => {throw new Error('unexpected log')}},
  '@deepseek-ai/dsh-util-values': {assertNever: () => {throw new Error('unexpected branch')}},
};
await module.link(name => {
  const exports = imports[name];
  if (!exports) throw new Error('Unexpected import: ' + name);
  return new SyntheticModule(Object.keys(exports), function () {
    for (const [key, value] of Object.entries(exports)) this.setExport(key, value);
  });
});
await module.evaluate();
const cases = [];
for (const limit of [1, 2, 10]) {
  let active = 0, peak = 0, barrierOverlap = false, release;
  const gate = new Promise(resolve => {release = resolve});
  const starts = [], ends = [], commits = [];
  const pipeline = {
    executionMode: exec => ({kind: exec.callId === '3' ? 'exclusive' : 'parallel'}),
    prepare: async exec => ({kind: 'dispatch', exec}),
    dispatch: async exec => {
      if (exec.callId === '3' && active) barrierOverlap = true;
      active++; peak = Math.max(peak, active); starts.push(exec.callId);
      if (exec.callId === '0' && limit > 1) await gate;
      else await new Promise(resolve => setImmediate(resolve));
      ends.push(exec.callId); active--;
      if (exec.callId === '2') release();
      return {kind: 'post-result', result: {content: [{type: 'text', text: exec.callId}]}};
    },
    complete: async (exec, slot) => {commits.push(exec.callId); return slot.result},
  };
  const calls = Array.from({length: 5}, (_, i) => ({id: String(i), name: 'work', arguments: '{}'}));
  await module.namespace.executeToolBatch({calls, signal: new AbortController().signal}, pipeline, () => limit);
  cases.push({limit, starts, ends, commits, peak, barrierOverlap});
}
writeFileSync(output, JSON.stringify({revision, source: path, sourceHash: hash(source),
  artifactHash: hash(code), node: process.version,
  scope: 'Actual scheduler with controlled pipeline; runtime imports stubbed; no log, policy or cancellation parity claim.', cases}, null, 2) + '\n');
