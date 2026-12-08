#!/usr/bin/env node
// Run with the pinned checkout's tsx ESM loader; imports actual TypeScript.
import { readFileSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = process.argv[2];
if (!root) throw new Error('Usage: node --import /harness/node_modules/tsx/dist/esm/index.mjs tools/disposable_oracle.mjs /harness [--check]');
const revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e';
if (execFileSync('git', ['rev-parse', 'HEAD'], {cwd: root, encoding: 'utf8'}).trim() !== revision) throw new Error('Wrong Harness revision');
if (execFileSync('git', ['status', '--porcelain', '--untracked-files=no'], {cwd: root, encoding: 'utf8'}).trim()) throw new Error('Dirty upstream source');
const { DisposableList } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/utils.ts')));
const sha = value => createHash('sha256').update(value).digest('hex');
const values = Object.fromEntries(['a','b','c','d'].map(name => [name, {name, equalPayload: 1}]));
function run(ops) {
  const list = new DisposableList(), handles = {}, iterators = {};
  return ops.map(([op, arg, handle]) => {
    switch(op) {
      case 'push': handles[handle] = list.push(values[arg]); return 'registered';
      case 'delete': return list.delete(values[arg]);
      case 'dispose': return handles[arg] ? handles[arg]() : 'absent';
      case 'iter': iterators[arg] = list[Symbol.iterator](); return 'iterator';
      case 'next': { if (!iterators[arg]) return 'absent'; const step=iterators[arg].next(); return step.done ? 'done' : step.value.name; }
      case 'clear': return list.clear().map(value => value.name);
      case 'snapshot': return [...list].map(value => value.name);
      case 'length': return list.length;
      default: throw new Error(op);
    }
  });
}
function generated(seed, steps) {
  let state=seed;
  const rand=()=>{state^=state<<13; state^=state>>>17; state^=state<<5; return state>>>0;};
  const ops=[];
  for(let i=0;i<steps;i++) {
    const op=rand()%10, value=['a','b','c','d'][rand()%4], handle='h'+rand()%5, iterator='i'+rand()%3;
    ops.push(op<2?['push',value,handle]:op===2?['delete',value]:op===3?['dispose',handle]:op===4?['iter',iterator]:op<7?['next',iterator]:op===7?['clear']:op===8?['snapshot']:['length']);
  }
  return ops;
}
const cases = [
 ['duplicate', [['push','a','old'],['push','a','new'],['delete','a'],['delete','a'],['snapshot'],['dispose','old'],['dispose','new'],['length']]],
 ['identity', [['push','a','a'],['push','b','b'],['delete','a'],['snapshot'],['delete','a'],['clear']]],
 ['reverse-clear', [['push','a','a'],['push','b','b'],['push','a','again'],['clear'],['dispose','a'],['delete','a'],['push','c','c'],['snapshot']]],
 ['live-removal-append', [['push','a','a'],['push','b','b'],['iter','i'],['next','i'],['delete','b'],['push','c','c'],['next','i'],['next','i']]],
 ['clear-live-and-exhausted', [['push','a','a'],['iter','i'],['clear'],['push','b','b'],['next','i'],['next','i'],['push','c','c'],['next','i'],['snapshot']]],
 ['empty-iterator', [['iter','i'],['push','a','a'],['next','i'],['clear'],['push','b','b'],['next','i'],['next','i']]],
 ['independent-iterators', [['push','a','a'],['push','b','b'],['iter','i'],['iter','j'],['next','i'],['delete','a'],['next','j'],['clear'],['push','c','c'],['next','i'],['next','j'],['next','j']]],
].map(([name, operations]) => ({name, operations, expected:run(operations)}));
const output = {
 provenance: {repository:'https://github.com/deepseek-ai/deepseek-harness',revision, packageVersion:'4.1.0', node:process.version, files:Object.fromEntries(['vendor/cordis/src/utils.ts','vendor/cosmokit/lib/index.js','vendor/cosmokit/package.json','pnpm-lock.yaml'].map(path=>[path,sha(readFileSync(resolve(root,path)))]))},
 cases,
 invalidKeys: [null, true, 1, 3.5, 'name'].map(value => {
   const list = new DisposableList(); let error;
   try { list.push(value); } catch(reason) { error=reason.name; }
   return {value, error, length:list.length, snapshot:[...list], deleted:list.delete(value), cleared:list.clear(), finalLength:list.length};
 }),
 generated: Array.from({length:128}, (_,i)=>{const seed=i+1,steps=96;return {seed,steps,sha256:sha(JSON.stringify(run(generated(seed,steps))))};}),
};
const target=fileURLToPath(new URL('../tests/fixtures/disposable.json',import.meta.url));
const content=JSON.stringify(output,null,2)+'\n';
if(process.argv.includes('--check')) { if(readFileSync(target,'utf8')!==content) throw new Error('DisposableList oracle drift'); }
else writeFileSync(target,content);
console.log(`Verified ${cases.length} named scenarios and ${output.generated.length} seeded scenarios (${128*96} generated operations).`);
