// Execute the pinned production catalog, identity and timing folds, not copies.
import {createRequire} from 'node:module';
import {readFileSync, writeFileSync} from 'node:fs';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {resolve} from 'node:path';

const [rootArg, output] = process.argv.slice(2);
if (!rootArg || !output) throw Error('usage: node tools/subagent_oracle.mjs CHECKOUT OUTPUT');
const root = resolve(rootArg), revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e';
const git = (...args) => execFileSync('git', args, {cwd:root, encoding:'utf8'}).trim();
if (git('rev-parse','HEAD') !== revision || git('status','--porcelain','--untracked-files=no'))
  throw Error('Requires clean pinned checkout');
const require = createRequire(resolve(root, 'package.json'));
const tsx = createRequire(require.resolve('tsx'));
const result = await tsx('esbuild').build({
  absWorkingDir:root, stdin:{contents:`export {subagentCatalogProjectionDefinition as catalog} from './packages/subagent/subagent/src/catalog.ts';
export {subagentIdentityProjectionDefinition as identity, subagentTimingProjectionDefinition as timing} from './packages/subagent/subagent/src/projection.ts';`,
    resolveDir:root, sourcefile:'subagent-oracle-entry.ts'},
  bundle:true, platform:'node', format:'cjs', target:'node22', packages:'external', write:false, metafile:true,
  plugins:[{name:'runtime-packages',setup(build) {
    build.onResolve({filter:/^(@|[a-z])/}, args=>({
      path:createRequire(resolve(args.resolveDir,'package.json')).resolve(args.path),external:true,
    }));
  }}],
});
const module = {exports:{}};
new Function('require','module','exports',Buffer.from(result.outputFiles[0].contents).toString())(require,module,module.exports);
const {catalog,identity,timing} = module.exports;
const descriptor = (label='child', version=3) => ({version,mode:'continuable',provider:'fork',label});
const row = (index, version=0, mode='continuable') => ({version,childId:`child-${index}`,childCreatedAt:100+index,mode,
  label:`Child ${index}`,...version===3?{name:`child-${index}`}:{}});
const cases = [
  {name:'empty',events:[]},
  {name:'sixteen-children',events:Array.from({length:16},(_,i)=>['subagent/catalog',row(i)])},
  {name:'catalog-versions',events:[[0,'one-shot'],[1,'unknown'],[2,'external'],[3,'continuable'],[3,'external']].map(([v,m],i)=>['subagent/catalog',row(i,v,m)])},
  {name:'inherited-catalog',inherited:1,events:[['subagent/catalog',row(0)],['session/end-seed',{inherited:true}],['subagent/catalog',row(1)]]},
  {name:'identity-reset',events:[['subagent/descriptor',descriptor('ancestor')],['subagent/descriptor',descriptor('child')],['subagent/descriptor',{version:99}],['subagent/descriptor',{version:3,mode:'one-shot',provider:'fork'}]]},
  {name:'malformed-identity-reset',events:[['subagent/descriptor',descriptor()],['subagent/descriptor',{version:3,mode:'continuable',provider:'fork'}]]},
  {name:'timing-reset-and-completion',events:[['turn/start',{}],['turn/end',{reason:{kind:'completed'}}],['subagent/descriptor',descriptor('ancestor')],['turn/start',{}],['turn/end',{reason:{kind:'completed'}}],['subagent/descriptor',descriptor('child')],['turn/start',{}],['step/start',{}],['turn/end',{reason:{kind:'cancelled'}}],['turn/start',{}],['turn/end',{reason:{kind:'completed'}}]]},
  {name:'descriptor-during-turn',events:[['turn/start',{}],['subagent/descriptor',descriptor()],['step/start',{}],['turn/end',{reason:{kind:'completed'}}]]},
  {name:'clock-regression',events:[['subagent/descriptor',descriptor(),100],['turn/start',{},200],['turn/end',{reason:{kind:'completed'}},150]]},
  {name:'bad-catalog-name',events:[['subagent/catalog',{...row(0,3),name:'lead'}]]},
];
const plain = value => JSON.parse(JSON.stringify(value));
for (const c of cases) {
  c.inherited ??= 0;
  c.events = c.events.map(([type,data,time],seq)=>({type,data,seq,time:time??100+seq*10}));
  let catalogState=catalog.init({},c.inherited), identityState=identity.init(), timingState=timing.init(), invalid=false;
  c.snapshots=[];
  for (const event of c.events) {
    try {catalogState=catalog.apply(catalogState,event);} catch {invalid=true;}
    identityState=identity.apply(identityState,event);
    timingState=timing.apply(timingState,event);
    c.snapshots.push(plain({catalog:invalid?null:catalog.wire.view(catalogState),catalogError:invalid,
      identity:identity.wire.view(identityState),timing:timing.wire.view(timingState)}));
  }
}
const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const hashes = Object.fromEntries(Object.keys(result.metafile.inputs).filter(p=>p!=='subagent-oracle-entry.ts')
  .map(p=>[p,sha(readFileSync(resolve(root,p)))]));
for (const item of Object.values(result.metafile.outputs).flatMap(output=>output.imports)) {
  if (item.external && !item.path.startsWith('node:')) {
    const path = require.resolve(item.path);
    hashes[path.replace(root+'/', '')] = sha(readFileSync(path));
  }
}
writeFileSync(output, JSON.stringify({revision,node:process.version,hashes,
  artifactSha256:sha(result.outputFiles[0].contents),scope:'Pinned production projection folds only; not subagent execution or full persistence parity.',cases},null,2)+'\n');
console.log(JSON.stringify({cases:cases.length,inputs:Object.keys(hashes).length,artifactSha256:sha(result.outputFiles[0].contents)}));
