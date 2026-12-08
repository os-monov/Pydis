// Run actual pinned Zstandard frame primitives, independent of session wire schemas.
// node --experimental-transform-types tools/persistence_oracle.mjs CHECKOUT OUTPUT [PYTHON_FRAMES]
import {readFileSync, writeFileSync} from 'node:fs';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
const [root, output, pythonFrames] = process.argv.slice(2);
const revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e';
const git = (...args) => execFileSync('git', args, {cwd: root, encoding: 'utf8'}).trim();
if (git('rev-parse', 'HEAD') !== revision || git('status', '--porcelain', '--untracked-files=no'))
  throw new Error('Requires clean pinned checkout');
const base = 'packages/session/session-persistence-jsonl/src/';
const paths = ['zstd.ts', 'zstd-private-decoder.ts', 'zstd-public-decoder.ts'].map(p => base + p);
const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const hashes = Object.fromEntries(paths.map(p => [p, hash(readFileSync(resolve(root, p)))]));
const {compressZstdFrame, decompressZstdFrame, decompressZstdPrefix, scanZstdFrames} = await import(pathToFileURL(resolve(root, paths[0])));
const batches = [
  [{format: 'pydis.session', version: 2, id: 'oracle'}],
  [{type: 'turn/start', seq: 0, time: 1700000000000, data: {turn: 1, text: 'Hello 🦀\n世界'}}],
  [{type: 'turn/end', seq: 1, time: 1700000000001, data: {turn: 1}}],
];
const contents = batches.map(batch => batch.map(value => JSON.stringify(value) + '\n').join(''));
const frames = await Promise.all(contents.map(content => compressZstdFrame(content)));
for (let i = 0; i < frames.length; i++) {
  if ((await decompressZstdFrame(frames[i])).toString() !== contents[i]) throw new Error('roundtrip mismatch');
}
const combined = Buffer.concat(frames);
if (pythonFrames) {
  const bytes = readFileSync(pythonFrames);
  const scan = scanZstdFrames(bytes);
  if (scan.tornStart !== undefined) throw new Error('torn Python frames');
  const decoded = await Promise.all(scan.frames.map(({start, end}) => decompressZstdFrame(bytes.subarray(start, end))));
  if (Buffer.concat(decoded).toString() !== contents.join('')) throw new Error('Python frame mismatch');
}
const recovery = [];
// Every byte cut exercises header, payload and checksum EOF boundaries.
for (let cut = 0; cut <= combined.length; cut++) {
  const prefix = combined.subarray(0, cut);
  const scan = scanZstdFrames(prefix);
  const decoded = await Promise.all(scan.frames.map(({start, end}) => decompressZstdFrame(prefix.subarray(start, end))));
  if (scan.tornStart !== undefined && scan.frames.length) {
    try { decoded.push(await decompressZstdPrefix(prefix.subarray(scan.tornStart))); } catch {}
  }
  const text = Buffer.concat(decoded).toString();
  const complete = text.slice(0, text.lastIndexOf('\n') + 1);
  recovery.push({cut, ...scan, recordCount: complete ? complete.trimEnd().split('\n').map(line => JSON.parse(line)).length : 0});
}
const fixture = {revision, hashes, node: process.version,
  scope: 'Actual compression, decompression and frame scan; pydis record schemas, not storage-backend parity.',
  batches, frames: frames.map(frame => frame.toString('base64')),
  artifactHash: hash(combined), scan: scanZstdFrames(combined)};
writeFileSync(output, JSON.stringify(fixture, null, 2).slice(0, -2) + ',\n  "recovery": [\n'
  + recovery.map(item => '    ' + JSON.stringify(item)).join(',\n') + '\n  ]\n}\n');
