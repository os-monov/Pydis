// Execute the pinned compiled session service; hash its reachable static imports.
import { readFileSync, writeFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { createRequire } from 'node:module'
import { resolve, relative } from 'node:path'
import { pathToFileURL, fileURLToPath } from 'node:url'

const root = process.argv[2]
if (!root) throw new Error('Expected pinned Harness checkout path')
const revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e'
const git = (...args) => execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim()
if (git('rev-parse', 'HEAD') !== revision) throw new Error('Wrong reference revision')
if (git('status', '--porcelain', '--untracked-files=no')) throw new Error('Dirty reference checkout')
const hash = path => createHash('sha256').update(readFileSync(path)).digest('hex')
const files = {}
function record(path) {
  const name = relative(root, path)
  if (name.startsWith('../')) throw new Error('Import outside pinned checkout: ' + path)
  if (files[name]) return
  files[name] = hash(path)
  const require = createRequire(path)
  for (const match of readFileSync(path, 'utf8').matchAll(/(?:from\s*|import\s*)["']([^"']+)["']/g)) {
    if (!match[1].startsWith('node:')) record(require.resolve(match[1]))
  }
}
const contextPath = resolve(root, 'vendor/cordis/lib/index.js')
const sessionPath = resolve(root, 'packages/core/session/lib/index.js')
record(contextPath)
record(sessionPath)
for (const name of ['packages/core/session/src/index.ts', 'packages/core/session/src/types.ts',
  'packages/core/session/src/surface.ts', 'pnpm-lock.yaml']) files[name] = hash(resolve(root, name))
const { Context } = await import(pathToFileURL(contextPath))
const { SessionStore } = await import(pathToFileURL(sessionPath))
const cases = []
{
  const ctx = new Context()
  await ctx.plugin(SessionStore)
  const first = ctx.sessions.create('session-1')
  const second = ctx.sessions.create()
  const input = { turn: 1, extra: [{ value: 'original' }] }
  const event = first.append('turn/start', input)
  input.extra[0].value = 'changed'
  first.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
  cases.push({ name: 'log-snapshot', expected: {
    ids: ctx.sessions.list().map(s => s.id), seqs: [first.seq, second.seq],
    events: Array.from({ length: first.seq }, (_, i) => first.eventAt(i)).map(({ type, seq, data }) => ({ type, seq, data })),
    frozen: Object.isFrozen(event.data.extra[0]),
  } })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  await ctx.plugin(SessionStore)
  const out = []
  let session
  class Consumer {
    static inject = ['sessions']
    constructor(owner) { session = owner.sessions.create('owned') }
  }
  const owner = await ctx.plugin(Consumer)
  ctx.on('session/event', (current, event) => {
    owner.dispose()
    out.push(ctx.sessions.get(current.id) === current)
  })
  ctx.on('session/event', () => { out.push('last observer') })
  ctx.on('session/disposed', () => { out.push('disposed') })
  session.append('turn/start', { turn: 1 })
  await owner.dispose()
  let rejected = false
  try { session.append('turn/end', { turn: 1, reason: { kind: 'completed' } }) } catch { rejected = true }
  cases.push({ name: 'owner-close-during-append', expected: { out, rejected, seq: session.seq, removed: !ctx.sessions.get('owned') } })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  await ctx.plugin(SessionStore)
  const out = []
  const remove = ctx.on('session/created', session => {
    out.push(ctx.sessions.get(session.id) === session)
    try { session.append('turn/start', { turn: 1 }) } catch { out.push('append rejected') }
    throw new Error('reject creation')
  })
  ctx.on('session/disposed', session => { out.push(session.id) })
  try { ctx.sessions.create('same') } catch { out.push('creation rejected') }
  out.push(ctx.sessions.get('same') === undefined)
  await remove()
  out.push(ctx.sessions.create('same').id)
  cases.push({ name: 'creation-rollback', expected: [...out] })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  await ctx.plugin(SessionStore)
  const session = ctx.sessions.create()
  const out = []
  const remove = ctx.on('internal/dispatch', (mode, name) => {
    if (name === 'session/event') throw new Error('reject dispatch')
  })
  try { session.append('turn/start', { turn: 1 }) } catch { out.push('rejected') }
  out.push(session.seq)
  await remove()
  let second
  ctx.once('session/event', () => {
    second()
    ctx.on('session/event', () => { out.push('new') })
    try { session.append('step/start', { turn: 1, step: 1 }) } catch { out.push('reentrant rejected') }
  })
  second = ctx.on('session/event', () => { out.push('second') })
  session.append('turn/start', { turn: 1 })
  session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
  cases.push({ name: 'dispatch-and-listener-snapshot', expected: out })
  await ctx.fiber.dispose()
}
const output = {
  provenance: { repository: 'https://github.com/deepseek-ai/deepseek-harness', revision,
    node: process.version, files, oracleSha256: hash(fileURLToPath(import.meta.url)) }, cases,
}
const target = new URL('../tests/fixtures/session.json', import.meta.url)
const encoded = JSON.stringify(output, null, 2) + '\n'
if (process.argv.includes('--check')) {
  if (readFileSync(target, 'utf8') !== encoded) throw new Error('Reference fixture differs')
} else writeFileSync(target, encoded)
console.log('Verified ' + cases.length + ' session traces')
