// Run with the pinned checkout's tsx loader; see docs/fiber.md.
import { readFileSync, writeFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { resolve } from 'node:path'
import { pathToFileURL, fileURLToPath } from 'node:url'

const root = process.argv[2]
if (!root) throw new Error('Expected pinned Harness checkout path')
const revision = '2e39e70496aa02986ca6a820c5d497e816b69d7e'
const git = (...args) => execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim()
if (git('rev-parse', 'HEAD') !== revision) throw new Error('Wrong reference revision')
if (git('status', '--porcelain', '--untracked-files=no')) throw new Error('Dirty reference checkout')
const hash = path => createHash('sha256').update(readFileSync(path)).digest('hex')
const { Context } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/context.ts')))
const metadata = entries => entries.map(e => e.label +
  (e.children.length ? '(' + metadata(e.children) + ')' : '')).join(',')
const cases = []
for (const name of ['nested', 'rollback', 'cleanup-failure', 'generator-return', 'rollback-failure', 'visibility']) {
  const ctx = new Context()
  const out = []
  const fail = message => { throw new Error(message) }
  function* setup() {
    if (name === 'nested') {
      out.push('setup')
      yield () => { out.push('first') }
      yield ctx.effect(() => () => { out.push('child') }, 'child')
      yield () => { out.push('last') }
    } else if (name === 'rollback') {
      yield () => { out.push('rollback') }
      fail('setup failed')
    } else if (name === 'cleanup-failure') {
      yield () => { out.push('first') }
      yield () => { out.push('bad'); fail('cleanup failed') }
      yield () => { out.push('last') }
    } else if (name === 'generator-return') {
      yield () => { out.push('yielded') }
      return () => { out.push('returned') }
    } else if (name === 'rollback-failure') {
      yield () => fail('rollback failed')
      fail('setup failed')
    } else {
      out.push(metadata(ctx.fiber.getEffects()))
      yield () => { out.push('cleanup') }
    }
  }
  try {
    const dispose = ctx.effect(setup, 'outer')
    if (name === 'nested') out.push(metadata(ctx.fiber.getEffects()))
    dispose()
    dispose()
  } catch (error) {
    out.push(error.message)
  }
  out.push('remaining:' + ctx.fiber.getEffects().length)
  cases.push({ name, expected: out })
  await ctx.fiber.dispose()
}
const gate = () => Promise.withResolvers()
async function asyncCase(name, run) {
  const ctx = new Context()
  const out = []
  await run(ctx, out)
  cases.push({ name, expected: out })
  await ctx.fiber.dispose()
}
await asyncCase('pending-disposal', async (ctx, out) => {
  const ready = gate()
  const effect = ctx.effect(async () => {
    await ready.promise
    out.push('ready')
    return () => { out.push('cleanup') }
  })
  const pending = effect()
  await effect()
  out.push('remaining:' + ctx.fiber.getEffects().length)
  ready.resolve()
  await pending
  out.push('remaining:' + ctx.fiber.getEffects().length)
})
await asyncCase('readiness', async (ctx, out) => {
  const effect = ctx.effect(async () => () => { out.push('cleanup') })
  const dispose = await effect
  out.push('ready')
  await dispose()
  await effect()
  out.push('remaining:' + ctx.fiber.getEffects().length)
})
await asyncCase('sequential-cleanup', async (ctx, out) => {
  const ready = gate()
  const effect = ctx.effect(() => [
    () => { out.push('first') },
    () => { out.push('start'); return ready.promise.then(() => { out.push('end') }) },
    () => { out.push('last') },
  ])
  const pending = effect()
  out.push('called')
  ready.resolve()
  await pending
  out.push('remaining:' + ctx.fiber.getEffects().length)
})
await asyncCase('pending-setup-failure', async (ctx, out) => {
  const ready = gate()
  const effect = ctx.effect(async () => {
    await ready.promise
    throw new Error('setup failed')
  })
  const pending = effect()
  ready.resolve()
  try { await effect } catch (error) { out.push('ready:' + error.message) }
  try { await pending } catch (error) { out.push('dispose:' + error.message) }
  out.push('remaining:' + ctx.fiber.getEffects().length)
})
await asyncCase('async-cleanup-failure', async (ctx, out) => {
  const effect = ctx.effect(() => [
    () => { out.push('skipped') },
    async () => { throw new Error('cleanup failed') },
  ])
  try { await effect() } catch (error) { out.push(error.message) }
  await effect()
  out.push('remaining:' + ctx.fiber.getEffects().length)
})
await asyncCase('owner-join', async (ctx, out) => {
  const ready = gate()
  const started = gate()
  const child = ctx.effect(() => async () => {
    out.push('start')
    started.resolve()
    await ready.promise
    out.push('end')
  })
  child()
  const pending = ctx.fiber.dispose().then(() => { out.push('owner-done') })
  await started.promise
  out.push('waiting')
  ready.resolve()
  await pending
})
await asyncCase('owner-error-isolation', async (ctx, out) => {
  ctx.logger.error = error => { out.push('logged:' + error.message) }
  ctx.effect(() => () => { out.push('sibling') })
  ctx.effect(() => () => { out.push('bad'); throw new Error('broken') })
  await ctx.fiber.dispose()
  out.push('done')
})
for (const name of ['context-shared', 'context-override', 'context-inherited']) {
  const ctx = new Context()
  const other = new Context()
  const original = ctx.fiber
  const child = name === 'context-override' ? ctx.extend({ fiber: other.fiber }) : ctx.extend()
  const grandchild = child.extend()
  if (name === 'context-inherited') ctx.fiber = other.fiber
  const out = [
    child !== ctx,
    grandchild[Context.root] === ctx,
    child.fiber === ctx.fiber,
    grandchild.fiber === child.fiber,
    ctx.fiber === original,
  ]
  const dispose = grandchild.effect(() => {
    out.push('setup')
    return () => { out.push('cleanup') }
  }, 'watcher')
  out.push(metadata(original.getEffects()), metadata(other.fiber.getEffects()))
  dispose()
  out.push(metadata(original.getEffects()), metadata(other.fiber.getEffects()))
  cases.push({ name, expected: out })
  await original.dispose()
  await other.fiber.dispose()
}
for (const name of ['service-shared', 'service-independent']) {
  const ctx = new Context()
  const other = new Context()
  const provider = name === 'service-shared' ? ctx.extend() : ctx.extend({ fiber: other.fiber })
  const reader = ctx.extend()
  const value = { read: () => 'contents' }
  const out = [ctx.get('storage') === undefined]
  const dispose = provider.provide('storage', value)
  out.push(reader.storage === value, reader.get('storage') === value, reader.storage.read())
  try { ctx.provide('storage', {}) } catch { out.push('duplicate') }
  out.push(reader.storage === value)
  await dispose()
  out.push(reader.get('storage') === undefined)
  const replacement = ctx.provide('storage', 'replacement')
  await dispose()
  out.push(reader.get('storage'))
  await replacement()
  out.push(ctx.get('storage') === undefined)
  cases.push({ name, expected: out })
  await ctx.fiber.dispose()
  await other.fiber.dispose()
}
for (const name of ['update-owner', 'update-live-provider']) {
  const ctx = new Context()
  const other = new Context()
  const provider = ctx.extend()
  const reader = ctx.extend()
  const out = []
  try { ctx.set('storage', 0) } catch { out.push('missing') }
  const dispose = provider.provide('storage', 1)
  out.push(reader.set('storage', 2), provider.storage)
  reader.storage = 3
  out.push(provider.storage)
  const foreign = ctx.extend({ fiber: other.fiber })
  try { foreign.set('storage', 4) } catch { out.push('foreign') }
  try { foreign.storage = 4 } catch { out.push('foreign-attribute') }
  out.push(reader.storage)
  if (name === 'update-live-provider') {
    provider.fiber = other.fiber
    try { reader.set('storage', 5) } catch { out.push('old-owner') }
    out.push(foreign.set('storage', 6), reader.storage)
  }
  await dispose()
  try { provider.set('storage', 7) } catch { out.push('removed') }
  cases.push({ name, expected: out })
  await ctx.fiber.dispose()
  await other.fiber.dispose()
}
{
  const ctx = new Context()
  const isolated = ctx.isolate('storage')
  const child = isolated.extend()
  const disk = ctx.provide('storage', 'disk')
  const clock = ctx.provide('clock', 'clock')
  const out = [isolated !== ctx, isolated.fiber === ctx.fiber,
    isolated[Context.root] === ctx, isolated.get('storage') === undefined, child.clock]
  try { isolated.storage = 'bad' } catch { out.push('missing') }
  const memory = isolated.provide('storage', 'memory')
  out.push(ctx.storage, child.storage, child.set('storage', 'updated'), isolated.storage, ctx.storage)
  const nested = child.isolate('storage')
  out.push(nested.get('storage') === undefined, nested.clock)
  await memory()
  out.push(child.get('storage') === undefined, ctx.storage)
  const replacement = isolated.provide('storage', 'replacement')
  await memory()
  out.push(child.storage)
  await replacement(); await disk(); await clock()
  cases.push({ name: 'isolation-basic', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const label = Symbol('shared')
  const a = ctx.isolate('storage', label)
  const b = ctx.isolate('storage', label)
  const fresh = ctx.isolate('storage')
  const dispose = a.provide('storage', 'shared')
  const out = [b.storage, fresh.get('storage') === undefined, ctx.get('storage') === undefined]
  try { b.provide('storage', 'duplicate') } catch { out.push('duplicate') }
  b.storage = 'updated'
  out.push(a.storage)
  const nested = a.isolate('storage', label)
  out.push(nested.storage)
  const alias = ctx.isolate('alias', label)
  out.push(alias.get('alias'))
  const other = new Context()
  const separate = other.isolate('storage', label)
  out.push(separate.get('storage') === undefined)
  const otherDispose = separate.provide('storage', 'other-root')
  await dispose()
  out.push(b.get('storage') === undefined, separate.storage)
  await otherDispose()
  cases.push({ name: 'isolation-labels', expected: out })
  await ctx.fiber.dispose(); await other.fiber.dispose()
}
{
  const ctx = new Context()
  const owner = new Context()
  const disk = ctx.provide('storage', 'disk')
  const isolated = ctx.extend({ fiber: owner.fiber }).isolate('storage')
  const memory = isolated.provide('storage', 'memory')
  const foreign = isolated.extend({ fiber: ctx.fiber })
  const out = []
  try { foreign.set('storage', 'bad') } catch { out.push('foreign') }
  out.push(ctx.storage, foreign.storage)
  await memory()
  out.push(isolated.get('storage') === undefined, ctx.storage)
  await disk()
  cases.push({ name: 'isolation-ownership', expected: out })
  await ctx.fiber.dispose(); await owner.fiber.dispose()
}
{
  const ctx = new Context()
  ctx.provide('storage', { name: 'disk', read() { return this.name } })
  const isolated = ctx.isolate('storage')
  isolated.provide('storage', { name: 'memory', read() { return this.name } })
  const read = ctx.accessor('read', { get() { return this.storage.read.bind(this.storage) } })
  const value = ctx.accessor('storage_value', {
    get() { return this.storage.name },
    set(value) { this.storage.name = value; return true },
  })
  const out = [ctx.read(), isolated.read(), ctx.get('read') === undefined]
  isolated.storage_value = 'updated'
  out.push(ctx.storage_value, isolated.storage_value, isolated.read())
  ctx.set('storage', { name: 'replacement', read() { return this.name } })
  out.push(ctx.read(), isolated.read())
  await read()
  out.push(ctx.read === undefined, isolated.read === undefined)
  await value()
  cases.push({ name: 'accessor-forwarding', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  const readonly = ctx.accessor('computed', { get() { return 42 } })
  try { ctx.computed = 1 } catch { out.push('readonly') }
  try { ctx.accessor('computed', { get() { return 0 } }) } catch { out.push('duplicate') }
  try { ctx.provide('computed', 0) } catch { out.push('accessor-conflict') }
  out.push(ctx.computed)
  const reject = ctx.accessor('rejected', { get() { return 0 }, set() { return false } })
  try { ctx.rejected = 1 } catch { out.push('rejected') }
  await readonly()
  const replacement = ctx.provide('computed', 7)
  await readonly()
  out.push(ctx.computed)
  await replacement()
  try { ctx.accessor('computed', { get() { return 0 } }) } catch { out.push('service-conflict') }
  await reject()
  cases.push({ name: 'accessor-declarations', expected: out })
  await ctx.fiber.dispose()
}
for (const name of ['events-mutation', 'events-once', 'events-failure', 'events-reentrant']) {
  const ctx = new Context()
  const out = []
  if (name === 'events-mutation') {
    let added = false
    let remove
    ctx.on('sample', () => {
      out.push('first')
      remove()
      if (!added) { added = true; ctx.on('sample', () => out.push('new')) }
    })
    remove = ctx.on('sample', () => out.push('removed'))
    ctx.on('sample', () => out.push('prepend'), { prepend: true })
    ctx.emit('sample'); out.push('again'); ctx.emit('sample')
  } else if (name === 'events-once') {
    ctx.once('sample', value => { out.push(value); ctx.emit('sample', 'nested') })
    ctx.on('sample', value => out.push('regular:' + value))
    ctx.emit('sample', 'outer'); ctx.emit('sample', 'again')
  } else if (name === 'events-failure') {
    ctx.once('sample', () => { out.push('bad'); throw new Error('failed') })
    ctx.on('sample', () => out.push('later'))
    try { ctx.emit('sample') } catch { out.push('error') }
    ctx.emit('sample')
  } else {
    let nested = false
    ctx.on('sample', () => { if (!nested) { nested = true; ctx.emit('sample') } })
    ctx.once('sample', () => out.push('once'))
    ctx.emit('sample'); ctx.emit('sample')
  }
  cases.push({ name, expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  ctx.provide('counter', { value: 1, read() { return this.value } })
  const isolated = ctx.isolate('counter')
  const local = isolated.provide('counter', { value: 10, read() { return this.value } })
  const dispose = ctx.mixin('counter', { read: 'read_count', value: 'count' })
  const out = [ctx.read_count(), isolated.read_count()]
  isolated.count = 20
  out.push(ctx.count, isolated.count, isolated.read_count())
  ctx.set('counter', { value: 2, read() { return this.value } })
  out.push(ctx.read_count())
  try { ctx.mixin('counter', { read: 'rolled_back', value: 'count' }) } catch { out.push('conflict') }
  out.push(ctx.rolled_back === undefined, ctx.count)
  await local()
  out.push(isolated.read_count === undefined)
  await dispose()
  out.push(ctx.read_count === undefined, isolated.count === undefined)
  cases.push({ name: 'mixin-forwarding', expected: out })
  await ctx.fiber.dispose()
}
{
  const { EventsService } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/events.ts')))
  const ctx = new Context()
  ctx.provide('bus', new EventsService(ctx))
  ctx.mixin('bus', { on: 'subscribe', emit: 'publish' })
  const isolated = ctx.isolate('bus')
  isolated.provide('bus', new EventsService(isolated))
  const out = []
  const rootListener = ctx.subscribe('sample', () => out.push('root'))
  const local = isolated.subscribe('sample', () => out.push('local'))
  ctx.publish('sample'); isolated.publish('sample')
  await local()
  isolated.publish('sample'); ctx.publish('sample')
  await rootListener()
  cases.push({ name: 'events-isolation', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  for (const value of [0, '', false, null, 'handled']) {
    const first = ctx.on('query', () => { out.push('first'); return false })
    const second = ctx.on('query', () => { out.push('second'); return value })
    const third = ctx.on('query', () => { out.push('third'); return 'fallback' })
    out.push(ctx.bail('query'))
    await first(); await second(); await third()
  }
  cases.push({ name: 'dispatch-bail', expected: out })
  await ctx.fiber.dispose()
}
await asyncCase('dispatch-serial', async (ctx, out) => {
  ctx.on('query', async value => { out.push('start:' + value); await Promise.resolve(); out.push('end'); return false })
  ctx.on('query', () => { out.push('handled'); return 0 })
  ctx.on('query', () => out.push('skipped'))
  out.push(await ctx.serial('query', 'request'))
})
await asyncCase('dispatch-parallel', async (ctx, out) => {
  const release = gate()
  ctx.on('query', async () => { out.push('first'); await release.promise; out.push('first-end'); throw new Error('first-error') })
  ctx.on('query', () => { out.push('second'); throw new Error('second-error') })
  ctx.on('query', () => { out.push('third'); release.resolve() })
  try { await ctx.parallel('query') } catch (error) { out.push(...error.errors.map(e => e.message)) }
})
{
  const ctx = new Context()
  const out = []
  const first = ctx.on('wrap', (value, next) => { out.push('outer:' + value); const result = next(); out.push('outer-end'); return result + 1 })
  const second = ctx.on('wrap', (value, next) => { out.push('inner:' + value); return next() * 2 })
  out.push(ctx.waterfall('wrap', 'data', () => { out.push('final'); return 3 }))
  await first(); await second()
  const veto = ctx.on('wrap', () => { out.push('veto'); return 'stop' })
  out.push(ctx.waterfall('wrap', () => { out.push('skipped') }))
  await veto()
  ctx.on('wrap', next => { next(); return next() })
  try { ctx.waterfall('wrap', () => out.push('one-final')) } catch (error) { out.push(error.message) }
  cases.push({ name: 'dispatch-waterfall', expected: out })
  await ctx.fiber.dispose()
}
await asyncCase('dispatch-waterfall-async', async (ctx, out) => {
  ctx.on('wrap', async (value, next) => { out.push('before:' + value); const result = await next(); out.push('after'); return result + 1 })
  out.push(await ctx.waterfall('wrap', 'data', async () => { out.push('final'); return 4 }))
})
{
  const ctx = new Context()
  const child = ctx.extend()
  const target = { [Context.filter]: owner => owner === child }
  const out = []
  ctx.on('sample', () => { out.push('root') })
  child.on('sample', () => { out.push('child') })
  for (const mode of ['emit', 'bail', 'serial', 'parallel']) {
    out.push(mode)
    await ctx[mode](target, 'sample')
  }
  child.on('wrap', next => { out.push('child-wrap'); return next() })
  ctx.on('wrap', next => { out.push('root-wrap'); return next() })
  ctx.waterfall(target, 'wrap', () => { out.push('final') })
  cases.push({ name: 'targeting-modes', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  ctx.on('sample', () => out.push('first'))
  const remove = ctx.on('sample', () => out.push('removed'))
  ctx.on('sample', () => out.push('last'))
  let filtered = false
  const target = { [Context.filter]: () => {
    if (!filtered) { filtered = true; remove(); ctx.on('sample', () => out.push('new')) }
    return true
  } }
  ctx.emit(target, 'sample')
  cases.push({ name: 'targeting-filter-mutation', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  const target = { [Context.filter]: () => false }
  ctx.on('sample', () => { out.push('filtered') })
  ctx.on('sample', () => { out.push('audit') }, { global: true })
  for (const mode of ['emit', 'bail', 'serial', 'parallel']) {
    out.push(mode)
    await ctx[mode](target, 'sample')
  }
  ctx.on('wrap', next => { out.push('filtered-wrap'); return next() })
  ctx.on('wrap', next => { out.push('audit-wrap'); return next() }, { global: true })
  ctx.waterfall(target, 'wrap', () => { out.push('final') })
  ctx.once('once', () => { out.push('once') }, { global: true })
  ctx.emit(target, 'once')
  ctx.emit(target, 'once')
  cases.push({ name: 'unfiltered-modes', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  let added = false
  ctx.on('internal/dispatch', (mode, name, args, target) => {
    out.push('observe:' + mode + ':' + name)
    args[0] += '-changed'
    if (!added) { added = true; ctx.on('sample', value => out.push('late:' + value)) }
  })
  ctx.on('sample', value => out.push('first:' + value))
  ctx.emit('sample', 'value')
  ctx.on('internal/custom', () => out.push('internal'))
  ctx.emit('internal/custom')
  cases.push({ name: 'interception-observer', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  let captured
  ctx.on('internal/listener', function (name, callback, options) {
    if (name === 'special') {
      out.push(this.fiber === ctx.fiber)
      captured = callback
      return this.effect(() => () => out.push('released'))
    }
    if (name === 'ordinary') options.prepend = true
  })
  const ordinary = ctx.on('ordinary', () => out.push('one'))
  ctx.on('ordinary', () => out.push('two'))
  ctx.emit('ordinary')
  const special = ctx.once('special', value => out.push(value))
  ctx.emit('special', 'not-registered')
  captured('manual')
  await special()
  cases.push({ name: 'interception-listener', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  class Storage {
    constructor(owner) {
      out.push(owner !== ctx, owner.fiber !== ctx.fiber)
      owner.provide('storage', 'disk')
      owner.on('message', () => { out.push('message') })
      owner.effect(() => () => { out.push('closed') })
    }
  }
  const fiber = await ctx.plugin(Storage)
  out.push(ctx.storage, ctx.registry.has(Storage))
  ctx.emit('message')
  await fiber.dispose()
  ctx.emit('message')
  out.push(ctx.get('storage') ?? null, ctx.registry.has(Storage))
  class Empty { constructor(owner) {} }
  const first = await ctx.plugin(Empty)
  const second = await ctx.plugin(Empty)
  out.push(first.runtime === second.runtime, first !== second, ctx.registry.get(Empty).fibers.length)
  await first.dispose()
  out.push(ctx.registry.get(Empty).fibers.length)
  await second.dispose()
  out.push(ctx.registry.has(Empty))
  cases.push({ name: 'registry-class-lifetime', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  class Plugin {
    static Config = { '~standard': {
      version: 1, vendor: 'pydis-tests',
      validate(values) {
        out.push('validate')
        return { value: { path: values?.path ?? './data' } }
      },
    } }
    constructor(owner, settings) {
      out.push('construct:' + settings.path)
      owner.effect(() => () => { out.push('close:' + settings.path) })
    }
  }
  const first = await ctx.plugin(Plugin, { path: 'custom' })
  const second = await ctx.plugin(Plugin)
  out.push(first.runtime === second.runtime)
  await second.dispose()
  await first.dispose()
  cases.push({ name: 'registry-settings', expected: out })
  await ctx.fiber.dispose()
}
{
  const { Service } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/service.ts')))
  for (const closing of [false, true]) {
    const ctx = new Context()
    const out = []
    let entered, release
    const started = new Promise(resolve => entered = resolve)
    const gate = new Promise(resolve => release = resolve)
    class Plugin {
      constructor(owner) {
        owner.effect(() => () => { out.push('constructor cleanup') })
      }
      async [Service.init]() {
        out.push('initialize')
        entered()
        await gate
        out.push('initialized')
        return () => { out.push('initializer cleanup') }
      }
    }
    const fiber = ctx.plugin(Plugin)
    await started
    out.push('started')
    let shutdown
    if (closing) {
      shutdown = fiber.dispose()
      out.push('close requested')
    }
    release()
    if (closing) {
      await shutdown
    } else {
      await fiber
      out.push('ready')
      await fiber.dispose()
    }
    cases.push({ name: closing ? 'startup-close' : 'startup-ready', expected: out })
    await ctx.fiber.dispose()
  }
}
{
  const ctx = new Context()
  const out = []
  class Consumer {
    static inject = ['storage', 'clock']
    constructor(owner) {
      out.push('construct:' + owner.storage + ':' + owner.clock)
      owner.effect(() => () => { out.push('cleanup') })
    }
  }
  const fiber = ctx.plugin(Consumer)
  await fiber
  out.push('pending:' + ctx.registry.has(Consumer))
  ctx.provide('storage', 'disk')
  await fiber
  out.push('one dependency')
  ctx.provide('clock', 0)
  await fiber
  out.push('ready')
  await fiber.dispose()
  out.push('registered:' + ctx.registry.has(Consumer))
  cases.push({ name: 'dependency-required', expected: out })
  await ctx.fiber.dispose()
}
{
  const { Service } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/service.ts')))
  const ctx = new Context()
  const out = []
  let release, entered
  const gate = new Promise(resolve => release = resolve)
  const started = new Promise(resolve => entered = resolve)
  class Provider {
    constructor(owner) { owner.provide('storage', 'disk') }
    async [Service.init]() { entered(); await gate; out.push('provider ready') }
  }
  class Consumer {
    static inject = ['storage']
    constructor(owner) { out.push('consumer:' + owner.storage) }
  }
  const consumer = ctx.plugin(Consumer)
  const provider = ctx.plugin(Provider)
  await started
  await consumer
  out.push('waiting')
  release()
  await provider
  await consumer
  cases.push({ name: 'dependency-provider-ready', expected: out })
  await consumer.dispose()
  await provider.dispose()
  await ctx.fiber.dispose()
}
await asyncCase('dependency-reactivation', async (ctx, out) => {
  class Consumer {
    static inject = ['storage']
    constructor(owner) {
      out.push('start:' + owner.storage)
      owner.effect(() => () => { out.push('stop:' + owner.storage) })
    }
  }
  const first = ctx.provide('storage', 'first')
  const consumer = ctx.plugin(Consumer)
  await consumer
  await first()
  out.push('registered:' + ctx.registry.has(Consumer))
  ctx.provide('storage', 'second')
  await consumer
  await consumer.dispose()
})
await asyncCase('dependency-replacement-cleanup', async (ctx, out) => {
  const entered = gate(), release = gate()
  class Consumer {
    static inject = ['storage']
    constructor(owner) {
      out.push('start:' + owner.storage)
      owner.effect(() => async () => {
        entered.resolve()
        await release.promise
        out.push('stop:' + owner.storage + ':current:' + owner.get('storage'))
      })
    }
  }
  const first = ctx.provide('storage', 'old')
  const consumer = ctx.plugin(Consumer)
  await consumer
  const retiring = first()
  ctx.provide('storage', 'new')
  await entered.promise
  out.push('cleanup waiting')
  release.resolve()
  await retiring
  await consumer
  await consumer.dispose()
})
await asyncCase('dependency-chain-cleanup', async (ctx, out) => {
  const entered = gate(), release = gate()
  class Base {
    constructor(owner) {
      owner.provide('base', 'base')
      owner.effect(() => () => { out.push('base') })
    }
  }
  class Middle {
    static inject = ['base']
    constructor(owner) {
      owner.provide('middle', 'middle')
      owner.effect(() => () => { out.push('middle:' + owner.base) })
    }
  }
  class Top {
    static inject = ['middle']
    constructor(owner) {
      owner.effect(() => async () => {
        entered.resolve()
        await release.promise
        out.push('top:' + owner.middle)
      })
    }
  }
  const base = ctx.plugin(Base)
  const middle = ctx.plugin(Middle)
  const top = ctx.plugin(Top)
  await base
  await middle
  await top
  const closing = base.dispose()
  await entered.promise
  out.push('cleanup waiting')
  release.resolve()
  await closing
  out.push('registered:' + ctx.registry.has(Top) + ':' + ctx.registry.has(Middle))
})
await asyncCase('dependency-loss-during-startup', async (ctx, out) => {
  const { Service } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/service.ts')))
  const entered = gate(), release = gate()
  class Consumer {
    static inject = ['storage']
    constructor(owner) {
      this.ctx = owner
      this.value = owner.storage
      out.push('construct:' + this.value)
    }
    async [Service.init]() {
      if (this.value === 'old') {
        entered.resolve()
        await release.promise
      }
      this.ctx.effect(() => () => { out.push('effect:' + this.value) })
      out.push('ready:' + this.value)
      return () => { out.push('initialize cleanup:' + this.value) }
    }
  }
  const first = ctx.provide('storage', 'old')
  const consumer = ctx.plugin(Consumer)
  await entered.promise
  const retiring = first()
  ctx.provide('storage', 'new')
  release.resolve()
  await retiring
  await consumer
  await consumer.dispose()
})
for (const keep of [false, true]) {
  const ctx = new Context()
  const out = []
  class Plugin {
    static Config = { '~standard': { version: 1, vendor: 'pydis-tests',
      validate: values => ({ value: { path: values.path } }),
    } }
    constructor(owner, settings) {
      out.push('start:' + settings.path)
      owner.effect(() => () => { out.push('stop:' + settings.path) })
      owner.on('internal/update', (candidate, next) => {
        out.push('update:' + candidate.path)
        if (!keep) return next()
      })
    }
  }
  ctx.on('internal/commit', (fiber, raw) => { out.push('commit:' + raw.path) })
  const first = await ctx.plugin(Plugin, { path: 'first' })
  const second = await ctx.plugin(Plugin, { path: 'second' })
  await first.update({ path: 'changed' })
  out.push('effective:' + first.effectiveConfig.path)
  await first.dispose()
  await second.dispose()
  cases.push({ name: keep ? 'lifecycle-update-retain' : 'lifecycle-update-restart', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  class Plugin { constructor(owner) { out.push('construct') } }
  ctx.on('internal/plugin', fiber => { out.push(fiber.uid === null ? 'removed' : 'registered') })
  const fiber = await ctx.plugin(Plugin)
  await fiber.dispose()
  cases.push({ name: 'plugin-publication', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const other = ctx.isolate('storage')
  const out = []
  ctx.on('internal/service', (name, value) => { out.push(['root', name, value ?? null]) })
  other.on('internal/service', (name, value) => { out.push(['other', name, value ?? null]) })
  const first = ctx.provide('storage', 'disk')
  const second = other.provide('storage', 'memory')
  await first()
  await second()
  cases.push({ name: 'lifecycle-service-notifications', expected: out })
  await ctx.fiber.dispose()
}

{
  const { Service } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/service.ts')))
  const ctx = new Context()
  const out = []
  class Counter extends Service {
    constructor(owner) { super(owner, 'counter'); this.count = 0 }
    increment() { return ++this.count }
    get doubled() { return this.count * 2 }
    set doubled(value) { this.count = value / 2 }
    watch(label) { this.ctx.effect(() => () => { out.push(label) }) }
  }
  const original = new Counter(ctx)
  const other = ctx.extend()
  out.push(ctx.counter.increment(), other.counter.increment(), original.count)
  other.counter.doubled = 10
  out.push(ctx.counter.doubled, original.count)
  class Consumer {
    static inject = ['counter']
    constructor(owner) { owner.counter.watch('consumer cleanup') }
  }
  const fiber = await ctx.plugin(Consumer)
  await fiber.dispose()
  out.push(original.count)
  cases.push({ name: 'binding-shared-state-and-ownership', expected: out })
  await ctx.fiber.dispose()
}
{
  const ctx = new Context()
  const out = []
  class First {}
  class Second {}
  class Third {}
  await ctx.plugin(First)
  await ctx.plugin(Second)
  const iterator = ctx.registry.keys()
  out.push(iterator.next().value.name)
  ctx.registry.delete(Second)
  await ctx.plugin(Third)
  out.push(iterator.next().value.name, iterator.next().done)
  out.push(ctx.registry.size, ctx.registry.has(Second), ctx.registry.counter)
  cases.push({ name: 'registry-map-live-iteration', expected: out })
  await ctx.fiber.dispose()
}

{
  const { Service } = await import(pathToFileURL(resolve(root, 'vendor/cordis/src/service.ts')))
  const ctx = new Context()
  const out = []
  class Storage extends Service {
    static Config = { '~standard': { version: 1, vendor: 'pydis-tests',
      validate: values => ({ value: { path: values.path } }),
    } }
    constructor(owner, settings) { super(owner, 'storage'); this.path = settings.path }
  }
  class Writer {
    static inject = ['storage']
    constructor(owner) {
      out.push(['start', owner.storage.path])
      owner.effect(() => () => { out.push(['stop', owner.storage.path]) })
    }
  }
  let writer
  class Feature { constructor(owner) { writer = owner.plugin(Writer) } }
  const feature = await ctx.plugin(Feature)
  const provider = await ctx.plugin(Storage, { path: 'old' })
  await writer
  await provider.update({ path: 'new' })
  await writer
  await feature.dispose()
  cases.push({ name: 'integration-nested-provider-update', expected: out })
  await ctx.fiber.dispose()
}

const files = {}
for (const name of ['fiber', 'context', 'utils', 'events', 'registry', 'reflect', 'service', 'logger']) {
  const path = 'vendor/cordis/src/' + name + '.ts'
  files[path] = hash(resolve(root, path))
}
for (const path of ['vendor/cosmokit/lib/index.js', 'vendor/cosmokit/package.json', 'pnpm-lock.yaml']) {
  files[path] = hash(resolve(root, path))
}
const output = {
  provenance: {
    repository: 'https://github.com/deepseek-ai/deepseek-harness',
    revision, node: process.version, files,
    oracleSha256: hash(fileURLToPath(import.meta.url)),
  },
  cases,
}
const target = new URL('../tests/fixtures/fiber.json', import.meta.url)
const encoded = JSON.stringify(output, null, 2) + '\n'
if (process.argv.includes('--check')) {
  if (readFileSync(target, 'utf8') !== encoded) throw new Error('Reference fixture differs')
} else {
  writeFileSync(target, encoded)
}
console.log('Verified ' + cases.length + ' effect/context traces')
