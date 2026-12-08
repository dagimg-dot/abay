// The pg-boss side of abay's side-by-side tests (compat_test.go).
//
// The Go test starts this script once and talks to it in JSON lines: each line on stdin is one
// request with an id, and each line on stdout is the response with the same id. Requests may be
// in flight at once; each one is answered when it finishes.
//
// pg-boss is loaded from $ABAY_PGBOSS_DIR/node_modules/pg-boss, so the repository needs no
// install of its own. Each "open" request starts a PgBoss instance on its own schema with every
// background loop off: no supervisor timer, no scheduler, no LISTEN, no instance registry. Time in
// JavaScript comes from a clock the test sets with "clock", the same instant the test writes into
// the schema's job_now(), so pg-boss's few JavaScript time reads agree with the database.
//
// Requests:
//   {"id", "op": "open", "key", "connectionString", "schema", "clockMs"}
//   {"id", "op": "clock", "key", "clockMs"}
//   {"id", "op": "call", "key", "method", "args": [...]}   calls boss[method](...args); the object
//       {"$undefined": true} anywhere in args stands for undefined, which JSON cannot carry
//   {"id", "op": "close", "key"}
// Responses:
//   {"id", "ok": true, "result", "errors": [...]}  or  {"id", "ok": false, "error": {...}, "errors": [...]}
// "errors" lists what the instance emitted on its error event since the previous response.

import path from 'node:path'
import readline from 'node:readline'
import { pathToFileURL } from 'node:url'

const dir = process.env.ABAY_PGBOSS_DIR
if (!dir) {
  process.stderr.write('ABAY_PGBOSS_DIR is not set\n')
  process.exit(2)
}

const { PgBoss } = await import(pathToFileURL(path.join(dir, 'node_modules', 'pg-boss', 'dist', 'index.js')).href)

const instances = new Map()

function makeClock (ms) {
  return {
    ms,
    now () { return this.ms },
    setTimeout: (fn, delay) => setTimeout(fn, delay),
    clearTimeout: (handle) => clearTimeout(handle),
    setInterval: (fn, delay) => setInterval(fn, delay),
    clearInterval: (handle) => clearInterval(handle)
  }
}

// An AggregateError (publish) also lists the errors it collects, as strings.
function describe (err) {
  const d = {
    name: err?.name ?? null,
    message: String(err?.message ?? err),
    code: err?.code ?? null
  }
  if (Array.isArray(err?.errors)) d.causes = err.errors.map(String)
  return d
}

// JSON has no undefined, and update() reads an undefined data as "keep the payload".
function revive (v) {
  if (Array.isArray(v)) return v.map(revive)
  if (v && typeof v === 'object') {
    if (v.$undefined === true && Object.keys(v).length === 1) return undefined
    return Object.fromEntries(Object.entries(v).map(([k, e]) => [k, revive(e)]))
  }
  return v
}

function instance (key) {
  const inst = instances.get(key)
  if (!inst) throw new Error(`driver: no instance ${key}`)
  return inst
}

async function handle (req) {
  switch (req.op) {
    case 'open': {
      const clock = makeClock(req.clockMs)
      const boss = new PgBoss({
        connectionString: req.connectionString,
        schema: req.schema,
        max: 3,
        supervise: false,
        schedule: false,
        migrate: true,
        useListenNotify: false,
        registerInstance: false,
        persistWarnings: false,
        persistQueueStats: false,
        monitorVacuum: false,
        reindex: false,
        monitorIntervalSeconds: 1,
        maintenanceIntervalSeconds: 1,
        clock
      })
      const inst = { boss, clock, errors: [] }
      boss.on('error', (err) => inst.errors.push(describe(err)))
      instances.set(req.key, inst)
      await boss.start()
      return null
    }
    case 'clock':
      instance(req.key).clock.ms = req.clockMs
      return null
    case 'call': {
      const { boss } = instance(req.key)
      if (typeof boss[req.method] !== 'function') throw new Error(`driver: PgBoss has no method ${req.method}`)
      const result = await boss[req.method](...revive(req.args ?? []))
      return result === undefined ? null : result
    }
    case 'close': {
      const inst = instances.get(req.key)
      if (!inst) return null
      instances.delete(req.key)
      await inst.boss.stop({ graceful: false, close: true, timeout: 1000 })
      return null
    }
    default:
      throw new Error(`driver: unknown op ${req.op}`)
  }
}

function drainErrors (key) {
  const inst = instances.get(key)
  if (!inst || inst.errors.length === 0) return []
  const errors = inst.errors
  inst.errors = []
  return errors
}

function reply (msg) {
  process.stdout.write(JSON.stringify(msg) + '\n')
}

const lines = readline.createInterface({ input: process.stdin })

lines.on('line', (line) => {
  if (!line.trim()) return
  let req
  try {
    req = JSON.parse(line)
  } catch (err) {
    reply({ id: null, ok: false, error: describe(err), errors: [] })
    return
  }
  handle(req).then(
    (result) => reply({ id: req.id, ok: true, result, errors: drainErrors(req.key) }),
    (err) => reply({ id: req.id, ok: false, error: describe(err), errors: drainErrors(req.key) })
  )
})

lines.on('close', async () => {
  for (const key of [...instances.keys()]) {
    try {
      await handle({ op: 'close', key })
    } catch {}
  }
  process.exit(0)
})
