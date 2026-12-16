import assert from 'node:assert/strict'
import { execFile, execFileSync } from 'node:child_process'
import { promisify } from 'node:util'
import { createHash, randomBytes } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

// Do not inherit host DB_URL, Redis URLs, AWS profiles, rclone options or cached config.
const env = {
    PATH: process.env.PATH, HOME: process.cwd(), APP_ENV: 'testing',
    APP_KEY: 'base64:' + randomBytes(32).toString('base64'),
    DB_CONNECTION: 'mysql', CACHE_STORE: 'redis',
    RESILIENT_STORAGE_LOCK_STORE: 'redis', RESILIENT_STORAGE_LOCK_STORE_SHARED: 'true',
    RESILIENT_STORAGE_MAINTENANCE_ENABLED: 'true', AWS_EC2_METADATA_DISABLED: 'true',
}
for (const key of ['DB_HOST', 'DB_PORT', 'DB_DATABASE', 'DB_USERNAME', 'DB_PASSWORD',
    'REDIS_HOST', 'REDIS_PORT', 'REDIS_PASSWORD', 'S3_ACCESS_KEY', 'S3_SECRET_KEY',
    'PRIMARY_ENDPOINT', 'FALLBACK_ENDPOINT', 'PRIMARY_BUCKET', 'FALLBACK_BUCKET']) {
    assert.ok(process.env[key], `Missing ${key}`)
    env[key] = process.env[key]
}
const run = process.env.RESILIENCE_RUN
assert.match(run, /^[a-f0-9]{20}$/)
assert.equal(env.DB_DATABASE, `resilience_${run}`)
for (const role of ['primary', 'fallback']) {
    assert.equal(env[`${role.toUpperCase()}_BUCKET`], `${role}-${run}`)
}
for (const host of [env.DB_HOST, env.REDIS_HOST]) assert.equal(host, '127.0.0.1')
for (const url of [env.PRIMARY_ENDPOINT, env.FALLBACK_ENDPOINT, process.env.TOXIPROXY_URL]) {
    assert.match(url, /^http:\/\/127\.0\.0\.1:\d+$/)
}

const helper = fileURLToPath(new URL('./storage.php', import.meta.url))
function php(args, input) {
    return execFileSync('php', args, { env, input, encoding: 'utf8', timeout: 90000 })
}
const artisan = (...args) => php(['artisan', ...args])
const storage = (command, input) => JSON.parse(php([helper, command], input))
const inspect = (...args) => JSON.parse(php([helper, 'inspect', ...args]))
const work = role => artisan('resilient-storage:work', `--role=${role}`, '--once')
let now = Math.floor(Date.now() / 60000) * 60
function advance(seconds) {
    now += seconds
    writeFileSync('clock', String(now))
}

async function proxy(path, body) {
    const response = await fetch(`${process.env.TOXIPROXY_URL}/proxies/${path}`, {
        // Synchronous worker runs can outlast the proxy's idle keep-alive timeout.
        method: body ? 'POST' : 'DELETE', headers: { 'Content-Type': 'application/json', Connection: 'close' },
        body: JSON.stringify(body), signal: AbortSignal.timeout(5000), redirect: 'error',
    })
    assert.ok(response.ok, `Proxy ${path}: ${response.status}`)
    if (body) return response.json()
}

async function connect(role, enabled) {
    assert.equal((await proxy(role, { enabled })).enabled, enabled)
}

// Explicit maintenance ticks make even the 100-day case bounded. Each worker
// is a new process consuming a real Redis delivery, never a direct job call.
function tick(seconds = 60) {
    advance(seconds)
    artisan('resilient-storage:monitor')
    work('health')
    artisan('resilient-storage:sweep')
    const queued = inspect()
    assert.equal(queued.health, 0)
    assert.equal(queued.failed, 0)
    if (queued.primary || queued.fallback) assert.equal(queued.replication, 0)
    if (process.argv.includes('--adoption') && queued.replication) {
        assert.ok(queued.replication <= 4, 'adoption delivery limit exceeded')
        artisan('resilient-storage:work', '--stop-when-empty')
    } else {
        assert.ok(queued.replication <= 2, 'unexpected duplicate work')
        for (let i = 0; i < queued.replication; i++) work('replication')
    }
    const result = queued.replication ? inspect() : queued
    assert.equal(result.replication, 0)
    assert.equal(result.failed, 0)
    return result
}

function waiting(state, role, uuid) {
    const op = state.operation
    assert.equal(state[role], true)
    assert.equal(state.active, role === 'primary' ? 'fallback' : 'primary')
    assert.equal(op.uuid, uuid)
    assert.equal(op.authoritative_backend, state.active)
    assert.equal(op.source_backend, op.operation_type === 'delete' ? null : state.active)
    assert.equal(op.target_backend, role)
    assert.equal(op.status, 'pending')
    assert.equal(op.attempts, 0)
    assert.equal(op.execution_failures, 0)
    assert.equal(op.dispatch_until, null)
    assert.equal(state.replication, 0)
}

function replicated(uuid, generation, digest = null, attempts = 1) {
    const { operation, physical } = inspect('--physical')
    assert.equal(operation.uuid, uuid)
    assert.equal(operation.generation, generation)
    assert.equal(operation.operation_type, digest ? 'copy' : 'delete')
    assert.equal(operation.status, 'completed')
    assert.equal(operation.attempts, attempts)
    assert.equal(operation.execution_failures, 0)
    assert.deepEqual(physical, { primary: digest, fallback: digest })
}

function writeGeneration() {
    const bytes = randomBytes(4096)
    const digest = createHash('sha256').update(bytes).digest('hex')
    assert.equal(storage('put', bytes), true)
    assert.equal(storage('get'), digest)
    return digest
}

async function adopt() {
    const bytes = randomBytes(4096)
    const digest = createHash('sha256').update(bytes).digest('hex')
    storage('adoption-seed', bytes)
    const before = inspect('--physical')
    const headers = storage('adoption-headers')
    assert.deepEqual(before.physical, { primary: digest, fallback: null })
    assert.equal(before.operation, null)
    artisan('resilient-storage:adopt', 'photos', '--dry-run', '--verify-content')
    assert.deepEqual(inspect('--physical'), before)
    assert.deepEqual(storage('adoption-headers'), headers)
    assert.throws(() => artisan('resilient-storage:adopt', 'photos', '--no-interaction'), { status: 1 })
    assert.deepEqual(inspect('--physical'), before)
    assert.match(artisan('resilient-storage:adopt', 'photos', '--yes', '--no-interaction'), /Adoption running/)
    artisan('resilient-storage:sweep')
    assert.equal(inspect().replication, 4)
    assert.equal(storage('adoption-drop-delivery'), 4)
    advance(400)
    artisan('resilient-storage:sweep')
    assert.equal(inspect().replication, 4)
    artisan('resilient-storage:adopt', 'photos', '--pause')
    artisan('resilient-storage:work', '--stop-when-empty')
    const paused = JSON.parse(artisan('resilient-storage:adoption-status', 'photos', '--json'))
    assert.equal(paused.status, 'paused')
    assert.equal(paused.fallback_ready, false)
    assert.deepEqual(storage('adoption-headers'), headers)
    artisan('resilient-storage:adopt', 'photos', '--resume', '--yes')
    artisan('resilient-storage:sweep')
    for (let i = 0; i < 4; i++) work('replication')
    assert.throws(() => storage('adoption-crash-source'), { status: 86 })
    assert.equal(inspect().operation, null)
    const prepared = storage('adoption-headers')
    assert.ok(prepared.Metadata['resilient-operation-uuid'])
    assert.equal(storage('adoption-drop-delivery'), 4)
    advance(600)
    storage('adoption-expire-lock')
    artisan('resilient-storage:sweep')
    for (let i = 0; i < 4; i++) work('replication')
    const pinned = inspect().operation
    assert.equal(pinned.status, 'pending')
    assert.equal(pinned.uuid, prepared.Metadata['resilient-operation-uuid'])
    assert.throws(() => storage('adoption-crash-target'), { status: 87 })
    const created = inspect('--physical')
    assert.equal(created.operation.status, 'processing')
    assert.deepEqual(created.physical, { primary: digest, fallback: digest })
    assert.equal(storage('adoption-drop-delivery'), 4)
    advance(600)
    storage('adoption-expire-lock')
    console.log('Adoption: interrupted workers after each remote write, before database commit')
    await connect('fallback', false)
    assert.equal(tick().fallback, true)
    const interrupted = tick(100 * 86400)
    assert.equal(interrupted.ready, false)
    assert.equal(interrupted.operation.uuid, pinned.uuid)
    assert.equal(interrupted.operation.attempts, 1)
    assert.equal(interrupted.operation.execution_failures, 0)
    assert.equal(storage('adoption-headers').Metadata['resilient-operation-uuid'], pinned.uuid)
    console.log('Adoption: dry run, lost Redis delivery, pause and 100-day fallback outage passed')

    await connect('fallback', true)
    for (let minute = 0; minute < 5; minute++) assert.equal(tick().fallback, true)
    for (let minute = 0; minute < 6; minute++) {
        const state = tick()
        const progress = storage('adoption-run')
        assert.notEqual(progress.status, 'blocked', JSON.stringify(progress))
        if (state.ready) {
            console.log(`Adoption: 65 objects ready in ${minute + 1} eligible sweeps`)
            break
        }
    }
    const final = inspect('--physical')
    assert.equal(final.ready, true)
    assert.equal(final.epoch, final.verified)
    assert.deepEqual(storage('adoption-run'), { status: 'completed', completed_count: 65, verified_count: 65, blocked_reason: null })
    assert.equal(final.operation.uuid, pinned.uuid)
    replicated(final.operation.uuid, 1, digest, 2)
    const after = storage('adoption-headers')
    assert.equal(after.CacheControl, headers.CacheControl)
    assert.equal(after.ContentType, headers.ContentType)
    assert.equal(after.Metadata.owner, 'fixture')
    assert.equal(after.Metadata['resilient-operation-uuid'], final.operation.uuid)
    assert.equal(after.Metadata['resilient-checksum'], digest)
    console.log('Adoption: verified historical generation and metadata on both gateways')
    const managed = storage('adoption-snapshot')
    assert.equal(managed.primary.length, 65)
    assert.equal(managed.fallback.length, 65)
    artisan('resilient-storage:adopt', 'photos', '--dry-run', '--verify-content')
    artisan('resilient-storage:adopt', 'photos', '--yes')
    storage('adoption-add-extra')
    for (let minute = 0; minute < 4; minute++) {
        assert.equal(tick().ready, false)
        if (storage('adoption-run').status === 'blocked') break
    }
    const blocked = JSON.parse(artisan('resilient-storage:adoption-status', 'photos', '--json'))
    assert.equal(blocked.status, 'blocked')
    assert.equal(blocked.completed_count, 65)
    assert.match(blocked.suggestion, /both inventories/)
    storage('adoption-remove-extra')
    artisan('resilient-storage:adopt', 'photos', '--retry-failed', '--yes')
    const retry = JSON.parse(artisan('resilient-storage:adoption-status', 'photos', '--json'))
    assert.equal(retry.epoch, blocked.epoch)
    assert.equal(retry.verified_count, 0)
    console.log('Fallback-only object blocked readiness; public retry retained the run')
    for (let minute = 0; minute < 4; minute++) {
        if (tick().ready) break
    }
    assert.equal(inspect().ready, true)
    assert.equal(storage('adoption-run').verified_count, 65)
    assert.deepEqual(storage('adoption-snapshot'), managed)
    console.log('Repeated adoption: all identities, bytes and modification times unchanged')
    return digest
}

async function scale() {
    const status = () => JSON.parse(artisan('resilient-storage:adoption-status', 'photos', '--json'))
    artisan('resilient-storage:adopt', 'photos', '--yes')
    for (let i = 0; i < 10 && !inspect().ready; i++) tick()
    assert.equal(inspect().ready, true)
    assert.equal(storage('adoption-run').verified_count, 0)
    writeGeneration()
    const managed = inspect().operation
    assert.equal(managed.status, 'completed')
    assert.equal(storage('adoption-scale'), 1000)
    artisan('resilient-storage:adopt', 'photos', '--dry-run')
    artisan('resilient-storage:adopt', 'photos', '--yes')
    for (const count of [500, 1000, 1000]) {
        artisan('resilient-storage:sweep')
        assert.equal(status().discovered_count, count)
        assert.equal(inspect().replication, 4)
    }
    const started = Date.now()
    const worker = promisify(execFile)
    for (let round = 1; round <= 30; round++) {
        const queued = inspect()
        assert.ok(queued.replication <= 4)
        if (queued.replication) {
            const workers = await Promise.allSettled(Array.from({ length: 4 }, () =>
                worker('php', ['artisan', 'resilient-storage:work', '--stop-when-empty'],
                    { env, timeout: 600000, maxBuffer: 8 * 1024 * 1024 })))
            for (const result of workers) if (result.status === 'rejected') throw result.reason
        }
        const progress = status()
        assert.notEqual(progress.status, 'blocked', progress.suggestion)
        assert.equal(inspect().failed, 0)
        console.log(`Scale round ${round}: completed=${progress.completed_count}, verified=${progress.verified_count}`)
        advance(60)
        artisan('resilient-storage:monitor')
        work('health')
        artisan('resilient-storage:sweep')
        if (inspect().ready) break
    }
    assert.equal(inspect().ready, true)
    assert.equal(inspect().operation.uuid, managed.uuid)
    assert.deepEqual(storage('adoption-run'), { status: 'completed', completed_count: 1001, verified_count: 1001, blocked_reason: null })
    console.log(`Scale: 1001 objects verified in ${(Date.now() - started) / 1000}s after admission`)
}

async function exercise() {
    const initial = tick()
    assert.equal(initial.successes, 1)
    const adoption = process.argv.includes('--adoption')
    const original = adoption ? await adopt() : writeGeneration()
    assert.equal(inspect().operation.status, 'completed')
    if (!adoption) artisan('resilient-storage:verify', 'photos')
    await connect('primary', false)
    assert.equal(tick().primary, true)
    assert.equal(storage('get'), original)
    const replacement = writeGeneration()
    const uuid = inspect().operation.uuid
    waiting(tick(100 * 86400), 'primary', uuid)
    console.log('Primary outage: readable replacement, no charges across 100 simulated days')

    await connect('primary', true)
    const firstSuccess = tick()
    waiting(firstSuccess, 'primary', uuid)
    assert.equal(firstSuccess.successes, 1)
    assert.equal(firstSuccess.stable, now)
    await connect('primary', false)
    const interrupted = tick()
    assert.equal(interrupted.stable, null)
    assert.equal(interrupted.successes, 0)
    await connect('primary', true)
    const start = now + 60
    for (let minute = 0; minute < 5; minute++) {
        const state = tick()
        assert.equal(state.stable, start)
        assert.equal(state.successes, minute + 1)
        waiting(state, 'primary', uuid)
    }
    const recovering = tick()
    assert.equal(recovering.primary, false)
    assert.equal(recovering.active, 'fallback')
    replicated(uuid, 2, replacement)
    console.log('Flapping reset the window; rclone copied the current generation at 300 seconds')

    for (let minute = 6; minute < 15; minute++) assert.equal(tick().active, 'fallback')
    let recovered
    if (adoption) {
        advance(60)
        artisan('resilient-storage:monitor')
        work('health')
        work('replication')
        const partial = inspect()
        assert.equal(partial.active, 'fallback')
        assert.ok(partial.checked > 0 && partial.checked <= 32)
        assert.equal(storage('adoption-drop-delivery'), 1)
        artisan('resilient-storage:sweep')
        work('replication')
        assert.ok(inspect().checked > partial.checked, 'worker restarted the inventory')
        artisan('resilient-storage:work', '--stop-when-empty')
        recovered = inspect()
        assert.equal(recovered.checked, null)
        assert.equal(recovered.failed, 0)
        console.log('Failback resumed from a verified page after loss of the next Redis delivery')
    } else {
        recovered = tick()
    }
    assert.equal(recovered.active, 'primary')
    assert.equal(recovered.verified, recovering.epoch)
    assert.equal(recovered.verifiedAt, start + 900)
    assert.equal(recovered.epoch, recovering.epoch + 1)
    assert.equal(storage('get'), replacement)
    console.log('Verified failback at 900 seconds; logical disk returned the exact replacement')

    await connect('fallback', false)
    assert.equal(tick().fallback, true)
    const reverseDigest = writeGeneration()
    const reverse = inspect().operation.uuid
    waiting(tick(), 'fallback', reverse)
    await connect('fallback', true)
    for (let minute = 0; minute < 5; minute++) waiting(tick(), 'fallback', reverse)
    assert.equal(tick().epoch, recovered.epoch)
    replicated(reverse, 3, reverseDigest)
    console.log('Fallback outage: primary stayed authoritative and catch-up verified')

    await connect('fallback', false)
    assert.equal(tick().fallback, true)
    assert.equal(storage('delete'), true)
    const deletion = inspect().operation.uuid
    waiting(tick(), 'fallback', deletion)
    assert.equal(storage('exists'), false)
    await connect('fallback', true)
    for (let minute = 0; minute < 6; minute++) tick()
    replicated(deletion, 4)
    assert.equal(storage('exists'), false)
    console.log('Deletion replicated; absent on both providers')

    if (process.argv.includes('--extended')) {
        // Hold only the return direction past the SDK timeout, then replace
        // the same key twice while the standby remains suspended.
        await proxy('fallback/toxics', {
            name: 'stall', type: 'timeout', stream: 'downstream', attributes: { timeout: 0 },
        })
        assert.equal(tick().fallback, true)
        writeGeneration()
        const obsolete = inspect().operation.uuid
        waiting(tick(), 'fallback', obsolete)
        const current = writeGeneration()
        const latest = inspect().operation.uuid
        assert.notEqual(latest, obsolete)
        waiting(tick(), 'fallback', latest)
        await proxy('fallback/toxics/stall')
        for (let minute = 0; minute < 7; minute++) tick()
        replicated(latest, 6, current)
        assert.equal(storage('get'), current)
        console.log('Asymmetric timeout: latest generation won across recovery and a later sweep')
    }
}

advance(0)
artisan('package:discover')
artisan('resilient-storage:install')
artisan('migrate', '--force')
artisan('resilient-storage:initialize', '--disk=photos')
if (process.argv.includes('--scale')) await scale()
else await exercise()
