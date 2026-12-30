import test from 'node:test'
import assert from 'node:assert/strict'
import { control } from 'virtax/testing'
import { connect } from 'virtax'
import { virtaxDriver } from './drivers.mjs'
import { schedules, search, validateSchedule, judge } from './search.mjs'

const proof = { version: 1, appPid: 1, nonce: 'a'.repeat(32), backendPid: 11,
  xid: '123', tempUuid: '123e4567-e89b-42d3-a456-426614174000', balance: 900 }
const receipt = role => ({role, generation: 1, epoch: 1, sent: 5, received: 5})
const key = 'payment-1'
const empty = {balance: 1000, effects: [], markers: []}
const ledger = ids => ({balance: 1000 - ids.length * 100,
  effects: ids.map(id => [key, 100, id]), markers: ids.length ? [[key, 100]] : []})

function fixture(policy, schedule) {
  const fault = schedule.at(-1)
  const delivered = fault === 'normal'
  const committed = fault !== 'request-loss'
  const retry = !delivered && (!committed || policy === 'blind')
  const original = committed ? ['123'] : []
  const history = [{action:'submit', xid:'123'}]
  if (delivered) history.push({result:'committed'})
  else history.push({result:'connection-lost', error:'OperationalError'},
    {action:'retry', xid:'124'}, {result:retry ? 'retry-committed' : 'deduplicated'})
  return {
    initial: empty, proof, schedule,
    receipts: {app:receipt('app'), db:receipt('db')},
    client: {key, history, wire:{fault, delivered, forwarded:committed,
      commitComplete:committed, suppressedBytes:fault === 'response-loss' ? 18 : 0}},
    beforeRecovery: delivered ? null : ledger(original),
    after: ledger(retry ? [...original,'124'] : original)
  }
}

const driver = { source: 'simulated', run: fixture }

test('an unrelated durable effect or invalid retry identity cannot prove a duplicate', () => {
  const t = fixture('blind', ['response-loss'])
  t.after = ledger(['123', '125'])
  assert.throws(() => judge(t, 100), /unattributed/)
  const keyed = fixture('keyed', ['response-loss'])
  delete keyed.client.history[2].xid
  assert.throws(() => judge(keyed, 100))
})

test('a changed result on the second replay is reported as divergence', async () => {
  let runs = 0
  const flaky = { ...driver, run: (_, s) => fixture(++runs === 1 ? 'blind' : 'keyed', s) }
  const replay = { schedule: ['response-loss'], failure: 'payment_applied_more_than_once' }
  const report = await search(flaky, { debit: 100, replay, budget: 2 })
  assert.equal(report.verdict, 'REPLAY_DIVERGED')
  assert.equal(report.reproduced, false)
})

test('finite grammar, no duplicate prefixes or unsupported replay actions', () => {
  const cases = [...schedules()]
  assert.equal(new Set(cases.map(s => JSON.stringify(validateSchedule(s)))).size, 15)
  for (const bad of [[], ['response-loss','read'], ['read','read','normal'], ['exec']])
    assert.throws(() => validateSchedule(bad))
})

test('minimizes only a matching failure and compares both recovery strategies', async () => {
  const report = await search(driver, {debit:100})
  assert.equal(report.verdict, 'VIOLATED')
  assert.equal(report.trials.length, 10)
  assert.deepEqual(report.witness.schedule, ['response-loss'])
  assert.equal(report.reproduced, true)
  assert.equal(report.comparisons.length, 4)
  assert(report.comparisons.every(c => c.passed))
  const changed = { ...driver, run: (_, steps) => fixture('keyed', steps) }
  const replay = await search(changed, {debit:100, replay:report.witness})
  assert.equal(replay.verdict, 'REPLAY_DIVERGED')
})

test('bounded and incomplete results cannot establish correctness', async () => {
  const bounded = await search(driver, {debit:100, budget:1})
  assert.equal(bounded.verdict, 'BOUNDED')
  assert.equal(bounded.trials.length, 1)
  const broken = { ...driver, run: () => ({}) }
  await assert.rejects(search(broken, {debit:100}), e => e.report.trials[0].verdict === 'INCONCLUSIVE')
  for (const missing of ['after','initial','beforeRecovery','proof','receipts','client']) {
    const t = fixture('blind', ['response-loss'])
    delete t[missing]
    assert.throws(() => judge(t, 100))
  }
  const t = fixture('blind', ['response-loss'])
  t.after.effects[1][2] = t.after.effects[0][2]
  assert.throws(() => judge(t,100))
})

test('SDK server reuses exactly two source points, cleans children and rejects drift', async () => {
  const roles = new Map()
  let db, result, captures = 0, drift = false
  const plane = await control({exec({machine,command}) {
    const [op, fault, policy] = command.slice(3)
    if (!roles.has(machine)) roles.set(machine, roles.size % 2 ? 'app' : 'db')
    const role = roles.get(machine)
    let value = true
    if (op === 'ping') value = role
    if (op === 'listen') { db = machine; result = null }
    if (op === 'inspect') value = drift && roles.size > 6 && machine === [...roles.keys()].at(-1)
      ? {...proof, nonce:'b'.repeat(32)} : proof
    if (op === 'arm') value = {role,epoch:1,generation:1,phase:'armed'}
    if (op === 'seal') { captures++; value = receipt(role) }
    if (op === 'status') value = {role,epoch:1,generation:1,phase:'sealed'}
    if (op === 'balance') value = 1000
    if (op === 'observe') value = db === machine && result ? result.after : empty
    if (op === 'finish') { result = fixture(policy,[fault]); value = result.client }
    if (op === 'recover') value = result.beforeRecovery
    return {output:JSON.stringify({value})}
  }})
  const c = await connect({endpoint:'https://test.local',apiKey:'test'})
  try {
    const lab = await virtaxDriver(100, c)
    try {
      const a = await lab.run('blind',['request-loss'])
      const b = await lab.run('blind',['response-loss'])
      for (const trial of [a, b]) {
        assert.deepEqual(trial.lineage.sourceBefore, trial.proof)
        assert.deepEqual(trial.lineage.sourceAfter, {proof: trial.proof, ledger: empty})
      }
      assert.deepEqual(a.lineage.copy.points, b.lineage.copy.points)
      assert.notEqual(a.lineage.copy.network, b.lineage.copy.network)
      assert.equal(captures, 2)
      assert.equal((await c.point.list()).length, 2)
      assert.equal((await c.machine.list()).length, 2)
      drift = true
      await assert.rejects(lab.run('blind',['normal']), /nonce/)
      assert.equal(result, null)
      assert.equal((await c.machine.list()).length, 2)
    } finally {
      await lab.close()
    }
  } finally {
    await plane.close()
  }
})
