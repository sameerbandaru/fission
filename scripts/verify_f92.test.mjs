import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { verifyF92 } from './verify_f92.mjs'

const original = JSON.parse(readFileSync(new URL('../docs/evidence/F92-live-virtax-framed.json', import.meta.url)))

function failures(data) {
  const failed = []
  verifyF92(data, (name, pass) => { if (!pass) failed.push(name) })
  return failed
}

test('F92 requires the recorded run', () => {
  assert.deepEqual(failures(original), [])
  assert.deepEqual(failures(undefined), ['F92 required artifact'])
})

for (const [label, invariant, change] of [
  ['changed staged digest', 'sealed frame and wait edge', f => { f.report.receipts[0].receipts.endpoints['app-a'].app.staged.digest = '0'.repeat(64) }],
  ['consistent but wrong frame', 'sealed frame and wait edge', f => {
    // Change every copy together; equality alone cannot identify ReadyForQuery(T).
    const digest = f.sourceProof.heldFrame.digest
    Object.assign(f, JSON.parse(JSON.stringify(f).replaceAll(digest, 'a'.repeat(64))))
  }],
  ['wrong point owner', 'live lineage', f => { f.active.resources.points[0].of = f.beforeDecisions[1].vms.db }],
  ['shared disk', 'live lineage', f => {
    const disk = f.beforeDecisions[0].disks.db
    f.beforeDecisions[1].disks.db = f.report.vmLineage.branches[1].mapping.disks.db = disk
  }],
  ['repeated source release', 'four releases', f => { f.sourceRelease.receipts.endpoints['app-a'].app.releaseCount++ }],
  ['changed waiter', 'four releases', f => { f.beforeDecisions[1].proof.waiter.xid = '999' }],
  ['omitted cross-network probe', 'live isolation', f => { f.isolation.tests[0].answers.pop() }],
  ['duplicate probe', 'live isolation', f => { f.isolation.tests[0] = f.isolation.tests[1] }],
  ['swapped outcome', 'live outcomes', f => { f.final.children[0].branchId = f.final.children[1].branchId }],
  ['missing backend', 'live outcomes', f => { f.decisions[0].backends.pop() }],
  ['leftover resource', 'live framed run', f => { f.cleanup.after.resources.machines.push(f.active.resources.machines[0]) }],
]) {
  test(`F92 rejects ${label}`, () => {
    const copy = structuredClone(original)
    change(copy)
    assert.ok(failures(copy).includes(`F92 ${invariant}`))
  })
}
