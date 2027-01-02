// Offline audit of the published F92 run. The initial open proof, sealed
// checkpoint and post-release proofs describe three different instants.
import { createHash } from 'node:crypto'
import { isDeepStrictEqual as same } from 'node:util'
import {
  FRAMED_SESSIONS, compareFramedCutStates, compareFramedOffsets, compareFramedReleased,
  verifyFramedCutProof, verifyFramedReleasedState,
} from '../server/domain/framed.mjs'

const roles = ['db', ...FRAMED_SESSIONS]
// PostgreSQL ReadyForQuery: 'Z', big-endian length including itself, 'T'.
const readyT = Buffer.from([0x5a, 0, 0, 0, 5, 0x54])
const digest = createHash('sha256').update(readyT).digest('hex')

function validCut(initial, report) {
  const [cp] = report.vmLineage.checkpoints
  const cut = cp.sourceProof
  const sealed = { epoch: cp.epoch, status: 'ready' }
  return report.vmLineage.checkpoints.length === 1 && cp.status === 'ready' &&
    cp.epoch === 1 && cut.epoch === cp.epoch && initial.epoch === 0 &&
    verifyFramedCutProof(initial, { epoch: initial.epoch, phases: ['open'] }).ok &&
    verifyFramedCutProof(cut, { epoch: cp.epoch, phases: ['sealed'] }).ok &&
    same(report.proofs.checkpoints, [{ ...sealed, sourceProof: cut }]) &&
    same(report.receipts, [{ ...sealed, receipts: cp.receipts }]) && same(cp.receipts, cut.receipts) &&
    compareFramedCutStates(initial, cut).match && compareFramedOffsets(initial.receipts, cut.receipts).match &&
    cut.heldFrame.length === readyT.length && cut.heldFrame.digest === digest &&
    same(cut.graph.edges, [cut.expectedEdge]) && same(initial.delivery, cut.delivery) &&
    same(cut.delivery, { sessionId: 'app-b', messageType: 'S', frameSeq: cut.receipts.endpoints['app-b'].db.receivedOffset }) &&
    [initial, cut].every(p => FRAMED_SESSIONS.every(sid => {
      const { app, db } = p.receipts.endpoints[sid]
      return p.receipts.generations[sid] === 1 && app.bytesFromLocal === db.bytesToLocal &&
        (sid === 'app-a' || db.bytesFromLocal === app.bytesToLocal) &&
        [app, db].every(r => r.generation === 1 && r.releaseCount === 0 && r.releasedReadyT === 0)
    }))
}

function released(cut, proof, readResult) {
  const { receipts, observerBalance } = proof
  const state = { proof, readResult, receipts, observerBalance }
  // After rebind the open endpoints report epoch 0 again, on generation 2.
  return proof.epoch === 0 && verifyFramedReleasedState(state, { epoch: 0 }).ok &&
    compareFramedReleased(cut, state).match && FRAMED_SESSIONS.every(sid => {
      const { app, db } = receipts.endpoints[sid]
      const before = cut.receipts.endpoints[sid]
      return receipts.generations[sid] === 2 && app.generation === 2 && db.generation === 2 &&
        app.sentOffset === before.app.sentOffset && db.sentOffset === before.db.sentOffset &&
        app.bytesFromLocal === before.app.bytesFromLocal && db.bytesToLocal === app.bytesFromLocal &&
        db.bytesFromLocal === before.db.bytesFromLocal && app.bytesToLocal === db.bytesFromLocal
    })
}

function validReleases({ sourceRelease, beforeDecisions, final, report }) {
  const { checkpoints: [cp], branches } = report.vmLineage
  return same(sourceRelease.receipts, sourceRelease.proof.receipts) &&
    released(cp.sourceProof, sourceRelease.proof, sourceRelease.readResult) &&
    same(final.source.proof, sourceRelease.proof) && report.proofs.branches.length === 3 &&
    beforeDecisions.length === 3 && beforeDecisions.every((b, i) => {
      const { matchedProof } = branches[i]
      const { released: done, readResult, releaseCount, releasedReadyT, ...proof } = matchedProof
      return done === true && readResult === b.readResult && releasedReadyT === 1 &&
        releaseCount === 1 && b.releaseCount === 1 && b.observerBalance === 1000 &&
        released(cp.sourceProof, b.proof, b.readResult) && same(proof, b.proof) &&
        same(report.proofs.branches[i], { branchId: b.branchId, state: 'decided', matchedProof })
    })
}

function validLineage({ report, active: { resources }, beforeDecisions }) {
  const { source, checkpoints: [cp], branches } = report.vmLineage
  const groups = [source, ...beforeDecisions]
  const machines = groups.flatMap(g => roles.map(role => g.vms[role]))
  const disks = groups.flatMap(g => roles.map(role => g.disks[role]))
  const networks = groups.map(g => g.network)
  const points = roles.map(role => cp.mapping[role].point)
  const frozen = roles.map(role => cp.mapping[role].disk)
  function covers(rows, ids) {
    return rows.length === ids.length && new Set(ids).size === ids.length &&
      ids.every(id => typeof id === 'string' && id && rows.some(row => row.id === id))
  }
  return groups.length === 4 && branches.length === 3 && new Set(branches.map(b => b.branchId)).size === 3 &&
    covers(resources.machines, machines) && resources.machines.every(m => m.phase === 'running') &&
    covers(resources.networks, networks) && covers(resources.points, points) &&
    covers(resources.disks, [...disks, ...frozen]) &&
    resources.disks.every(d => d.ready === true && d.frozen === frozen.includes(d.id)) &&
    same(report.run.source, source.vms) && roles.every(role => {
      const m = cp.mapping[role]
      return m.sourceVm === source.vms[role] && m.of === m.sourceVm &&
        resources.points.some(p => p.id === m.point && p.ready === true && p.of === m.sourceVm)
    }) && groups.every((g, i) => {
      const mapping = i === 0 ? cp.topology : branches[i - 1].mapping
      return mapping.network === g.network && same(mapping.vms, g.vms) && same(mapping.disks, g.disks) &&
        (i === 0 || (g.branchId && g.branchId === branches[i - 1].branchId &&
          same(g.points, mapping.points) && roles.every(role => g.points[role] === cp.mapping[role].point)))
    })
}

function validIsolation({ tests, ips, publicPorts, publicHosts }, lineage) {
  const expected = [lineage.source.ip, ...lineage.branches.map(b => b.mapping.ip)]
  return publicPorts === 0 && publicHosts === 0 && same(ips, expected) && new Set(ips).size === 4 &&
    tests.length === 8 && ips.every((_, i) => FRAMED_SESSIONS.every(app => {
      const test = tests.find(t => t.i === i && t.app === app)
      return same(test?.answers, ips.map((_, j) => i === j ? `group${i}` : 'TimeoutError'))
    }))
}

export function verifyF92(f, ok) {
  if (!f) return ok('F92 required artifact', false, 'missing F92-live-virtax-framed.json')
  // Report the failing invariant, never dump session data from a malformed proof.
  function check(name, validate) {
    try { ok(`F92 ${name}`, validate()) } catch { ok(`F92 ${name}`, false, 'malformed or missing field') }
  }
  check('live framed run', () => f.task === 'F92' && f.evidenceSource === 'live-virtax' &&
    f.ok === true && same(f.failures, []) && f.cleanup.destroyState === 'succeeded' &&
    f.cleanup.check.match === true && same(f.cleanup.unresolved, []) &&
    f.cleanup.publicPortsAfter === 0 && f.cleanup.publicHostsAfter === 0 &&
    [f.baseline, f.cleanup.after].every(s => ['machines', 'disks', 'networks', 'points'].every(k =>
      same(s.resources[k], []))))
  check('live lineage', () => validLineage(f))
  check('sealed frame and wait edge', () => validCut(f.sourceProof, f.report))
  check('four releases', () => validReleases(f))
  check('live isolation', () => validIsolation(f.isolation, f.report.vmLineage))
  check('live outcomes', () => {
    const { source, children } = f.final
    const idle = [f.sourceProof.blocker.backendPid, f.sourceProof.waiter.backendPid].map(pid =>
      ({ pid, state: 'idle', backendXid: null }))
    return source.balance === 1000 && source.edgeCount === 1 && children.length === 3 &&
      same(f.decisions.map(d => d.ending), ['a-commit-b-commit', 'a-rollback-b-commit', 'cancel-b-a-commit']) &&
      f.decisions.every((d, i) => {
        const child = children[i]
        const balance = [600, 700, 900][i]
        return d.branchId === f.beforeDecisions[i].branchId && d.branchId === child.branchId &&
          d.observer === balance && d.expectedBalance === balance && child.balance === balance &&
          d.sourceBalance === 1000 && d.sourceEdgeCount === 1 && d.graphEdgeCount === 0 &&
          child.graphEdgeCount === 0 && same(d.backends, idle) && same(child.backends, idle)
      })
  })
  check('live report', () => f.report.evidenceSource === 'live-virtax' && f.report.run.transport === 'framed' &&
    f.report.run.proofVersion === 2 && f.report.outcomes.source.observer === 1000 &&
    f.report.outcomes.branches.length === 3 && f.report.outcomes.branches.every((b, i) =>
      b.branchId === f.decisions[i].branchId && b.decision === f.decisions[i].ending &&
      b.finalObserver === f.decisions[i].observer && b.match === true))
}
