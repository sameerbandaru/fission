import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const SHA256_RE = /^[0-9a-f]{64}$/

export function verifyF94(rootDir, ok) {
  const readJson = rel => {
    try {
      return JSON.parse(readFileSync(join(rootDir, rel), 'utf8'))
    } catch {
      return null
    }
  }
  const readText = rel => {
    try {
      return readFileSync(join(rootDir, rel), 'utf8')
    } catch {
      return null
    }
  }

  // 1. F94-A: 10x live unmodified PostgreSQL 15 + psql eBPF ReadyForQuery(T) cuts + hold_vs_inject + caller kill -9
  const f94a = readJson('docs/evidence/F94-A-live-ebpf-pg15-10x.json')
  try {
    if (!f94a || f94a.id !== 'F94-A') {
      ok('F94-A live eBPF PG15 10x trials', false, 'missing or invalid F94-A-live-ebpf-pg15-10x.json')
      ok('F94-A hold-vs-inject negative proofs', false, 'missing F94-A')
      ok('F94-A caller kill -9 resilience', false, 'missing F94-A')
    } else {
      const trials = f94a.trials ?? []
      const allTrialsValid = trials.length === 10 && f94a.trial_count === 10 && f94a.passed_trials === 10 &&
        String(f94a.cluster_version ?? '').includes('rules 17') &&
        trials.every(t => {
          const cut = t.cut_proof
          const members = cut?.members ?? []
          if (members.length !== 3) return false
          // Recompute strict temporal overlap directly from raw per-member timestamps (never trust summary booleans alone!)
          const maxStill = Math.max(...members.map(m => Number(m.stilled_at_us)))
          const minResume = Math.min(...members.map(m => Number(m.resumed_at_us)))
          const recomputedOverlap = minResume - maxStill
          const tf = cut?.triggered_frame
          const br = t.branches ?? {}
          return t.zero_vxlan === true &&
            Array.isArray(t.unmodified_binaries) &&
            t.unmodified_binaries.includes('postgres-15') &&
            t.unmodified_binaries.includes('psql') &&
            cut.strict_overlap === true &&
            Number.isFinite(recomputedOverlap) && recomputedOverlap > 0 &&
            recomputedOverlap === cut.overlap_us &&
            cut.source_reinjected >= 1 &&
            tf?.payload_tail_hex === '5a0000000554' &&
            SHA256_RE.test(tf?.payload_sha256 ?? '') &&
            br.commit_both?.observer_balance === 600 && br.commit_both?.same_psql_pid === true &&
            br.rollback_a?.observer_balance === 700 &&
            br.cancel_b_commit_a?.observer_balance === 900 &&
            t.source_observer_before === 1000 && t.source_observer_after === 1000
        })
      ok('F94-A live eBPF PG15 10x trials', allTrialsValid,
        allTrialsValid ? '' : `trials=${trials.length}`)

      const holdTrials = trials.filter(t => t.branches?.hold_vs_inject)
      const holdValid = holdTrials.length >= 2 && holdTrials.every(t => {
        const h = t.branches.hold_vs_inject
        return h.before_inject_last_line !== '900' &&
          h.after_inject_last_line === '900' &&
          Number(h.retransmits_dropped_by_ebpf) > 0 &&
          Number(h.injected_frames) >= 1 &&
          h.final_observer_balance === 600
      })
      ok('F94-A hold-vs-inject negative proofs', holdValid,
        holdValid ? '' : `holdTrials=${holdTrials.length}`)

      const k9 = f94a.caller_kill9_proof
      const k9Phases = Object.values(k9?.machine_phases_after_timeout ?? {})
      const k9Pts = Object.values(k9?.point_states_after_timeout ?? {})
      const k9Valid = k9?.client_sigkill_exit_code === -9 &&
        k9.all_machines_running_and_responsive === true &&
        k9Phases.length === 3 && k9Phases.every(ph => ph === 'running') &&
        k9Pts.length === 3 && k9Pts.every(p => p.ready === false) &&
        k9.ebpf_gate_cleared === true
      ok('F94-A caller kill -9 resilience', k9Valid,
        k9Valid ? '' : JSON.stringify(k9 ?? null))
    }
  } catch (err) {
    ok('F94-A live eBPF PG15 10x trials', false, err.message)
  }

  // 2. F94-BC: Unmodified Redis 7 in-flight RESP wire-frame counterfactual + etcd v3.5.17 zero-VXLAN eBPF + F94-C burst telemetry
  const f94bc = readJson('docs/evidence/F94-BC-live-ebpf-redis-etcd.json')
  try {
    const rd = f94bc?.redis_wire_counterfactual
    const et = f94bc?.etcd_zero_vxlan_ebpf
    const tel = f94bc?.telemetry_burst_fix

    const rdValid = f94bc?.id === 'F94-BC' &&
      String(f94bc.cluster_version ?? '').includes('rules 17') &&
      rd?.zero_vxlan === true && rd.same_pids === true && rd.same_tcp_sockets === true &&
      Array.isArray(rd.tcp_sockets) && rd.tcp_sockets.length >= 2 &&
      rd.strict_overlap === true && Number(rd.overlap_us) > 0 &&
      SHA256_RE.test(rd.triggered_frame?.payload_sha256 ?? '') &&
      String(rd.triggered_frame?.payload_ascii_preview ?? '').includes('wire:critical') &&
      rd.branch_deliver_powercut?.survived === true &&
      rd.branch_deliver_powercut?.value_after_failover === 'captured-in-flight' &&
      rd.branch_drop_ebpf_powercut?.lost === true &&
      rd.branch_drop_ebpf_powercut?.value_after_failover === '' &&
      Number(rd.branch_drop_ebpf_powercut?.ebpf_packets_dropped) > 0
    ok('F94-B Redis in-flight wire counterfactual', rdValid)

    const sockCount = Object.values(et?.peer_tcp_sockets_preserved ?? {})
      .reduce((acc, arr) => acc + (Array.isArray(arr) ? arr.length : 0), 0)
    const part = et?.ebpf_asymmetric_partition
    const etValid = et?.zero_vxlan === true && et.same_pids === true && et.same_tcp_sockets === true &&
      sockCount >= 24 && et.strict_overlap === true && Number(et.overlap_us) > 0 &&
      et.pre_fork_watch_received_fork1 === true && et.source_untouched === true &&
      Number(part?.term_after_reelection) > Number(part?.term_before) &&
      Number(part?.ebpf_packets_dropped_total) > 0 &&
      part?.ebpf_packets_dropped_total === Number(part?.ebpf_packets_dropped_out) + Number(part?.ebpf_packets_dropped_in) &&
      part?.stale_serializable_read_missed_new_write === true &&
      part?.linearizable_read_rejected === true
    ok('F94-B etcd zero-VXLAN + eBPF partition', etValid)

    const telValid = tel?.detected_burst_under_1s === true &&
      Number(tel.sample_delay_ms) <= 1000 &&
      Number(tel.memory_used_burst_6_forks_bytes) > Number(tel.memory_used_before_bytes) &&
      Number(tel.memory_delta_burst_mib) > 100
    ok('F94-C burst memory telemetry fix', telValid)
  } catch (err) {
    ok('F94-BC Redis/etcd/telemetry', false, err.message)
  }

  // 3. F94-D: Rust unit test log (1,269 virtax-cluster + cut::tests) & reproducible v0.1.30 patch integrity
  const rustLog = readText('docs/evidence/F94-D-rust-tests.txt')
  const patchText = readText('virtax-fork/virtax-v0.1.30-fission-rules17.patch')
  const rustValid = Boolean(rustLog) &&
    rustLog.includes('test apply::fission_rules17_tests::isolated_networks_allow_same_cidr_on_distinct_vnis_without_fabric ... ok') &&
    rustLog.includes('test apply::fission_rules17_tests::grouped_points_settle_ready_atomically_and_fail_together ... ok') &&
    rustLog.includes('test cut::tests::finalize_ipv4_transport_checksums_computes_valid_ip_and_tcp_sums ... ok') &&
    /test result: ok\. 1269 passed; 0 failed/.test(rustLog) &&
    !/[1-9]\d* failed/.test(rustLog)
  ok('F94-D Virtax Rust 1,269-test suite', rustValid)

  const patchLines = patchText ? patchText.split('\n') : []
  const patchFiles = patchLines.filter(line => line.startsWith('diff --git ')).length
  const patchAdded = patchLines.filter(line => line.startsWith('+') && !line.startsWith('+++')).length
  const patchDeleted = patchLines.filter(line => line.startsWith('-') && !line.startsWith('---')).length
  const patchValid = Boolean(patchText) &&
    !patchText.includes('\r') &&
    patchFiles === 43 && patchAdded === 2752 && patchDeleted === 39 &&
    patchText.includes('diff --git a/worker/ebpf/src/cut.rs b/worker/ebpf/src/cut.rs') &&
    patchText.includes('VIRTAX_CUT_GATES') &&
    patchText.includes('VIRTAX_CUT_RING') &&
    patchText.includes('VIRTAX_LINK_FAULTS') &&
    patchText.includes('CaptureGroup') &&
    patchText.includes('SEVENTEENTH') &&
    patchText.includes('finalize_ipv4_transport_checksums')
  ok('F94 Virtax v0.1.30 patch completeness', patchValid,
    patchValid ? '' : `files=${patchFiles} +${patchAdded} -${patchDeleted} crlf=${Boolean(patchText?.includes('\r'))}`)
}
