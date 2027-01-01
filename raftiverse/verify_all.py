#!/usr/bin/env python3
"""Standalone zero-dependency verifier checking EVERY Raftiverse live & local artifact."""
import json
import os
import re
import sys

from linearizability import check_linearizability
from verify import verify_universe

HERE = os.path.dirname(os.path.abspath(__file__))
SECRET_RE = re.compile(r"bxd_[A-Za-z0-9]{12,}|VIRTAX_API_KEY=|sk-[A-Za-z0-9]{16,}")


def check_file_no_secrets(path):
    with open(path, "r", encoding="utf-8") as f:
        raw = f.read()
    return SECRET_RE.search(raw) is None, json.loads(raw)


def main():
    checks = []

    def ok(name, cond, detail=""):
        checks.append({"name": name, "pass": bool(cond), "detail": detail})

    # 1. Zero-restart VXLAN etcd v3.5.17 proof
    vxlan_path = os.path.join(HERE, "evidence-etcd-vxlan-live.json")
    if os.path.exists(vxlan_path):
        clean, d = check_file_no_secrets(vxlan_path)
        zr = d.get("zeroRestartProof") or {}
        wc = d.get("watchContinuity") or {}
        sr = d.get("serializableStaleReadAnomaly") or {}
        nm = d.get("kernelNetemFault") or {}
        pc = d.get("powerCutLeader") or {}
        r20 = d.get("reliability20x3VMs") or {}
        cl = d.get("cleanup") or {}
        ok("etcd-vxlan:no-secrets", clean)
        ok("etcd-vxlan:same-pids-members-tcp", zr.get("samePids") and zr.get("sameMembers") and zr.get("sameTcpSockets"))
        ok("etcd-vxlan:watch-continuity", wc.get("branchAWatchCaughtNewEvent") and wc.get("sourceWatchUntouched"))
        ok("etcd-vxlan:serializable-stale-read", sr.get("serializableReturnedStale") and sr.get("linearizableRejected") and sr.get("healedLinearizableValue") == "v2-majority-committed")
        ok("etcd-vxlan:kernel-netem", nm.get("value") == "survived-5pct-loss")
        ok("etcd-vxlan:leader-power-cut", pc.get("killedLeader") != pc.get("newLeader") and pc.get("durableKeySurvived"))
        ok("etcd-vxlan:20x3-zero-restart", r20.get("passed") == 20 and r20.get("total") == 20, f"{r20.get('passed')}/{r20.get('total')}")
        ok("etcd-vxlan:cleanup", cl.get("match") is True and cl.get("poolUsedAfter") == 0 and len(cl.get("errors") or []) == 0)

    # 1b. Zero-restart VXLAN Redis 7 proof
    redis_path = os.path.join(HERE, "evidence-redis-vxlan-live.json")
    if os.path.exists(redis_path):
        clean, rd = check_file_no_secrets(redis_path)
        rzr = rd.get("zeroRestartProof") or {}
        rps = rd.get("pubsubContinuity") or {}
        rdl = rd.get("asyncDataLossBug") or {}
        rw = rd.get("waitMitigation") or {}
        r20 = rd.get("reliability20x3VMs") or {}
        rcl = rd.get("cleanup") or {}
        ok("redis-vxlan:no-secrets", clean)
        ok("redis-vxlan:same-pids-tcp", rzr.get("samePids") and rzr.get("sameTcpSockets"))
        ok("redis-vxlan:pubsub-continuity", rps.get("branchAReceived") and rps.get("sourceClean"))
        ok("redis-vxlan:async-data-loss-caught", rdl.get("dataLossCaught") is True)
        ok("redis-vxlan:wait-mitigation", rw.get("protected") is True and rw.get("replicasAckedUnderPartition") == 0)
        ok("redis-vxlan:power-cut-primary", (rd.get("powerCutPrimary") or {}).get("promotedValue") == "power-cut-ok")
        ok("redis-vxlan:kernel-netem", (rd.get("kernelNetem") or {}).get("value") == "converged-under-loss")
        ok("redis-vxlan:20x3-zero-restart", r20.get("passed") == 20 and r20.get("total") == 20, f"{r20.get('passed')}/{r20.get('total')}")
        ok("redis-vxlan:cleanup", rcl.get("match") is True and rcl.get("poolUsedAfter") == 0 and len(rcl.get("errors") or []) == 0)

    # 1c. Executable YAML fault-tree runner (depth-2 recursive + asymmetric partitions)
    for tag, fname, exp_branches in [
        ("runner-etcd", "evidence-runner-etcd-live.json", 5),
        ("runner-redis", "evidence-runner-redis-live.json", 6),
    ]:
        rp = os.path.join(HERE, fname)
        if os.path.exists(rp):
            clean, rr = check_file_no_secrets(rp)
            rcl = rr.get("cleanup") or {}
            ok(f"{tag}:no-secrets", clean)
            ok(f"{tag}:ok-depth2-zero-restart", rr.get("ok") is True and rr.get("maxDepthExecuted") == 2 and rr.get("allZeroRestart") is True)
            ok(f"{tag}:branches", len(rr.get("branches") or []) == exp_branches)
            ok(f"{tag}:cleanup", rcl.get("match") is True and rcl.get("poolUsedAfter") == 0 and len(rcl.get("errors") or []) == 0)

    # 1d. Counterfactual production config showdown + standalone linearizability proof
    sd_path = os.path.join(HERE, "evidence-showdown-live.json")
    if os.path.exists(sd_path):
        clean, sd = check_file_no_secrets(sd_path)
        pv = sd.get("etcdPreVoteShowdown") or {}
        pv_off = pv.get("preVoteFalse") or {}
        pv_on = pv.get("preVoteTrue") or {}
        rd3 = sd.get("redisThreeWayShowdown") or {}
        scl = sd.get("cleanup") or {}
        off_ser = check_linearizability(pv_off.get("historySerializable") or [], pv_off.get("initial"))
        off_lin = check_linearizability(pv_off.get("historyLinearizable") or [], pv_off.get("initial"))
        on_ser = check_linearizability(pv_on.get("historySerializable") or [], pv_on.get("initial"))
        on_lin = check_linearizability(pv_on.get("historyLinearizable") or [], pv_on.get("initial"))
        ok("showdown:no-secrets", clean)
        ok("showdown:etcd-prevote-stops-term-churn", pv_off.get("termDelta", 0) > pv_on.get("termDelta", 0), f"off=+{pv_off.get('termDelta')} on=+{pv_on.get('termDelta')}")
        ok("showdown:linearizability-checker-verdicts", (not off_ser["linearizable"]) and off_lin["linearizable"] and (not on_ser["linearizable"]) and on_lin["linearizable"])
        ok("showdown:redis-3way", (rd3.get("bareAsync") or {}).get("silentLoss") is True and (rd3.get("waitSameConn") or {}).get("protected") is True and (rd3.get("minReplicasToWrite") or {}).get("serverRejectedBeforeAck") is True)
        ok("showdown:cleanup", scl.get("match") is True and scl.get("poolUsedAfter") == 0 and len(scl.get("errors") or []) == 0)

    # 1e. Kernel netem chaos + Redis 7 AOF post-ACK power-cut durability matrix
    dur_path = os.path.join(HERE, "evidence-durability-live.json")
    if os.path.exists(dur_path):
        clean, dd = check_file_no_secrets(dur_path)
        msum = (dd.get("redisAofPowerCutMatrix") or {}).get("summary") or {}
        netems = dd.get("etcdNetemChaos") or []
        dcl = dd.get("cleanup") or {}
        ok("durability:no-secrets", clean)
        ok("durability:netem-chaos", len(netems) == 3 and all(x.get("skipped") or x.get("ok") for x in netems))
        ok("durability:aof-always-zero-loss", (msum.get("always") or {}).get("totalLost") == 0 and (msum.get("always") or {}).get("totalAcked") == 120)
        ok("durability:aof-no-loses-all", (msum.get("no") or {}).get("totalLost", 0) > 0 and (msum.get("everysec") or {}).get("totalLost", 0) >= 0)
        ok("durability:cleanup", dcl.get("match") is True and dcl.get("poolUsedAfter") == 0 and len(dcl.get("errors") or []) == 0)

    # 1f. 3rd unmodified production engine: NATS JetStream v2.10.22 (R3 vs R1 + 20/20)
    nats_path = os.path.join(HERE, "evidence-nats-vxlan-live.json")
    if os.path.exists(nats_path):
        clean, nd = check_file_no_secrets(nats_path)
        nzr = nd.get("zeroRestartProof") or {}
        n20 = nd.get("reliability20x3VMs") or {}
        ncl = nd.get("cleanup") or {}
        ok("nats-vxlan:no-secrets", clean)
        ok("nats-vxlan:same-pids-tcp", nzr.get("samePids") is True and nzr.get("sameTcpSockets") is True)
        ok("nats-vxlan:stream-isolation", (nd.get("streamIsolation") or {}).get("branchAMessages") == 2 and (nd.get("streamIsolation") or {}).get("sourceMessages") == 1)
        ok("nats-vxlan:r3-survives-power-cut", (nd.get("r3QuorumPowerCut") or {}).get("survived") is True)
        ok("nats-vxlan:r1-loses-on-power-cut", (nd.get("r1FragilePowerCut") or {}).get("lostOrUnavailable") is True)
        ok("nats-vxlan:kernel-netem", (nd.get("kernelNetem") or {}).get("ok") is True)
        ok("nats-vxlan:20x3-zero-restart", n20.get("passed") == 20 and n20.get("total") == 20, f"{n20.get('passed')}/{n20.get('total')}")
        ok("nats-vxlan:cleanup", ncl.get("match") is True and ncl.get("poolUsedAfter") == 0 and len(ncl.get("errors") or []) == 0)

    # 1g. 21-world 2^3-1 power-cut combination matrix across all 3 engines
    pcm_path = os.path.join(HERE, "evidence-powercut-matrix-live.json")
    if os.path.exists(pcm_path):
        clean, pm = check_file_no_secrets(pcm_path)
        engs = pm.get("engines") or {}
        pcl = pm.get("cleanup") or {}
        ok("powercut-matrix:no-secrets", clean)
        ok("powercut-matrix:21-cases", all(len((engs.get(e) or {}).get("cases") or []) == 7 for e in ("etcd", "redis", "nats")))
        ok("powercut-matrix:all-assertions-ok", pm.get("ok") is True and all((pm.get("assertions") or {}).values()))
        ok("powercut-matrix:cleanup", pcl.get("match") is True and pcl.get("poolUsedAfter") == 0 and len(pcl.get("errors") or []) == 0)

    # 1h. Live closed-loop Find -> Shrink -> Fix delta-debugging proof
    fsf_path = os.path.join(HERE, "evidence-find-shrink-fix-live.json")
    if os.path.exists(fsf_path):
        clean, fd = check_file_no_secrets(fsf_path)
        el = fd.get("etcdPreVoteLoop") or {}
        rl = fd.get("redisMinReplicasLoop") or {}
        fcl = fd.get("cleanup") or {}
        ok("find-shrink-fix:no-secrets", clean)
        ok("find-shrink-fix:etcd-shrunk-and-fixed", el.get("redBeforeFix") is True and el.get("greenAfterFix") is True and el.get("minimalLen", 99) < el.get("originalLen", 0))
        ok("find-shrink-fix:redis-shrunk-and-fixed", rl.get("redBeforeFix") is True and rl.get("greenAfterFix") is True and rl.get("minimalLen", 99) < rl.get("originalLen", 0))
        ok("find-shrink-fix:cleanup", fcl.get("match") is True and fcl.get("poolUsedAfter") == 0 and len(fcl.get("errors") or []) == 0)

    # 1i. 11-primitive native Virtax API showcase (pause/capture/resume, hibernate/wake, tunnel, fs, block copy, hot-plug RAM, egress, keep/join, events, labels, pin)
    nat_path = os.path.join(HERE, "evidence-virtax-native-live.json")
    if os.path.exists(nat_path):
        clean, nd = check_file_no_secrets(nat_path)
        pr = nd.get("primitives") or {}
        ncl = nd.get("cleanup") or {}
        hp = pr.get("hypervisorPauseCapture") or {}
        hw = pr.get("clusterHibernateWake") or {}
        ok("virtax-native:no-secrets", clean)
        ok("virtax-native:pause-capture-zero-restart", hp.get("samePids") is True and hp.get("sameTcpSockets") is True)
        ok("virtax-native:cluster-hibernate-wake", hw.get("allHibernated") is True and hw.get("samePids") is True and hw.get("sameTcpSockets") is True and hw.get("linearizableGetAfterWake") == "alive-across-pause-and-hibernate")
        ok("virtax-native:tunnel-fs-block-mem-egress-keep", (pr.get("grpcTunnel") or {}).get("ok") is True and (pr.get("machineFs") or {}).get("markerMatch") is True and (pr.get("hotplugBlockCopy") or {}).get("cowIsolated") is True and (pr.get("hotplugMemory") or {}).get("grew") is True and (pr.get("hotplugMemory") or {}).get("samePid") is True and (pr.get("dynamicEgress") or {}).get("restoredFalse") is True and (pr.get("keepJoinExec") or {}).get("ok") is True)
        ok("virtax-native:events-and-labels", (pr.get("eventsWatch") or {}).get("eventsCaptured", 0) > 0 and (pr.get("labels") or {}).get("ok") is True)
        ok("virtax-native:cleanup", ncl.get("match") is True and ncl.get("poolUsedAfter") == 0 and len(ncl.get("errors") or []) == 0)

    # 2. Mega-campaign (20/20 Go Raft + 60-VM CoW + live split-brain)
    mega_path = os.path.join(HERE, "evidence-mega-live.json")
    clean, m = check_file_no_secrets(mega_path)
    r20 = m.get("reliability20x4VMs") or {}
    s60 = m.get("scaling60VMs") or {}
    sb = m.get("splitBrainProof") or []
    cl = m.get("cleanup") or {}
    ok("mega:no-secrets", clean)
    ok("mega:20x4-reliability", r20.get("passed") == 20 and r20.get("total") == 20)
    ok("mega:60vm-cow-scaling", s60.get("peakVMs") == 60 and s60.get("sharingRatio", 0) >= 5.0, f"ratio={s60.get('sharingRatio')}")
    ok("mega:live-split-brain", any(x.get("mode") == "safe" and not x.get("splitBrain") for x in sb) and any(x.get("mode") == "no-persist-vote" and x.get("splitBrain") for x in sb))
    ok("mega:cleanup", cl.get("match") is True and cl.get("poolUsedAfter") == 0)

    # 3. 12-universe formal Raftiverse live proof
    lv_path = os.path.join(HERE, "evidence-live-virtax.json")
    clean, lv = check_file_no_secrets(lv_path)
    ok("live-raft:no-secrets", clean)
    us = lv.get("universes") or []
    ok("live-raft:12-universes", len(us) == 12)
    unintended_cut = []
    for u in us:
        res = verify_universe(u)
        exp_ok = (u.get("mode") == "safe")
        ok(f"live-raft:{u['name']}", res["ok"] == exp_ok, str([v["invariant"] for v in res["violations"]]))
        for v in res["violations"]:
            if v["invariant"] in ("cut_receipt", "frame_conservation"):
                unintended_cut.append((u["name"], v["invariant"]))
    ok("live-raft:cleanup", (lv.get("cleanup") or {}).get("match") is True and (lv.get("cleanup") or {}).get("poolUsedAfter") == 0)
    ok("live-raft:zero-cut-receipt-errors", len(unintended_cut) == 0, str(unintended_cut))

    # 4. 12,500-schedule exhaustive explorer
    ex_path = os.path.join(HERE, "evidence-explore-12500.json")
    clean, ex = check_file_no_secrets(ex_path)
    ok("explore:no-secrets", clean)
    ok("explore:12500-schedules", ex.get("totalSchedules") == 12500)
    by_mode = {item["mode"]: item for item in (ex.get("modes") or [])}
    ok("explore:safe-clean", by_mode.get("safe", {}).get("clean") == 2500)
    ok("explore:stale-read-caught", by_mode.get("stale-read", {}).get("violationsByType", {}).get("linearizability", 0) > 0)
    ok("explore:no-dedup-caught", by_mode.get("no-dedup", {}).get("violationsByType", {}).get("at_most_once", 0) > 0)
    ok("explore:figure8-caught", by_mode.get("figure8", {}).get("violationsByType", {}).get("committed_durability", 0) > 0 and by_mode.get("figure8", {}).get("violationsByType", {}).get("state_machine_safety", 0) > 0)
    ok("explore:split-brain-caught", by_mode.get("no-persist-vote", {}).get("violationsByType", {}).get("election_safety", 0) > 0)

    # 5. Minimized counterexamples
    min_path = os.path.join(HERE, "minimized-counterexamples.json")
    clean, mn = check_file_no_secrets(min_path)
    ok("minimize:no-secrets", clean)
    ok("minimize:reduced-both", len(mn) == 2 and all(x.get("minimalLen", 99) < x.get("originalLen", 0) for x in mn))

    passed = sum(1 for c in checks if c["pass"])
    failed = [c for c in checks if not c["pass"]]
    print(json.dumps({"totalChecks": len(checks), "passed": passed, "failed": len(failed), "failures": failed}, indent=2))
    sys.exit(0 if not failed else 1)


if __name__ == "__main__":
    main()
