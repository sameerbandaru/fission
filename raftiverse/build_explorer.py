#!/usr/bin/env python3
"""Build a unified offline judge replay dashboard embedding ALL Raftiverse live evidence."""
import json
import os
import sys
from pathlib import Path

from verify import verify_universe

HERE = os.path.dirname(os.path.abspath(__file__))


def load_json(path):
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def main():
    check = sys.argv[1:] == ['--check']
    src = sys.argv[1] if len(sys.argv) > 1 and not check else os.path.join(HERE, "evidence-live-virtax.json")
    out_html = sys.argv[2] if len(sys.argv) > 2 else os.path.join(HERE, "explorer-live.html")
    data = load_json(src)
    if not data:
        raise SystemExit(f"missing {src}")

    print(f"=== Raftiverse Formal Verification ({data.get('evidenceSource')}) ===")
    print(f"Build: {data.get('build')} | Peak VMs: {data.get('peakLiveVMs')} | Cleanup match: {data.get('cleanup', {}).get('match')}")
    all_expected = True
    for u in data.get("universes") or []:
        res = verify_universe(u)
        u["verify"] = res
        expected_ok = (u.get("mode") == "safe")
        flag = "OK  " if res["ok"] == expected_ok else "WARN"
        if res["ok"] != expected_ok:
            all_expected = False
        invs = sorted(set(v["invariant"] for v in res["violations"]))
        print(f"  [{flag}] {u['name']:34s} mode={u['mode']:10s} ok={str(res['ok']):5s} violations={invs}")

    # Attach optional companion live suites for unified explorer view
    data["mega"] = load_json(os.path.join(HERE, "evidence-mega-live.json"))
    data["etcdVxlan"] = load_json(os.path.join(HERE, "evidence-etcd-vxlan-live.json"))
    data["redisVxlan"] = load_json(os.path.join(HERE, "evidence-redis-vxlan-live.json"))
    data["natsVxlan"] = load_json(os.path.join(HERE, "evidence-nats-vxlan-live.json"))
    data["runnerEtcd"] = load_json(os.path.join(HERE, "evidence-runner-etcd-live.json"))
    data["runnerRedis"] = load_json(os.path.join(HERE, "evidence-runner-redis-live.json"))
    data["showdown"] = load_json(os.path.join(HERE, "evidence-showdown-live.json"))
    data["durability"] = load_json(os.path.join(HERE, "evidence-durability-live.json"))
    data["powercutMatrix"] = load_json(os.path.join(HERE, "evidence-powercut-matrix-live.json"))
    data["findShrinkFix"] = load_json(os.path.join(HERE, "evidence-find-shrink-fix-live.json"))
    data["virtaxNative"] = load_json(os.path.join(HERE, "evidence-virtax-native-live.json"))
    data["explore"] = load_json(os.path.join(HERE, "evidence-explore-12500.json"))
    data["minimized"] = load_json(os.path.join(HERE, "minimized-counterexamples.json"))

    verified_json = os.path.splitext(src)[0] + "-verified.json"
    verified = json.dumps(data, indent=2)

    tmpl_path = os.path.join(HERE, "explorer.html")
    with open(tmpl_path, "r", encoding="utf-8") as f:
        html = f.read()

    marker_start = '<script id="embedded-data" type="application/json">'
    marker_end = "</script>"
    s_idx = html.index(marker_start) + len(marker_start)
    e_idx = html.index(marker_end, s_idx)
    safe_json = json.dumps(data).replace("</", "<\\/")
    rendered = html[:s_idx] + safe_json + html[e_idx:]
    for target, content in [(Path(verified_json), verified), (Path(out_html), rendered)]:
        if check:
            if not target.is_file() or target.read_text(encoding='utf-8') != content:
                raise SystemExit(f'Stale or missing {target.name}; run python raftiverse/build_explorer.py')
        else:
            target.write_text(content, encoding='utf-8')
    print(f"{'Checked' if check else 'Wrote'} {verified_json} and {out_html} (all_expected={all_expected})")
    sys.exit(0 if all_expected else 1)


if __name__ == "__main__":
    main()
