#!/usr/bin/env python3
"""Run standalone formal verification on a Raftiverse report and embed it into explorer.html."""
import json
import os
import sys

from verify import verify_universe

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 raftiverse/build_explorer.py <raftiverse-live-virtax.json> [out.html]", file=sys.stderr)
        sys.exit(2)
    src = sys.argv[1]
    out_html = sys.argv[2] if len(sys.argv) > 2 else os.path.join(HERE, "explorer.html")
    with open(src, "r", encoding="utf-8") as f:
        data = json.load(f)

    verified = []
    print(f"=== Raftiverse Formal Verification ({data.get('evidenceSource')}) ===")
    print(f"Build: {data.get('build')} | Peak VMs: {data.get('peakLiveVMs')} | Cleanup match: {data.get('cleanup', {}).get('match')}")
    all_expected = True
    for u in data.get("universes") or []:
        res = verify_universe(u)
        u["verify"] = res
        verified.append(res)
        expected_ok = (u.get("mode") == "safe")
        flag = "OK  " if res["ok"] == expected_ok else "WARN"
        if res["ok"] != expected_ok:
            all_expected = False
        invs = sorted(set(v["invariant"] for v in res["violations"]))
        print(f"  [{flag}] {u['name']:34s} mode={u['mode']:10s} ok={str(res['ok']):5s} violations={invs}")

    # Persist verified JSON back beside source if desired
    verified_json = os.path.splitext(src)[0] + "-verified.json"
    with open(verified_json, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

    tmpl_path = os.path.join(HERE, "explorer.html")
    with open(tmpl_path, "r", encoding="utf-8") as f:
        html = f.read()

    # Replace embedded-data script payload safely
    marker_start = '<script id="embedded-data" type="application/json">'
    marker_end = "</script>"
    s_idx = html.index(marker_start) + len(marker_start)
    e_idx = html.index(marker_end, s_idx)
    safe_json = json.dumps(data).replace("</", "<\\/")
    out = html[:s_idx] + safe_json + html[e_idx:]
    with open(out_html, "w", encoding="utf-8") as f:
        f.write(out)
    print(f"Wrote {verified_json} and {out_html} (all_expected={all_expected})")
    sys.exit(0 if all_expected else 1)


if __name__ == "__main__":
    main()
