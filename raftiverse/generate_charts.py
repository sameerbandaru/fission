#!/usr/bin/env python3
"""Generate publication-grade offline SVG charts from live Raftiverse evidence."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def write_scaling_svg(mega, out_path):
    waves = mega["scaling60VMs"]["waves"]
    w, h = 820, 380
    pad_l, pad_r, pad_t, pad_b = 70, 70, 56, 56
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
    max_vms = max(x["vms"] for x in waves)
    max_ram = max(x["logicalRamMiB"] for x in waves)
    max_pool = max(x["poolUsedMiB"] for x in waves)
    scale_y = max(max_ram, max_pool) * 1.1

    def sx(vms):
        return pad_l + (vms / max_vms) * pw

    def sy(mib):
        return pad_t + ph - (mib / scale_y) * ph

    logical_pts = " ".join(f"{sx(x['vms']):.1f},{sy(x['logicalRamMiB']):.1f}" for x in waves)
    pool_pts = " ".join(f"{sx(x['vms']):.1f},{sy(x['poolUsedMiB']):.1f}" for x in waves)
    real_pts = " ".join(f"{sx(x['vms']):.1f},{sy(max(0, x['realRamDeltaMiB'])):.1f}" for x in waves)

    grid = []
    for i in range(5):
        v = scale_y * i / 4
        y = sy(v)
        grid.append(f'<line x1="{pad_l}" y1="{y:.1f}" x2="{w-pad_r}" y2="{y:.1f}" stroke="#263145" stroke-dasharray="4 4"/>')
        grid.append(f'<text x="{pad_l-8}" y="{y+4:.1f}" fill="#8ea0b8" font-size="11" text-anchor="end">{v/1024:.1f}G</text>')

    xlabels = []
    for x in waves:
        px = sx(x["vms"])
        xlabels.append(f'<text x="{px:.1f}" y="{h-pad_b+20}" fill="#8ea0b8" font-size="11" text-anchor="middle">{x["vms"]}</text>')

    ratio = mega["scaling60VMs"]["sharingRatio"]
    peak = mega["scaling60VMs"]["peakVMs"]
    real = mega["scaling60VMs"]["realRamDeltaMiB"]
    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" font-family="ui-sans-serif, system-ui, sans-serif">
  <rect width="{w}" height="{h}" rx="12" fill="#0d111a"/>
  <text x="{pad_l}" y="28" fill="#e6edf7" font-size="16" font-weight="700">Raftiverse Live CoW Scaling — {peak} MicroVMs ({peak//4} × 4-VM Go Raft Clusters)</text>
  <text x="{pad_l}" y="46" fill="#8ea0b8" font-size="12">Virtax 0.1.21 · Real Linux MemAvailable: {real:.0f} MiB vs {peak*256} MiB logical ({ratio}× shared) · poolUsed returns to 0</text>
  {"".join(grid)}
  {"".join(xlabels)}
  <text x="{w/2:.1f}" y="{h-14}" fill="#8ea0b8" font-size="12" text-anchor="middle">Simultaneous Live Virtax MicroVMs</text>
  <polyline fill="none" stroke="#64748b" stroke-width="2" stroke-dasharray="6 4" points="{logical_pts}"/>
  <polyline fill="none" stroke="#a855f7" stroke-width="2.5" points="{pool_pts}"/>
  <polyline fill="none" stroke="#34d399" stroke-width="3" points="{real_pts}"/>
  {"".join(f'<circle cx="{sx(x["vms"]):.1f}" cy="{sy(max(0, x["realRamDeltaMiB"])):.1f}" r="4" fill="#34d399"/>' for x in waves)}
  <g font-size="11" fill="#e6edf7">
    <line x1="{pad_l+10}" y1="{pad_t+14}" x2="{pad_l+32}" y2="{pad_t+14}" stroke="#64748b" stroke-width="2" stroke-dasharray="5 3"/>
    <text x="{pad_l+38}" y="{pad_t+18}">Logical RAM (256 MiB/VM)</text>
    <line x1="{pad_l+10}" y1="{pad_t+32}" x2="{pad_l+32}" y2="{pad_t+32}" stroke="#a855f7" stroke-width="2.5"/>
    <text x="{pad_l+38}" y="{pad_t+36}">Virtax poolUsed (CoW disks)</text>
    <line x1="{pad_l+10}" y1="{pad_t+50}" x2="{pad_l+32}" y2="{pad_t+50}" stroke="#34d399" stroke-width="3"/>
    <text x="{pad_l+38}" y="{pad_t+54}">Real Host RAM (/proc/meminfo MemAvailable delta)</text>
  </g>
</svg>'''
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(svg)


def write_cold_warm_svg(mega, out_path):
    w, h = 760, 290
    pad_l, pad_r, pad_t, pad_b = 185, 60, 56, 48
    pw = w - pad_l - pad_r
    cold = mega["cold4VmMs"]
    pause = mega["capturePause4VmMs"]
    rs = mega["reliability20x4VMs"]["restoreStats"]
    bars = [
        ("Cold 4-VM cluster boot", cold, "#f87171"),
        ("Parallel 4-VM capture pause", pause, "#fbbf24"),
        ("Forked 4-VM restore p99 (n=20)", rs["p99Ms"], "#a855f7"),
        ("Forked 4-VM restore p95 (n=20)", rs["p95Ms"], "#60a5fa"),
        ("Forked 4-VM restore median (n=20)", rs["medianMs"], "#34d399"),
    ]
    max_v = max(v for _, v, _ in bars) * 1.12
    rows = []
    for i, (label, val, col) in enumerate(bars):
        y = pad_t + i * 38
        bw = (val / max_v) * pw
        rows.append(f'<text x="{pad_l-12}" y="{y+18}" fill="#e6edf7" font-size="12" text-anchor="end">{label}</text>')
        rows.append(f'<rect x="{pad_l}" y="{y+4}" width="{bw:.1f}" height="22" rx="5" fill="{col}"/>')
        rows.append(f'<text x="{pad_l+bw+8:.1f}" y="{y+19}" fill="#e6edf7" font-size="12" font-weight="600">{val/1000:.2f} s</text>')
    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" font-family="ui-sans-serif, system-ui, sans-serif">
  <rect width="{w}" height="{h}" rx="12" fill="#0d111a"/>
  <text x="24" y="28" fill="#e6edf7" font-size="16" font-weight="700">4-VM Raft Cluster Latency — Cold Boot vs Forked Restore (n=20, 20/20 Pass)</text>
  <text x="24" y="45" fill="#8ea0b8" font-size="12">Speedup: {mega["coldVsWarmSpeedup"]}× faster median restore than cold boot · Virtax 0.1.21</text>
  {"".join(rows)}
</svg>'''
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(svg)


def main():
    mega_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "evidence-mega-live.json")
    with open(mega_path, "r", encoding="utf-8") as f:
        mega = json.load(f)
    charts_dir = os.path.join(HERE, "charts")
    os.makedirs(charts_dir, exist_ok=True)
    write_scaling_svg(mega, os.path.join(charts_dir, "scaling.svg"))
    write_cold_warm_svg(mega, os.path.join(charts_dir, "cold-vs-warm.svg"))
    print("Wrote raftiverse/charts/scaling.svg and raftiverse/charts/cold-vs-warm.svg")


if __name__ == "__main__":
    main()
