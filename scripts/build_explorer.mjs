#!/usr/bin/env node
// F60: Generates a self-contained, offline, zero-dependency interactive HTML evidence explorer
// from docs/evidence/*.json and docs/evidence/F56-cow-scaling.svg.

import { existsSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

const DIR = join(process.cwd(), 'docs', 'evidence')
const FILES = [
  ['F63 Density (65 VMs)', 'F63-live-virtax-density.json'],
  ['F61 Unmodified psql', 'F61-live-virtax-psql.json'],
  ['F62 fission.yaml (21 VMs)', 'F62-live-virtax-spec-run.json'],
  ['F43 Contention (12 VMs)', 'F43-live-virtax-contention.json'],
  ['F57 Deadlock (16 VMs)', 'F57-live-virtax-deadlock.json'],
  ['F45 Recursive Tree', 'F45-live-virtax-recursive.json'],
  ['F58 Framed PG', 'F58-live-virtax-pg-framed.json'],
  ['F53 In-Flight Stream', 'F53-live-virtax-inflight.json'],
  ['F54 Failure Explorer', 'F54-live-virtax-explore.json'],
  ['F55 Negative & Tamper', 'F55-live-virtax-negative.json'],
  ['F56 CoW Scaling (18 VMs)', 'F56-live-virtax-cow-scaling.json'],
  ['F59 Parallel Storm', 'F59-live-virtax-parallel.json'],
  ['F31 Repeatability', 'F31-summary.json'],
]

const tabs = []
for (const [label, file] of FILES) {
  const full = join(DIR, file)
  if (!existsSync(full)) continue
  tabs.push({ label, file, data: JSON.parse(readFileSync(full, 'utf8')) })
}
const svgPath = join(DIR, 'F56-cow-scaling.svg')
const svg = existsSync(svgPath) ? readFileSync(svgPath, 'utf8') : ''
const payload = JSON.stringify(tabs).replace(/</g, '\\u003c')

const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>FISSION · Live Virtax Evidence Explorer</title>
<style>
  :root { color-scheme: dark; }
  body { margin:0; font:14px/1.5 ui-sans-serif,system-ui,-apple-system,sans-serif; background:#0b1220; color:#e2e8f0; }
  header { padding:20px 24px; border-bottom:1px solid #1e293b; display:flex; flex-wrap:wrap; gap:12px; align-items:center; justify-content:space-between; }
  h1 { margin:0; font-size:18px; letter-spacing:0.02em; }
  .badge { background:#064e3b; color:#6ee7b7; padding:4px 10px; border-radius:999px; font-size:12px; font-weight:600; }
  nav { display:flex; flex-wrap:wrap; gap:6px; padding:12px 24px; border-bottom:1px solid #1e293b; background:#0f172a; }
  button { background:#1e293b; color:#cbd5e1; border:1px solid #334155; border-radius:6px; padding:6px 12px; cursor:pointer; font-size:12px; }
  button.active { background:#2563eb; border-color:#3b82f6; color:#fff; font-weight:600; }
  main { padding:24px; max-width:1100px; margin:0 auto; }
  .card { background:#0f172a; border:1px solid #1e293b; border-radius:10px; padding:16px; margin-bottom:16px; overflow:auto; }
  pre { margin:0; font:12px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace; white-space:pre-wrap; word-break:break-word; color:#cbd5e1; }
  .svgwrap svg { width:100%; height:auto; display:block; border-radius:8px; }
</style>
</head>
<body>
<header>
  <h1>FISSION · Live Virtax 0.1.21 Evidence Explorer</h1>
  <span class="badge">${tabs.length} sanitized live artifacts · offline</span>
</header>
<nav id="tabs"></nav>
<main>
  <div class="card svgwrap">${svg}</div>
  <div class="card"><strong id="title"></strong><p style="margin:6px 0 12px;color:#94a3b8;font-size:12px" id="meta"></p><pre id="json"></pre></div>
</main>
<script>
const TABS = ${payload};
const nav = document.getElementById('tabs');
const titleEl = document.getElementById('title');
const metaEl = document.getElementById('meta');
const jsonEl = document.getElementById('json');
function show(i) {
  [...nav.children].forEach((b, idx) => b.classList.toggle('active', idx === i));
  const t = TABS[i];
  titleEl.textContent = t.label + ' — ' + t.file;
  const src = t.data.evidenceSource || 'live-virtax';
  const clean = t.data.cleanup ? (t.data.cleanup.ok ? 'cleanup ok' : 'cleanup issues') : 'summary';
  metaEl.textContent = 'Source: ' + src + ' · ' + clean;
  jsonEl.textContent = JSON.stringify(t.data, null, 2);
}
TABS.forEach((t, i) => {
  const b = document.createElement('button');
  b.textContent = t.label;
  b.onclick = () => show(i);
  nav.appendChild(b);
});
if (TABS.length) show(0);
</script>
</body>
</html>
`

const out = join(DIR, 'explorer.html')
writeFileSync(out, html, 'utf8')
console.log(`WROTE ${out} (${tabs.length} tabs, ${html.length} bytes)`)
