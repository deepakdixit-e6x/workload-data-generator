"""Render a Markdown spec into a standalone HTML page.

usage: python scripts/build_spec_html.py docs/design/spec-v2.md out/spec-v2/index.html
"""
import html
import os
import sys
md = open(sys.argv[1]).read()
md = md.split('\n',1)[1]  # drop H1, hero replaces it
assert '</script' not in md.lower()
tpl = r'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Synthetic data generator spec v2</title>
<meta name="claude:search" content="Design specification for a workload-driven synthetic data generator that turns SQL DDL, query workloads and query history into reproducible data at any scale factor. Readable technical spec with ruled tables covering inputs, fidelity levels, sizing, table scaling, determinism, output formats and the Rust versus Python choice. Similar to a design doc or RFC.">
<link rel="preconnect" href="https://fonts.googleapis.com"><link href="https://fonts.googleapis.com/css2?family=Schibsted+Grotesk:wght@400;500;700&family=JetBrains+Mono:wght@400&display=swap" rel="stylesheet">
<style>
:root{color-scheme:light dark;--bg:light-dark(#e7e4df,#171513);--ink:light-dark(#141210,#ece8e2);--mute:light-dark(#5b554e,#a39c93);--panel:light-dark(#fff,#211e1b);--rule:light-dark(#cfc9c1,#3a3530);--acc:light-dark(#c8371e,#ef6a4e)}
:root[data-theme=light]{color-scheme:light}:root[data-theme=dark]{color-scheme:dark}
*{box-sizing:border-box;min-width:0}
body{margin:0;background:var(--bg);color:var(--ink);font:16.5px/1.6 "Schibsted Grotesk",system-ui,sans-serif;overflow-x:clip}
pre,.scroll{overflow-x:auto}code{overflow-wrap:anywhere;font:0.88em "JetBrains Mono",ui-monospace,monospace}html{scroll-padding-top:72px}
.wrap{max-width:1240px;margin:0 auto;padding:0 20px}
header{padding:40px 0 32px;border-bottom:2px solid var(--ink)}
.tag{display:inline-block;background:var(--acc);color:#fff;font-weight:700;font-size:14px;padding:3px 10px;margin-bottom:18px}
h1{font-size:clamp(32px,5vw,52px);line-height:1.05;margin:0 0 16px;font-weight:700;max-width:22ch}
.lede{font-size:19px;max-width:68ch;margin:0 0 28px}
.flow{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:0;background:var(--panel);border:1px solid var(--rule)}
.flow div{padding:16px 14px;border-right:1px solid var(--rule);position:relative}
.flow div:last-child{border-right:0}
.flow b{display:block;font-size:18px}.flow span{font-size:13.5px;color:var(--mute);display:block;line-height:1.4;margin-top:4px}
.flow i{font-style:normal;font-size:13px;color:var(--acc);font-weight:700}
.flow .plan{background:var(--ink);color:var(--bg)}.flow .plan span{color:inherit;opacity:.8}.flow .plan i{color:var(--acc)}
.keys{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:24px;margin-top:28px}
.keys p{margin:0;border-top:3px solid var(--acc);padding-top:10px;font-size:15px}.keys strong{display:block;font-size:20px;line-height:1.2;margin-bottom:4px}
nav{background:var(--bg);border-bottom:1px solid var(--rule)}
nav .scroll{display:flex;gap:18px;padding:12px 20px;max-width:1240px;margin:0 auto;white-space:nowrap}
nav a{color:var(--ink);text-decoration:none;font-size:14px;font-weight:500;padding:8px 0;flex:none}nav a:hover,nav a:focus-visible{color:var(--acc)}
@media(min-width:900px){nav{position:sticky;top:0;z-index:2}}
main{padding:12px 0 80px}
#doc{max-width:900px}
#doc h2{font-size:30px;line-height:1.1;margin:56px 0 14px;padding-top:14px;border-top:2px solid var(--ink)}
#doc h2 .n{color:var(--acc);margin-right:10px}
#doc p,#doc li{max-width:70ch}
#doc strong{font-weight:700}
#doc .tw{overflow-x:auto;margin:18px 0;background:var(--panel);border:1px solid var(--rule)}
table{border-collapse:collapse;width:100%;font-size:15px}
th{text-align:left;font-weight:700;border-bottom:2px solid var(--ink);padding:10px 12px;vertical-align:bottom}
td{border-bottom:1px solid var(--rule);padding:9px 12px;vertical-align:top}
tr:last-child td{border-bottom:0}
td:first-child{font-weight:500}
pre{background:var(--ink);color:var(--bg);padding:16px 18px;font-size:14px;line-height:1.5}
pre code{font-size:inherit;color:inherit}
:not(pre)>code{background:var(--panel);border:1px solid var(--rule);padding:1px 5px}
#doc h2#implementation-language{color:var(--ink)}
.callout{background:var(--panel);border-left:4px solid var(--acc);padding:14px 18px;margin:18px 0}
footer{border-top:1px solid var(--rule);padding:20px 0 40px;color:var(--mute);font-size:14px}
@media(max-width:720px){.flow{grid-template-columns:minmax(0,1fr)}.flow div{border-right:0;border-bottom:1px solid var(--rule)}.keys{grid-template-columns:minmax(0,1fr)}}
@media(max-width:600px){table{font-size:13px}th,td{padding:8px}}
</style></head><body>
<header><div class="wrap">
<div class="tag">Spec v2 · proposed</div>
<h1>Workload-driven synthetic data generator</h1>
<p class="lede">Turns a customer&#39;s DDL, queries and query history into reproducible data at any scale, from 100 MB to 100 TB, so their workload can be run without their data. The same inputs, seed and scale factor always produce identical data.</p>
<div class="flow">
<div><i>Python</i><b>Ingest</b><span>DDL in the given dialect, workload, history, stats (via sqlglot)</span></div>
<div><i>Python</i><b>Analyze</b><span>Joins, literals, predicates, fact or dimension roles</span></div>
<div class="plan"><i>Contract</i><b>plan.json</b><span>Row counts, domains, witness rows, targets. Exact, fingerprinted</span></div>
<div><i>Rust</i><b>Execute</b><span>Parallel chunks to Parquet, CSV, Avro, Arrow, Iceberg, Delta</span></div>
<div><i>Python + DuckDB</i><b>Verify</b><span>Run the workload, compare row counts to targets</span></div>
</div>
<div class="keys">
<p><strong>Phase 1: no data</strong>DDL, workload and history give non-empty results (L0) and approximate result and scan counts (L1, L2).</p>
<p><strong>Phase 2: optional stats</strong>Null fraction, NDV, ranges and lengths, with literal values allowed or denied.</p>
<p><strong>Rust engine, Python planner</strong>100 TB needs I/O-bound throughput; sqlglot and heuristics stay in Python.</p>
</div>
</div></header>
<nav><div class="scroll" id="toc"></div></nav>
<main><div class="wrap"><article id="doc"><p>Loading the specification…</p></article></div></main>
<footer><div class="wrap">Source: docs/design/spec-v2.md · supersedes spec-v1.md</div></footer>
<script type="text/markdown" id="src">__MD__</script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/marked/12.0.2/marked.min.js"></script>
<script>
{
  const doc = document.getElementById('doc');
  const src = document.getElementById('src').textContent;
  const slug = s => s.toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-|-$/g,'');
  try {
    doc.innerHTML = marked.parse(src, {gfm:true});
  } catch (e) {
    const pre = document.createElement('pre'); pre.textContent = src; doc.replaceChildren(pre);
  }
  for (const t of doc.querySelectorAll('table')) { const w = document.createElement('div'); w.className = 'tw'; t.replaceWith(w); w.appendChild(t); }
  const toc = document.getElementById('toc');
  const short = {'Decisions carried from the requirements discussion':'Decisions','Phase-2 column statistics':'Phase 2 stats','Table classification and scaling':'Scaling','Cardinality targeting (L1, L2)':'L1/L2 targeting','Witness rows (L0 guarantee)':'Witness rows','Plan, report, and manifest':'Plan & manifest','Schema and relationship analysis':'Schema','Execution and performance':'Execution','Implementation language':'Rust vs Python','Goals and non-goals':'Goals'};
  let n = 0;
  for (const h of doc.querySelectorAll('h2')) {
    const text = h.textContent; h.id = slug(text); n++;
    const s = document.createElement('span'); s.className = 'n'; s.textContent = String(n); h.prepend(s);
    const a = document.createElement('a'); a.href = '#' + h.id; a.textContent = short[text] || text; toc.appendChild(a);
  }
  const lang = document.getElementById('implementation-language');
  if (lang) { const p = lang.nextElementSibling; if (p) p.classList.add('callout'); }
  if (location.hash) { const el = document.getElementById(location.hash.slice(1)); if (el) el.scrollIntoView(); }
}
</script>
</body></html>'''
out = tpl.replace('__MD__', md)
os.makedirs(os.path.dirname(sys.argv[2]) or '.', exist_ok=True)
open(sys.argv[2],'w').write(out)
