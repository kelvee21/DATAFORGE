#!/usr/bin/env python3
"""Build one self-contained index.html from the project's Markdown docs.

    python build_index.py

Reads IMPLEMENTATION_PLAN.md, Mini-Data-Platform.md, README.md (when it
exists) and study/content/*.md (when written), and writes a single
index.html with a sidebar, per-document headings and a filter box.
Needs the `markdown` package. The output opens straight from the
filesystem (browser or VS Code preview), needs no server, and is
gitignored because it embeds the private implementation plan.
Adapted from Real-Time-Customer/study/build.py, cut down to one page.
"""

from __future__ import annotations

import html
import re
from datetime import date
from pathlib import Path

import markdown

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "index.html"

# (label, path) in sidebar order; missing optional files are skipped.
FIXED_DOCS: list[tuple[str, Path]] = [
    ("Implementation plan", ROOT / "IMPLEMENTATION_PLAN.md"),
    ("Lab specification", ROOT / "Mini-Data-Platform.md"),
    ("README", ROOT / "README.md"),
]

MD_EXTENSIONS = ["extra", "toc", "sane_lists"]
MD_CONFIG = {"toc": {"toc_depth": "2-3", "permalink": False}}

CSS = """
:root{--bg:#f7f5f0;--panel:#fffdf8;--ink:#23201b;--muted:#6f6a5e;--line:#e3ddd0;
--accent:#b4552d;--accent-soft:#f3e2d7;--code-bg:#26221d;--code-ink:#f2ead9}
*{box-sizing:border-box}
body{margin:0;font:16px/1.65 "Segoe UI",system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--ink)}
a{color:var(--accent)}
header.topbar{position:sticky;top:0;z-index:10;display:flex;gap:1rem;align-items:center;
flex-wrap:wrap;background:var(--panel);border-bottom:1px solid var(--line);padding:.7rem 1.2rem}
header.topbar .brand{font-weight:700;font-size:1.05rem}
header.topbar .brand span{color:var(--accent)}
header.topbar .meta{color:var(--muted);font-size:.85rem}
header.topbar input[type=search]{margin-left:auto;padding:.45rem .7rem;border:1px solid var(--line);
border-radius:6px;background:#fff;font:inherit;font-size:.9rem;min-width:220px}
.layout{display:grid;grid-template-columns:300px minmax(0,1fr);align-items:start}
aside{position:sticky;top:57px;height:calc(100vh - 57px);overflow:auto;border-right:1px solid var(--line);
background:var(--panel);padding:1rem .8rem 2rem}
.doc-btn{display:block;width:100%;text-align:left;background:none;border:1px solid transparent;border-radius:8px;
padding:.5rem .6rem;font:inherit;font-weight:600;cursor:pointer;color:var(--ink)}
.doc-btn:hover{background:var(--accent-soft)}
.doc-btn.is-active{background:var(--accent-soft);border-color:var(--accent)}
.doc-src{display:block;font-weight:400;font-size:.78rem;color:var(--muted);font-family:Consolas,monospace}
.toc-list{list-style:none;margin:.2rem 0 .8rem;padding-left:.9rem;font-size:.88rem}
.toc-list a{text-decoration:none;color:var(--ink);display:block;padding:.12rem 0}
.toc-list a:hover{color:var(--accent)}
.toc-l3{padding-left:1rem}
main{padding:2rem clamp(1rem,4vw,3.5rem) 4rem;max-width:980px}
article.doc{display:none}
article.doc.is-active{display:block}
article.doc h1{font-size:1.9rem;line-height:1.25;border-bottom:2px solid var(--accent);padding-bottom:.4rem}
article.doc h2{font-size:1.4rem;margin-top:2.2rem;border-bottom:1px solid var(--line);padding-bottom:.25rem}
article.doc h3{font-size:1.12rem;margin-top:1.6rem}
article.doc blockquote{border-left:4px solid var(--accent);margin:1rem 0;padding:.4rem 1rem;background:var(--accent-soft);color:#4a3a30}
article.doc code{font-family:Consolas,"Cascadia Code",monospace;font-size:.88em;background:#efe9db;padding:.08em .35em;border-radius:4px}
article.doc pre{background:var(--code-bg);color:var(--code-ink);padding:1rem;border-radius:8px;overflow:auto}
article.doc pre code{background:none;padding:0;color:inherit}
article.doc table{border-collapse:collapse;width:100%;margin:1rem 0;font-size:.92rem;display:block;overflow-x:auto}
article.doc th,article.doc td{border:1px solid var(--line);padding:.45rem .6rem;text-align:left;vertical-align:top}
article.doc th{background:var(--accent-soft)}
article.doc tr:nth-child(even) td{background:#fbf8f1}
article.doc img{max-width:100%}
article.doc hr{border:none;border-top:1px solid var(--line);margin:2rem 0}
.doc-head{display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:.5rem}
.doc-head .src{font-family:Consolas,monospace;font-size:.82rem;color:var(--muted)}
.hidden-by-filter{display:none!important}
footer{color:var(--muted);font-size:.85rem;padding:0 1.2rem 2rem}
@media (max-width:820px){.layout{grid-template-columns:1fr}
aside{position:static;height:auto;border-right:none;border-bottom:1px solid var(--line)}}
@media print{aside,header.topbar input{display:none}.layout{grid-template-columns:1fr}
article.doc{display:block!important;page-break-after:always}}
"""

JS = """
const btns=[...document.querySelectorAll('.doc-btn')];
const docs=[...document.querySelectorAll('article.doc')];
const tocBlocks=[...document.querySelectorAll('.doc-toc')];
function show(i){btns.forEach((b,j)=>b.classList.toggle('is-active',i===j));
docs.forEach((d,j)=>d.classList.toggle('is-active',i===j));
tocBlocks.forEach((t,j)=>t.style.display=i===j?'':'none');
document.title=btns[i].dataset.title+' - Mini Data Platform';}
btns.forEach((b,i)=>b.addEventListener('click',()=>show(i)));
const firstActive=btns.findIndex(b=>b.classList.contains('is-active'));
show(firstActive<0?0:firstActive);
document.getElementById('filter').addEventListener('input',e=>{
const q=e.target.value.trim().toLowerCase();
document.querySelectorAll('[data-search]').forEach(el=>{
el.classList.toggle('hidden-by-filter',!!q&&!el.dataset.search.includes(q));});});
"""


def esc(value: str) -> str:
    return html.escape(value, quote=True)


def render_toc(tokens: list[dict[str, object]]) -> str:
    """Sidebar heading links for one document (levels 2-3)."""
    items = [t for t in tokens if int(t["level"]) <= 3]
    if not items:
        return ""

    def walk(items: list[dict[str, object]]) -> str:
        out = ['<ul class="toc-list">']
        for token in items:
            out.append(
                f'<li class="toc-l{token["level"]}"><a href="#{token["id"]}">'
                f'{token["name"]}</a>'
            )
            children = token.get("children") or []
            if children:
                out.append(walk(children))  # type: ignore[arg-type]
            out.append("</li>")
        out.append("</ul>")
        return "".join(out)

    return walk(items)


def collect_docs() -> list[tuple[str, Path]]:
    docs = [(label, path) for label, path in FIXED_DOCS if path.is_file()]
    study = ROOT / "study" / "content"
    if study.is_dir():
        for path in sorted(study.glob("*.md")):
            label = path.stem.replace("-", " ").strip().title()
            docs.append((f"Study: {label}", path))
    return docs


def main() -> int:
    collected = collect_docs()
    if not collected:
        raise SystemExit("no markdown docs found")

    nav: list[str] = []
    articles: list[str] = []
    for index, (label, path) in enumerate(collected):
        source = path.read_text(encoding="utf-8")
        md = markdown.Markdown(extensions=MD_EXTENSIONS, extension_configs=MD_CONFIG)
        body = md.convert(source)
        rel = path.relative_to(ROOT).as_posix()
        title = re.sub(r"<[^>]+>", "", body.split("</h1>")[0]).strip() if "<h1" in body else label
        active = " is-active" if index == 0 else ""
        nav.append(
            f'<div data-search="{esc((label + " " + rel).lower())}">'
            f'<button class="doc-btn{active}" data-title="{esc(title)}">'
            f"{esc(label)}"
            f'<span class="doc-src">{esc(rel)}</span></button>'
            f'<div class="doc-toc" data-search="{esc((label + " " + title).lower())}">'
            f"{render_toc(md.toc_tokens)}</div></div>"
        )
        articles.append(
            f'<article class="doc{active}" id="doc-{index}">'
            f'<p class="doc-head"><span class="src">Source: '
            f'<a href="{esc(rel)}">{esc(rel)}</a></span></p>'
            f"{body}</article>"
        )
        print(f"  {rel}")

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Mini Data Platform - docs</title>
<style>{CSS}</style>
</head>
<body>
<header class="topbar">
  <div class="brand">Mini Data <span>Platform</span> - docs index</div>
  <span class="meta">Generated {date.today().isoformat()} from the Markdown
  sources - edit the .md files, then run <code>python build_index.py</code></span>
  <input type="search" id="filter" placeholder="Filter documents / headings...">
</header>
<div class="layout">
  <aside aria-label="Documents">
    {''.join(nav)}
  </aside>
  <main>
    {''.join(articles)}
  </main>
</div>
<footer>Self-contained page: no server and no network needed. The Markdown
files next to it are the source of truth.</footer>
<script>{JS}</script>
</body>
</html>
"""
    OUT.write_text(page, encoding="utf-8")
    print(f"built {len(collected)} docs -> {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
