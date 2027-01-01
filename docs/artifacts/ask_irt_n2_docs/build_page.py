"""Build one phone-friendly page from the Ask IRT architecture and the two N2 design documents.

The words are those of the Markdown files; nothing is summarised. Each document is a view of its own (#architecture,
#n2-design, #n2-phase1) with its sections listed at the top; wide tables become one card per row on a small screen.
Run from anywhere, with markdown-it-py installed::

    python3 docs/artifacts/ask_irt_n2_docs/build_page.py

It writes ``index.html`` beside this file. Publish that file (see README.md for the page's address).
"""

from __future__ import annotations

import html
import re
from pathlib import Path

from markdown_it import MarkdownIt

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
#: (view id, tab words, source file).
DOCS = (("architecture", "Architecture", REPO / "assistant" / "ARCHITECTURE.md"),
        ("n2-design", "N2 design", REPO / "assistant" / "design_n2_tool_agent.md"),
        ("n2-phase1", "N2 phase 1", REPO / "assistant" / "design_n2_phase1.md"))
#: A table whose longest cell is shorter than this, with at most four columns, stays a table on a phone.
SHORT_CELL = 34


def plain(token) -> str:
    """The words of an inline token, without marks."""
    return "".join(t.content for t in token.children or [] if t.type in ("text", "code_inline"))


def render(view: str, source: str) -> tuple[str, str, list[tuple[str, str]]]:
    """(title, body, [(section words, id)]) of one document."""
    md = MarkdownIt("commonmark").enable("table")
    tokens = md.parse(source)
    title, sections, used = "", [], set()
    for i, token in enumerate(tokens):
        if token.type == "heading_open":
            words = plain(tokens[i + 1])
            base = f"{view}-" + "-".join(re.findall(r"[a-z0-9]+", words.lower())[:6])
            anchor, n = base, 2
            while anchor in used:
                anchor, n = f"{base}-{n}", n + 1
            used.add(anchor)
            token.attrSet("id", anchor)
            if token.tag == "h1" and not title:
                title = words
            elif token.tag == "h2":
                sections.append((words, anchor))
        elif token.type == "table_open":
            end = next(k for k in range(i, len(tokens)) if tokens[k].type == "table_close")
            cells = [k for k in range(i, end) if tokens[k].type in ("th_open", "td_open")]
            heads = [plain(tokens[k + 1]) for k in cells if tokens[k].type == "th_open"] or [""]
            longest = max((len(plain(tokens[k + 1])) for k in cells), default=0)
            token.attrSet("class", "short" if longest < SHORT_CELL and len(heads) <= 4 else "cards")
            for n, k in enumerate(k for k in cells if tokens[k].type == "td_open"):
                tokens[k].attrSet("data-l", heads[n % len(heads)])
                if n % len(heads) == 0:
                    tokens[k].attrSet("class", "key")
    body = md.renderer.render(tokens, md.options, {})
    body = body.replace("<table", '<div class="wide"><table').replace("</table>", "</table></div>")
    return title or view, body, sections


def local_links(body: str) -> str:
    """Links to the three documents go to their views; other repository links are kept as their words."""
    files = {path.name: view for view, _, path in DOCS}

    def fix(match: re.Match) -> str:
        href, words = match.group(1), match.group(2)
        if href.startswith(("http://", "https://", "#")):
            return match.group(0)
        name = href.split("#")[0].rsplit("/", 1)[-1]
        if name in files:
            return f'<a href="#{files[name]}">{words}</a>'
        return f'<span class="file" title="{html.escape(href)}">{words}</span>'
    return re.sub(r'<a href="([^"]*)">(.*?)</a>', fix, body, flags=re.S)


def page() -> str:
    """The whole HTML page."""
    tabs, views = [], []
    for view, words, path in DOCS:
        title, body, sections = render(view, path.read_text(encoding="utf-8"))
        links = "".join(f'<a href="#{anchor}">{html.escape(s)}</a>' for s, anchor in sections)
        tabs.append(f'<a href="#{view}" data-v="{view}">{html.escape(words)}</a>')
        views.append(f'<section class="view" id="{view}" data-v="{view}">'
                     f'<p class="src">{html.escape(str(path.relative_to(REPO)))}</p>'
                     f'<nav class="toc" aria-label="Sections of {html.escape(words)}">{links}</nav>'
                     f'{local_links(body)}</section>')
    return TEMPLATE.replace("{tabs}", "".join(tabs)).replace("{views}", "\n".join(views))


TEMPLATE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Ask IRT architecture and N2 design</title>
<meta name="claude:search" content="Three design documents of the Ask IRT assistant as one page to read on a phone: its architecture, the N2 tool-using agent design and the N2 phase 1 plan. Tabs at the top switch between documents; each opens with links to its sections, and wide tables become cards on a small screen. Also: technical design, system architecture, design doc reader.">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Manrope:wght@400;600;700&display=swap">
<style>
:root{color-scheme:light dark;--bg:light-dark(#ffffff,#101418);--ink:light-dark(#101418,#eef1f4);--soft:light-dark(#4b5763,#a9b4bf);
--line:light-dark(#d5dbe1,#2f3943);--code:light-dark(#eef1f4,#1d252d)}
:root[data-theme=light]{color-scheme:light}:root[data-theme=dark]{color-scheme:dark}
*{box-sizing:border-box;min-width:0}
html{scroll-padding-top:74px}
body{margin:0;background:var(--bg);color:var(--ink);font:400 17px/1.6 Manrope,system-ui,sans-serif;overflow-x:clip}
.tabs{position:sticky;top:0;z-index:2;display:flex;gap:3px;background:#ffd84a;padding:10px max(14px,4vw)}
.tabs a{flex:1;text-align:center;padding:11px 8px;color:#101418;text-decoration:none;font-weight:700;font-size:15px;background:#fff3c2}
.tabs a.on{background:#101418;color:#ffffff}
main{max-width:1120px;margin:auto;padding:0 max(18px,4vw) 90px}
.view{display:none}.view.on{display:block}
.src{margin:18px 0 0;color:var(--soft);font-size:14px}
h1{font-size:clamp(28px,7vw,44px);line-height:1.08;margin:10px 0 18px;font-weight:700;text-wrap:balance}
.toc{display:flex;gap:8px;overflow-x:auto;padding:6px 0 10px}
.toc a{flex:none;border:1px solid var(--line);color:var(--ink);text-decoration:none;padding:9px 14px;font-size:14.5px;font-weight:600}
a{color:inherit;text-underline-offset:3px}a:focus-visible{outline:3px solid #ffd84a;outline-offset:2px}
.file{border-bottom:1px dotted var(--soft)}
main p,main ul,main ol,main pre{max-width:74ch}
h2{font-size:clamp(23px,5vw,32px);line-height:1.15;margin:52px 0 14px;padding-top:16px;border-top:4px solid var(--ink)}
h3{font-size:20px;line-height:1.25;margin:32px 0 10px}h4{font-size:17px;margin:24px 0 8px}
li{margin-block:5px}main ul,main ol{padding-left:24px}
code{font:.86em/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;background:var(--code);padding:1px 5px;overflow-wrap:anywhere}
pre{overflow-x:auto;background:var(--code);padding:12px 14px}pre code{padding:0;background:none;overflow-wrap:normal;font-size:13.5px}
blockquote{margin:16px 0;padding:2px 16px;border-left:4px solid #ffd84a}
.wide{overflow-x:auto;margin:16px 0 26px}
table{border-collapse:collapse;width:100%;font-size:15px;line-height:1.5}
th,td{text-align:left;vertical-align:top;padding:10px 14px 10px 0;border-bottom:1px solid var(--line)}
th{font-weight:700;border-bottom:2px solid var(--ink)}td.key{font-weight:700}
.up{position:fixed;right:14px;bottom:14px;background:var(--ink);color:var(--bg);padding:11px 16px;font-size:15px;font-weight:700;text-decoration:none}
@media(max-width:899px){
.cards,.cards tbody,.cards tr,.cards td{display:block}.cards thead{display:none}
.cards tr{border-top:2px solid var(--ink);padding:12px 0 16px}
.cards td{border:0;padding:0;font-size:16px;margin-top:8px}
.cards td::before{content:attr(data-l);display:block;color:var(--soft);font-size:13.5px;font-weight:600;line-height:1.4}
.cards td.key{font-size:18px;line-height:1.3}.cards td.key::before{display:none}
.cards td:empty{display:none}
}
</style></head><body>
<nav class="tabs" aria-label="Documents">{tabs}</nav>
<main>
{views}
</main>
<a class="up" href="#top" id="up">Top</a>
<script>
{
  const views = [...document.querySelectorAll('.view')], tabs = [...document.querySelectorAll('.tabs a')];
  const show = () => {
    const h = decodeURIComponent(location.hash.slice(1));
    const el = h && document.getElementById(h);
    const v = (el && el.closest('.view')) || views[0];
    for (const x of views) x.classList.toggle('on', x === v);
    for (const t of tabs) t.classList.toggle('on', t.dataset.v === v.dataset.v);
    document.getElementById('up').href = '#' + v.id;
    if (el && el !== v) el.scrollIntoView(); else scrollTo(0, 0);
  };
  addEventListener('hashchange', show); show();
}
</script></body></html>
"""

if __name__ == "__main__":
    out = HERE / "index.html"
    out.write_text(page(), encoding="utf-8")
    print(f"{out}: {out.stat().st_size:,} bytes")
