"""Build the phone-friendly page of the Ask IRT agent review from its Markdown source.

The words are those of ``docs/diagnostics/ask_irt_agent_review_20261229.md``; nothing is summarised. On a narrow screen a
wide table becomes one card per row, each cell under its column's name. Run from anywhere, with markdown-it-py installed::

    python3 docs/artifacts/ask_irt_agent_review/build_page.py

It writes ``index.html`` beside this file. Publish that file (see README.md for the page's address).
"""

from __future__ import annotations

import html
import re
from pathlib import Path

from markdown_it import MarkdownIt

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[1] / "diagnostics" / "ask_irt_agent_review_20261229.md"
#: A table whose longest cell is shorter than this, with at most four columns, stays a table on a phone.
SHORT_CELL = 34
#: The section links at the top: (words shown, start of the heading they lead to).
LINKS = (("Open bugs", "Open bugs, by how often"), ("Decisions", "Decisions needed"), ("New bugs", "11. New bugs"),
         ("Fixed", "Fixed so far"), ("Summary", "1. Summary"), ("All bugs", "3. Bugs"), ("Speed", "4. Speed"),
         ("Duplicates", "5. Redundancies"), ("Simpler code", "6. Simplification"), ("Best practice", "7. Deviations"),
         ("Sources", "9. Sources"), ("Corrections", "10. Corrections"),
         ("Checks", "12. Generalisation checks"))
#: The groups of the list of open bugs (their headings), as drawn in the bar at the top.
GROUPS = (("20 turns or more", "a"), ("Fewer than 20 turns", "b"), ("Not seen in the chats", "c"))


def slug(text: str) -> str:
    """A heading's id: its first words in lower case, joined by hyphens."""
    return "-".join(re.findall(r"[a-z0-9]+", text.lower())[:6])


def plain(token) -> str:
    """The words of an inline token, without marks."""
    return "".join(t.content for t in token.children or [] if t.type in ("text", "code_inline"))


def render(source: str) -> tuple[str, dict[str, str], list[int]]:
    """(page body, heading text -> id, rows in each group of the open bugs)."""
    md = MarkdownIt("commonmark").enable("table")
    tokens = md.parse(source)
    ids: dict[str, str] = {}
    counts: list[int] = []
    group = False
    for i, token in enumerate(tokens):
        if token.type == "heading_open":
            words = plain(tokens[i + 1])
            ids[words] = slug(words)
            token.attrSet("id", ids[words])
            group = words in dict(GROUPS)
        elif token.type == "paragraph_open" and plain(tokens[i + 1]).strip() == "Decisions needed from you":
            ids["Decisions needed from you"] = "decisions"
            token.attrSet("id", "decisions")
        elif token.type == "table_open":
            end = next(k for k in range(i, len(tokens)) if tokens[k].type == "table_close")
            cells = [k for k in range(i, end) if tokens[k].type in ("th_open", "td_open")]
            heads = [plain(tokens[k + 1]) for k in cells if tokens[k].type == "th_open"]
            body = [k for k in cells if tokens[k].type == "td_open"]
            longest = max(len(plain(tokens[k + 1])) for k in cells)
            token.attrSet("class", "short" if longest < SHORT_CELL and len(heads) <= 4 else "cards")
            for n, k in enumerate(body):
                column = n % len(heads)
                tokens[k].attrSet("data-l", heads[column])
                if column == 0 or (column == 1 and not heads[0] and heads[1] == "Bug"):
                    tokens[k].attrSet("class", "key" if len(plain(tokens[k + 1])) < 22 else "key long")
            if group:
                counts.append(len(body) // len(heads))
                group = False
    return md.renderer.render(tokens, md.options, {}), ids, counts


def decisions_line(source: str) -> str:
    """"Two decisions are needed from you", counted from the numbered list under "Decisions needed from you"."""
    count = len(re.findall(r"^\d+\. ", source.split("**Decisions needed from you**", 1)[1].split("\n## ", 1)[0], re.M))
    words = ("No", "One", "Two", "Three", "Four", "Five", "Six")
    number = words[count] if count < len(words) else str(count)
    return f"{number} decision{' is' if count == 1 else 's are'} needed from you"


def page() -> str:
    """The whole HTML page."""
    source = SOURCE.read_text(encoding="utf-8")
    title, _, rest = source.partition("\n")
    body, ids, counts = render(rest)
    body = body.replace("<table", "<div class=\"wide\"><table").replace("</table>", "</table></div>")

    def target(start: str) -> str:
        return next(i for words, i in ids.items() if words.startswith(start))
    links = "".join(f'<a href="#{target(start)}">{html.escape(words)}</a>' for words, start in LINKS)
    bar = "".join(f'<a class="{c}" style="flex:{n}" href="#{target(words)}"><b>{n}</b></a>'
                  for (words, c), n in zip(GROUPS, counts))
    key = "".join(f'<li class="{c}"><a href="#{target(words)}">{words}</a></li>' for words, c in GROUPS)
    return TEMPLATE.format(title=html.escape(title.lstrip("# ").strip()), total=sum(counts), bar=bar, key=key,
                           links=links, decisions=target("Decisions needed"),
                           needed=decisions_line(source), body=body,
                           turns=re.search(r"chats with ([\d,]+) turns", source)[1])


TEMPLATE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Ask IRT agent review</title>
<meta name="claude:search" content="The full Ask IRT code review as a page to read on a phone: the bugs fixed so far, every open bug sorted by how often it showed in recorded chats, with a possible fix, the new bugs, and the review's sections on speed, duplicate code, simpler code and best practice. White page with a yellow block and a bar of open bugs at the top; each table row is a card on a small screen. Also: bug list, audit report, code review report.">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Manrope:wght@400;600;700&display=swap">
<style>
:root{{color-scheme:light dark;--bg:light-dark(#ffffff,#101418);--ink:light-dark(#101418,#eef1f4);--soft:light-dark(#4b5763,#a9b4bf);
--line:light-dark(#d5dbe1,#2f3943);--code:light-dark(#eef1f4,#1d252d);--a:#ffd84a;--b:light-dark(#4b5763,#8493a1);--c:light-dark(#c3ccd4,#3d4954)}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}
html{{scroll-padding-top:20px}}
body{{margin:0;background:var(--bg);color:var(--ink);font:400 17px/1.6 Manrope,system-ui,sans-serif;overflow-x:clip}}
header,main{{max-width:1120px;margin:auto;padding-inline:max(18px,4vw)}}
header{{padding-top:28px}}
h1{{font-size:clamp(30px,7vw,46px);line-height:1.08;margin:0 0 22px;font-weight:700;text-wrap:balance}}
.open{{background:#ffd84a;color:#101418;padding:18px 20px 20px}}
.open p{{margin:0 0 12px;font-weight:700;font-size:22px;line-height:1.25}}
.bar{{display:flex;gap:3px;height:52px}}
.bar a{{display:grid;place-items:center;text-decoration:none;font-size:20px;min-width:44px}}
.bar .a{{background:#101418;color:#ffffff}}.bar .b{{background:#6b5a14;color:#ffffff}}.bar .c{{background:#ffffff;color:#101418}}
.open ul{{display:flex;flex-wrap:wrap;gap:0 20px;list-style:none;margin:8px 0 -8px;padding:0}}
.open li{{margin:0}}
.open li{{display:flex;align-items:center;gap:8px}}
.open li::before{{content:"";width:14px;height:14px}}
.open .a::before{{background:#101418}}.open .b::before{{background:#6b5a14}}.open .c::before{{background:#ffffff}}
.open li a{{color:inherit;padding-block:9px}}
.todo{{margin:16px 0 0}}
nav{{display:flex;gap:8px;overflow-x:auto;padding:18px 0 4px}}
nav a{{flex:none;border:1px solid var(--line);color:var(--ink);text-decoration:none;padding:9px 15px;font-size:15px;font-weight:600}}
a{{color:inherit;text-underline-offset:3px}}a:focus-visible{{outline:3px solid #ffd84a;outline-offset:2px}}
main{{padding-bottom:90px}}
.up{{position:fixed;right:14px;bottom:14px;background:var(--ink);color:var(--bg);padding:11px 16px;font-size:15px;font-weight:700;text-decoration:none}}
main p,main ul,main ol{{max-width:70ch}}
h2{{font-size:clamp(25px,5vw,34px);line-height:1.15;margin:56px 0 14px;padding-top:18px;border-top:4px solid var(--ink)}}
h3{{font-size:21px;line-height:1.25;margin:36px 0 10px}}
li{{margin-block:6px}}main ul,main ol{{padding-left:24px}}
code{{font:.86em/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;background:var(--code);padding:1px 5px;overflow-wrap:anywhere}}
.wide{{overflow-x:auto;margin:16px 0 26px}}
table{{border-collapse:collapse;width:100%;font-size:15px;line-height:1.5}}
th,td{{text-align:left;vertical-align:top;padding:10px 14px 10px 0;border-bottom:1px solid var(--line)}}
th{{font-weight:700;border-bottom:2px solid var(--ink)}}td.key{{font-weight:700}}
@media(max-width:899px){{
.cards,.cards tbody,.cards tr,.cards td{{display:block}}.cards thead{{display:none}}
.cards tr{{border-top:2px solid var(--ink);padding:14px 0 18px}}
.cards td{{border:0;padding:0;font-size:16.5px;margin-top:10px}}
.cards td::before{{content:attr(data-l);display:block;color:var(--soft);font-size:14px;font-weight:600;line-height:1.4}}
.cards td.key{{display:inline;margin:0 12px 0 0;font-size:21px;line-height:1.3}}.cards td.key::before{{display:none}}
.cards td.long{{display:block;font-size:17.5px}}
.cards td:empty{{display:none}}
}}
</style></head><body>
<header><h1>{title}</h1>
<section class="open"><p>{total} open items, by how often they showed in {turns} recorded turns</p><div class="bar">{bar}</div><ul>{key}</ul></section>
<p class="todo"><a href="#{decisions}">{needed}</a></p>
<nav id="sections" aria-label="Sections">{links}</nav></header>
<main>
{body}</main>
<a class="up" href="#sections">Sections</a></body></html>
"""

if __name__ == "__main__":
    out = HERE / "index.html"
    out.write_text(page(), encoding="utf-8")
    print(f"{out}: {out.stat().st_size:,} bytes")
