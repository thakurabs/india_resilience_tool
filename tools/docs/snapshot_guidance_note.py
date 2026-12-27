"""Snapshot the live Technical Guidance Note as Markdown for Ask IRT's ``read_guidance`` tool (CHG-1271).

The assistant cites the live note (irt.resilience.org.in/technical-documentation, user 2026-12-23), which differs from
``docs/technical_guidance_note.md`` (the live page adds §2.5, §5.6 and A.7 on sea level, among other edits). This
script converts the live page's article into Markdown (headings, paragraphs, lists, tables, LaTeX kept as written,
figures reduced to their captions) and writes it inside the assistant package, so the tool quotes what it cites.

Downloads one page (or reads a saved copy with --html), writes one file. Run it again when the live note changes and
review the diff before committing.

    python -m tools.docs.snapshot_guidance_note --dry-run
    python -m tools.docs.snapshot_guidance_note
"""

from __future__ import annotations

import argparse
import datetime as dt
import html
import re
import sys
import urllib.request
from html.parser import HTMLParser
from pathlib import Path

URL = "https://irt.resilience.org.in/technical-documentation/"
OUT = Path(__file__).resolve().parents[2] / "india_resilience_tool" / "assistant" / "technical_guidance_note_live.md"

_BLOCK = {"p", "li", "h2", "h3", "h4", "figcaption", "td", "th"}
_SKIP = {"script", "style", "button", "nav", "svg"}


class _Note(HTMLParser):
    """Collects the article's blocks as Markdown lines, starting at the first numbered h2."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.lines: list[str] = []
        self.buffer: list[str] = []
        self.stack: list[str] = []
        self.skip = 0
        self.started = False
        self.row: list[str] | None = None
        self.rows_in_table = 0
        self.in_figure = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        cls = dict(attrs).get("class") or ""
        if tag in _SKIP or "toc" in cls:
            self.skip += 1
            self.stack.append(f"skip:{tag}")
            return
        self.stack.append(tag)
        if tag == "figure":
            self.in_figure = True
        elif tag == "table":
            self.rows_in_table = 0
        elif tag == "tr":
            self.row = []
        elif tag in _BLOCK:
            self.buffer = []
        elif tag in ("strong", "b") and not self.skip:
            self.buffer.append("**")
        elif tag == "br":
            self.buffer.append(" ")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "br":
            self.buffer.append(" ")

    def handle_endtag(self, tag: str) -> None:
        while self.stack:
            top = self.stack.pop()
            if top == f"skip:{tag}":
                self.skip -= 1
                return
            if top == tag:
                break
            if top.startswith("skip:"):
                self.skip -= 1
        if self.skip:
            return
        if tag in ("strong", "b"):
            self.buffer.append("**")
            return
        if tag == "figure":
            self.in_figure = False
            return
        if tag == "table":
            if self.started:
                self.lines.append("")
            return
        if tag not in _BLOCK and tag != "tr":
            return
        text = re.sub(r"\s+", " ", "".join(self.buffer)).replace("** **", " ").replace("****", "").strip()
        if tag in ("td", "th"):
            if self.row is not None:
                self.row.append(text.replace("|", "\\|"))
            self.buffer = []
            return
        if tag == "tr":
            if self.row and self.started:
                self.lines.append("| " + " | ".join(self.row) + " |")
                if self.rows_in_table == 0:
                    self.lines.append("|" + "---|" * len(self.row))
                self.rows_in_table += 1
            self.row = None
            return
        if tag in ("h2", "h3", "h4"):
            plain = text.replace("**", "")
            if tag == "h2" and re.match(r"^(\d+\.|Appendix|References)", plain):
                self.started = True
            if self.started:
                self.lines += ["", "#" * int(tag[1]) + " " + plain, ""]
        elif self.started and text:
            if tag == "figcaption":
                self.lines += [f"[Figure: {text}]", ""]
            elif tag == "li":
                self.lines.append(f"- {text}")
            elif not self.in_figure:
                self.lines += [text, ""]
        self.buffer = []

    def handle_data(self, data: str) -> None:
        if not self.skip:
            self.buffer.append(data)


def convert(page: str) -> str:
    """The article of the live page as Markdown, ending before the References section."""
    parser = _Note()
    parser.feed(page)
    text = "\n".join(parser.lines)
    text = text.split("\n## References", 1)[0]
    return html.unescape(re.sub(r"\n{3,}", "\n\n", text)).strip() + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--html", type=Path, help="read a saved copy of the page instead of downloading it")
    parser.add_argument("--out", type=Path, default=OUT, help=f"output Markdown (default {OUT})")
    parser.add_argument("--dry-run", action="store_true", help="print the section headings and sizes; write nothing")
    args = parser.parse_args(argv)
    try:
        if args.html:
            page = args.html.read_text(encoding="utf-8")
        else:
            with urllib.request.urlopen(urllib.request.Request(URL, headers={"User-Agent": "irt-docs-snapshot"}),
                                        timeout=60) as response:
                page = response.read().decode("utf-8")
    except OSError as exc:
        print(f"Could not read the note: {exc}", file=sys.stderr)
        return 1
    body = convert(page)
    headings = [line for line in body.splitlines() if line.startswith("#")]
    if len(headings) < 20:
        print(f"Only {len(headings)} headings found; the page layout may have changed. Nothing written.",
              file=sys.stderr)
        return 1
    if args.dry_run:
        print("\n".join(headings))
        print(f"{len(body):,} characters; would write {args.out}")
        return 0
    stamp = dt.date.today().isoformat()
    header = (f"<!-- Snapshot of {URL} taken {stamp} by tools/docs/snapshot_guidance_note.py (CHG-1271). "
              "Do not edit by hand: re-run the script. -->\n\n")
    args.out.write_text(header + body, encoding="utf-8")
    print(f"Wrote {args.out} ({len(body):,} characters, {len(headings)} headings)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
