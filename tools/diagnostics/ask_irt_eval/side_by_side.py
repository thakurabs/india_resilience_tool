"""Side-by-side Markdown of two phase 0 runs over the same conversation set (CHG-1244).

    python3 -m tools.diagnostics.ask_irt_eval.side_by_side A.json B.json OUT.md

Prints the totals of both runs as JSON and writes every turn of both, one after the other, to ``OUT.md``.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path
from typing import Any


def tools(turn: dict[str, Any]) -> str:
    """A turn's tool calls as code spans, errors marked."""
    calls = []
    for t in turn.get("tools") or []:
        args = ", ".join(f"{k}={v}" for k, v in (t.get("arguments") or {}).items())
        calls.append(f"`{t['name']}({args})`" + (" **error**" if t.get("errors") else ""))
    return "; ".join(calls) or "none"


def sent_back(turn: dict[str, Any]) -> int:
    """How many of a turn's checks found problems."""
    return sum(1 for c in turn.get("checks") or [] if c.get("problems"))


def stats(run: dict[str, Any]) -> dict[str, Any]:
    """Totals of one run."""
    turns = [t for c in run["conversations"] for t in c["turns"]]
    secs = [t["seconds"] for t in turns if isinstance(t.get("seconds"), (int, float))]
    return {"turns": len(turns), "errors": sum("error" in t for t in turns),
            "fallback (code findings shown)": sum(bool(t.get("unverified_shown")) or
                                                 any("did not pass the number checks" in n for n in t.get("notes") or [])
                                                 for t in turns),
            "apology replies": sum(str(t.get("reply", "")).startswith("Sorry, I could not") for t in turns),
            "turns sent back at least once": sum(sent_back(t) > 0 for t in turns),
            "tool calls": sum(len(t.get("tools") or []) for t in turns),
            "tool errors": sum(1 for t in turns for x in t.get("tools") or [] if x.get("errors")),
            "median s": round(statistics.median(secs), 1) if secs else None,
            "p90 s": round(sorted(secs)[int(0.9 * (len(secs) - 1))], 1) if secs else None,
            "max s": max(secs) if secs else None}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Side-by-side Markdown of two phase 0 runs.")
    parser.add_argument("a")
    parser.add_argument("b")
    parser.add_argument("out")
    args = parser.parse_args(argv)
    a, b = (json.loads(Path(p).read_text(encoding="utf-8")) for p in (args.a, args.b))
    out = [f"# Side by side: {a['model']} vs {b['model']}", "", "## Totals", "",
           f"| | {a['model']} | {b['model']} |", "|---|---|---|"]
    sa, sb = stats(a), stats(b)
    out += [f"| {k} | {sa[k]} | {sb[k]} |" for k in sa]
    bconv = {c["id"]: c for c in b["conversations"]}
    for conv in a["conversations"]:
        other = bconv.get(conv["id"], {"turns": []})
        out += ["", f"## {conv['id']}"]
        for i, ta in enumerate(conv["turns"]):
            tb = other["turns"][i] if i < len(other["turns"]) else {}
            out += ["", f"### Turn {i + 1}", "", f"**User:** {ta['user']}", ""]
            for name, t in ((a["model"], ta), (b["model"], tb)):
                out += [f"**{name}** ({t.get('seconds')} s; tools: {tools(t)}; sent back {sent_back(t)}x"
                        + (f"; unverified shown {t['unverified_shown']}" if t.get("unverified_shown") else "") + ")",
                        ""]
                body = t.get("error") or t.get("reply") or "(no reply)"
                out += ["> " + line for line in str(body).splitlines()] + [""]
    Path(args.out).write_text("\n".join(out), encoding="utf-8")
    print(json.dumps({a["model"]: sa, b["model"]: sb}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
