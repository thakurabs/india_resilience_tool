"""Code counts from persona run records (turns.jsonl and ending.txt), per run prefix (CHG-1200, CHG-1244).

No model and no judge: endings, turns, reply times, tool calls run and refused by the cap, send-backs, removed
sentences, disclosures, since CHG-1241/1242 cut-off replies, context warnings, failed turns and tool tracebacks, and
since CHG-1279 replies with a text chart (turn records from run 8 on).

    python3 -m tools.diagnostics.ask_irt_eval.counts --sessions-dir /mnt/d/projects/irt_n2_phase0/personas/sessions \\
        r4a r4b r4c
"""

from __future__ import annotations

import argparse
import re
import statistics
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from tools.diagnostics.ask_irt_eval.common import ending_tag, read_ending, read_turns, session_folders, turn_charts

KEYS = ["DONE", "SETTLED", "GAVE_UP", "no_ending", "turns", "median s", "p90 s", "tool calls run",
        "turns over 6 calls run", "calls refused by cap", "Sorry replies", "code-finding fallbacks", "turns sent back",
        "sentences removed (risk or number)", "cut-off replies", "context warnings", "failed turns",
        "tool tracebacks", "replies with a chart", "charts shown", "charts not drawn (cap)", "'your question gave no' lines", "'I read X as Y' notes", "place-reading notes"]


def counts(sessions_dir: Path | str, prefix: str) -> dict[str, Any]:
    """The counts of one run prefix."""
    c: Counter = Counter()
    seconds: list[float] = []
    for folder in session_folders(sessions_dir, prefix):
        c[ending_tag(read_ending(folder)) or "no_ending"] += 1
        for turn in read_turns(folder):
            c["turns"] += 1
            seconds.append(turn.get("seconds") or 0)
            tools = turn.get("tools") or []
            run = [x for x in tools if not (x.get("errors") and any("Not run" in e for e in x["errors"] or []))]
            c["tool calls run"] += len(run)
            c["turns over 6 calls run"] += len(run) > 6
            c["calls refused by cap"] += len(tools) - len(run)
            reply = turn.get("reply") or ""
            c["Sorry replies"] += reply.startswith("Sorry, I could not")
            c["code-finding fallbacks"] += any("did not pass the number checks" in n for n in turn.get("notes") or [])
            c["turns sent back"] += any(ch.get("problems") for ch in turn.get("checks") or [])
            c["sentences removed (risk or number)"] += any(ch.get("removed_sentences") for ch in turn.get("checks") or [])
            trace = turn.get("trace") or []
            c["cut-off replies"] += sum(1 for s in trace if s.get("step") == "agent" and s.get("stop_reason") == "length")
            c["context warnings"] += sum(1 for s in trace if s.get("step") == "context")
            c["failed turns"] += any(s.get("step") == "error" for s in trace)
            c["tool tracebacks"] += sum(1 for s in trace if s.get("step") == "tool" and s.get("traceback"))
            c["replies with a chart"] += bool(turn_charts(turn))
            c["charts shown"] += len(turn_charts(turn))  # CHG-1282: several per reply
            c["charts not drawn (cap)"] += int(turn.get("charts_not_drawn") or 0)
            c["'your question gave no' lines"] += reply.count("Your question gave no")
            c["'I read X as Y' notes"] += len(re.findall(r'I read "', reply))
            c["place-reading notes"] += (reply.count("is not a place named in your messages")
                                         + reply.count("is not named in your messages"))
    c["median s"] = round(statistics.median(seconds), 1) if seconds else 0
    c["p90 s"] = round(sorted(seconds)[int(0.9 * (len(seconds) - 1))], 1) if seconds else 0
    return dict(c)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Code counts per persona run prefix (Markdown table).")
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--sessions-dir", required=True)
    args = parser.parse_args(argv)
    runs = {p: counts(args.sessions_dir, p) for p in args.prefixes}
    print("| | " + " | ".join(runs) + " |")
    print("|---|" + "---|" * len(runs))
    for key in KEYS:
        print(f"| {key} | " + " | ".join(str(r.get(key, 0)) for r in runs.values()) + " |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
