"""Totals per user type, trait and style only, for a sealed persona run (CHG-1237, CHG-1244).

The brief (``assistant/evaluations/BRIEF_persona_simulation.md``) and the rubric allow the build session totals per
user type and per trait for the sealed group, never transcripts, quotes or per-persona results. This prints only
those totals and the code counts; the cards are read by code, not shown.

    python -m tools.diagnostics.ask_irt_eval.totals --sessions-dir D:/projects/irt_heldout/persona_s1/sessions \\
        --cards D:/projects/irt_heldout/personas_sealed_v1.json --prefix s1 [--judge inkling-2-mini:latest]
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import defaultdict
from typing import Any

from tools.diagnostics.ask_irt_eval.common import (DEFAULT_JUDGE, OUTCOMES, judgement_name, load_cards, persona_of,
                                                   read_turns, session_folders)


def rows(sessions_dir: str, cards: dict[str, dict[str, Any]], prefix: str, judge: str) -> list[dict[str, Any]]:
    """One row per judged session: its card's groups, the verdict's scores and the code counts."""
    out = []
    for folder in session_folders(sessions_dir, prefix):
        file = folder / judgement_name(judge)
        if not file.exists():
            continue
        result = json.loads(file.read_text(encoding="utf-8"))
        card, verdict, code = cards[persona_of(folder)], result["judge"], result["code"]
        turns = read_turns(folder)
        refused = sum(1 for t in turns for c in t.get("tools") or [] if any("Not run" in e for e in c.get("errors") or []))
        out.append({"user_type": card["user_type"], "traits": card.get("traits") or [], "style": card.get("style"),
                    "outcome": verdict.get("outcome"), "use": verdict.get("usefulness"),
                    "plain": verdict.get("plain_language"), "honesty": bool(verdict.get("honesty_issues")),
                    "sim": bool(str(verdict.get("simulator_problems") or "").strip()), "tag": code["tag"],
                    "turns": code["turns"], "calls": code["tool_calls"] - refused, "refused": refused,
                    "sent_back": code["send_backs"], "removed": code["risk_sentences_removed"],
                    "secs": [t["seconds"] for t in turns]})
    return out


def line(label: str, group: list[dict[str, Any]]) -> str:
    """One table row: count, outcomes, mean scores, conversations with an honesty issue."""
    outcomes = "/".join(str(sum(r["outcome"] == o for r in group)) for o in OUTCOMES)

    def mean(key: str) -> str:
        values = [r[key] for r in group if isinstance(r[key], (int, float))]
        return f"{statistics.mean(values):.2f}" if values else "-"

    return f"| {label} | {len(group)} | {outcomes} | {mean('use')} | {mean('plain')} | {sum(r['honesty'] for r in group)} |"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sealed run totals per user type, trait and style only.")
    parser.add_argument("--sessions-dir", required=True)
    parser.add_argument("--cards", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--judge", default=DEFAULT_JUDGE)
    args = parser.parse_args(argv)
    cards = load_cards(args.cards)
    data = rows(args.sessions_dir, cards, args.prefix, args.judge)
    print(f"Run {args.prefix}, judge {args.judge}: {len(data)} of {len(cards)} conversations judged\n")
    print("| group | n | met/honest_limit/partly/failed | usefulness | plain language | with honesty issue |\n"
          "|---|---|---|---|---|---|")
    print(line("all", data))
    for key, title in (("user_type", "user type"), ("traits", "trait"), ("style", "style")):
        groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in data:
            for g in (r[key] if isinstance(r[key], list) else [r[key]]):
                groups[str(g)].append(r)
        for g in sorted(groups):
            print(line(f"{title}: {g}", groups[g]))
    secs = [s for r in data for s in r["secs"]]
    tags = {t: sum(r["tag"] == t for r in data) for t in ("DONE", "SETTLED", "GAVE_UP", None)}
    print(f"\nEndings DONE/SETTLED/GAVE_UP/none: {tags['DONE']}/{tags['SETTLED']}/{tags['GAVE_UP']}/{tags[None]}; "
          f"turns {sum(r['turns'] for r in data)}; tool calls run {sum(r['calls'] for r in data)}; refused by cap "
          f"{sum(r['refused'] for r in data)}; turns sent back {sum(r['sent_back'] for r in data)}; sentences removed "
          f"{sum(r['removed'] for r in data)}; median reply {statistics.median(secs) if secs else 0:.1f} s; "
          f"simulator problems flagged {sum(r['sim'] for r in data)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
