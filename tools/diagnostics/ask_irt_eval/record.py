"""Copy a persona run's transcripts and verdicts into a score record; report pass^k (CHG-1202, CHG-1244).

    python3 -m tools.diagnostics.ask_irt_eval.record "run 6" assistant/evaluations/scores/persona_r6_20261230 \\
        r6a r6b r6c --sessions-dir /mnt/d/projects/irt_n2_phase0/runs/persona_r6/sessions \\
        --cards assistant/evaluations/personas_dev_v1.json [--judge inkling-2-mini:latest] [--package-dir DIR]

Writes ``transcripts/<id>_<prefix>.md`` (``<id>.md`` for one prefix) and ``judge_<judge>/`` copies of each judge's
verdicts into the record folder, and, with ``--package-dir``, the conversations and rubric for an external judge.
Prints the counts, the consistency over runs (per-run rate and pass^k, ``common.consistency``) and, since CHG-1279,
each judge's rubric ``chart`` values (``common.chart_counts``).

Since CHG-1243 each turn record carries its stamps; a run with any turn on uncommitted code is refused (results must
be tied to a commit) unless ``--allow-dirty``. Development cards only: sealed runs get totals (``totals``), never a
record of transcripts.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path
from typing import Any

from tools.diagnostics.ask_irt_eval.common import (DEFAULT_JUDGE, EVAL, chart_counts, consistency, judgement_name,
                                                   load_cards, persona_of, read_ending, read_turns, session_folders)


def transcript_md(folder: Path, card: dict[str, Any], label: str) -> str:
    """A session as Markdown: the card, every turn, and the final unsent message."""
    out = [f"# {card['id']} — transcript ({label})", "", "## Card", "", "```json",
           json.dumps(card, ensure_ascii=False, indent=1), "```", "", "## Transcript", ""]
    for turn in read_turns(folder):
        out += [f"### Turn {turn['turn']}", "", "**USER:**", "", turn["user"], "", "**ASSISTANT:**", "",
                turn["reply"], ""]
    out += ["### Final user message (not sent to the assistant)", "", read_ending(folder), ""]
    return "\n".join(out)


def stamps(folders: list[Path]) -> dict[str, set]:
    """The commits, uncommitted-change flags, prompt hashes and model digests of every turn (CHG-1243)."""
    seen: dict[str, set] = {"commit": set(), "dirty": set(), "prompt_hash": set(), "model_digest": set()}
    for folder in folders:
        for turn in read_turns(folder):
            setup = turn.get("setup") or {}
            for key in seen:
                seen[key].add(setup.get(key))
    return seen


def verdicts_by_persona(folders: list[Path], judge: str) -> dict[str, list[dict[str, Any]]]:
    """Each persona's verdicts from one judge, one per run that has a verdict."""
    out: dict[str, list[dict[str, Any]]] = {}
    for folder in folders:
        file = folder / judgement_name(judge)
        if file.exists():
            out.setdefault(persona_of(folder), []).append(json.loads(file.read_text(encoding="utf-8"))["judge"])
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write a persona run's score record (development cards only).")
    parser.add_argument("label")
    parser.add_argument("record_dir")
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--sessions-dir", required=True)
    parser.add_argument("--cards", default=str(EVAL / "personas_dev_v1.json"))
    parser.add_argument("--judge", action="append", default=[], help=f"judge model(s); default {DEFAULT_JUDGE}")
    parser.add_argument("--package-dir", help="also write the conversations and rubric for an external judge")
    parser.add_argument("--allow-dirty", action="store_true", help="accept turns run on uncommitted code")
    args = parser.parse_args(argv)
    judges = args.judge or [DEFAULT_JUDGE]
    cards = load_cards(args.cards)
    folders = [f for p in args.prefixes for f in session_folders(args.sessions_dir, p)]
    if any(persona_of(f).startswith("PS-") for f in folders):
        parser.error("sealed sessions get totals only (python -m tools.diagnostics.ask_irt_eval.totals)")
    seen = stamps(folders)
    if True in seen["dirty"] and not args.allow_dirty:
        parser.error("some turns ran on uncommitted code (setup.dirty); commit and rerun, or pass --allow-dirty")
    record = Path(args.record_dir)
    package = Path(args.package_dir) if args.package_dir else None
    (record / "transcripts").mkdir(parents=True, exist_ok=True)
    for folder in folders:
        prefix = folder.name.split("-", 1)[0]
        name = persona_of(folder) if len(args.prefixes) == 1 else f"{persona_of(folder)}_{prefix}"
        text = transcript_md(folder, cards[persona_of(folder)], f"{args.label}, {prefix}")
        (record / "transcripts" / f"{name}.md").write_text(text, encoding="utf-8")
        if package is not None:
            (package / "conversations").mkdir(parents=True, exist_ok=True)
            (package / "conversations" / f"{name}.md").write_text(text, encoding="utf-8")
        for judge in judges:
            file = folder / judgement_name(judge)
            if file.exists():
                target = record / ("judge_qwen" if judge == DEFAULT_JUDGE else
                                   "judge_" + judgement_name(judge)[len("judgement_"):-len(".json")])
                target.mkdir(exist_ok=True)
                shutil.copyfile(file, target / f"{name}.json")
    if package is not None:
        shutil.copyfile(EVAL / "persona_judge_rubric.md", package / "rubric.md")
    print(f"transcripts: {len(folders)}; stamps: commits {sorted(map(str, seen['commit']))}, prompt hashes "
          f"{sorted(map(str, seen['prompt_hash']))}, model digests {sorted(map(str, seen['model_digest']))}")
    for judge in judges:
        by_persona = verdicts_by_persona(folders, judge)
        print(f"consistency ({judge}): {json.dumps(consistency(by_persona))}")
        print(f"chart ({judge}): {json.dumps(chart_counts([v for runs in by_persona.values() for v in runs]))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
