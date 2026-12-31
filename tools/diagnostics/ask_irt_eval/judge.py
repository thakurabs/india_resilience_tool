"""Judge recorded persona conversations with a local model and the rubric; add code scores (CHG-1200, CHG-1244).

Each session's verdict goes to ``<session>/judgement.json`` for the default judge (``qwen3.8:27b``, as runs 1-4 and
s1 wrote it) and to ``judgement_<model>.json`` for any other judge, so judges can be compared on the same sessions.
The prompt is the rubric (``assistant/evaluations/persona_judge_rubric.md``), the card and the transcript, unchanged
since run 1. A call that fails before any output is retried once (the first call of a run has hung in Ollama).

Run with the Windows irt python, Ollama running::

    python -m tools.diagnostics.ask_irt_eval.judge --sessions-dir D:/projects/irt_n2_phase0/personas/sessions \\
        --cards assistant/evaluations/personas_dev_v1.json --prefix r4a --long
    python -m tools.diagnostics.ask_irt_eval.judge ... --model inkling-2-mini:latest --prefix r4a --long

``--totals-only`` prints progress only (sealed sets: no per-persona result reaches the build session).

``--tool-calls`` (CHG-1254) adds each turn's tool calls under its reply (tool, arguments with measure ids and their
plain names, refusals) and the instructions in ``assistant/evaluations/persona_judge_tool_calls.md``. The verdict goes
to a file of its own (``judgement_<model>_tools.json``: the judge label is the model plus ``+tools``), so verdicts
with and without tool calls can be compared on the same sessions; read them with ``--judge <model>+tools`` in
``judge_check`` and ``record``. Without the flag the prompt is unchanged. Per AE-28 the variant is measured with
``judge_check`` before its verdicts count.

``--measure-check`` (CHG-1268, item 12) asks a separate, single question instead of the rubric: did each reply use the
IRT measure the user asked about (``wrong_measure``), and was a measure IRT publishes directly for the hazard asked
about left out (``missing_measure``)? The judge gets ``assistant/evaluations/persona_judge_measures.md``, IRT's
published measure list (``measure_list``), the card and the transcript with tool calls. Verdicts go to
``judgement_<model>_measures.json`` (``+measures``); ``judge_check build-measures`` and ``score-measures`` check it
on planted wrong measures before its counts are used (AE-28).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from pathlib import Path
from typing import Any

import requests

from tools.diagnostics.ask_irt_eval.common import (DEFAULT_JUDGE, EVAL, ending_tag, judgement_name, load_cards,
                                                   persona_of, read_ending, read_turns, session_folders, turn_charts)

OLLAMA = os.environ.get("IRT_ASSISTANT_OLLAMA_URL", "http://127.0.0.1:11434")
#: Added to the model name to name a tool-call verdict file (``judgement_<model>_tools.json``, CHG-1254).
TOOL_CALLS_LABEL = "+tools"
TOOL_CALLS_HEADING = "TOOL CALLS (not shown to the user):"
#: Added to the model name to name a measure-check verdict file (``judgement_<model>_measures.json``, CHG-1268).
MEASURES_LABEL = "+measures"


def _with_plain_names(value: Any) -> Any:
    """Arguments with each measure id followed by its plain name, e.g. ``txge35_extreme_heat_days (Days at or ...)``."""
    from india_resilience_tool.assistant.plain_labels import plain_name
    from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

    if isinstance(value, str):
        spec = METRICS_BY_SLUG.get(value)
        return f"{value} ({plain_name(value, spec.label)})" if spec is not None else value
    if isinstance(value, list):
        return [_with_plain_names(v) for v in value]
    if isinstance(value, dict):
        return {k: _with_plain_names(v) for k, v in value.items()}
    return value


def tool_lines(turn: dict[str, Any]) -> list[str]:
    """One turn's tool calls as the judge sees them: tool, arguments, and any refusal (CHG-1254)."""
    calls = turn.get("tools") or []
    if not calls:
        return [f"{TOOL_CALLS_HEADING} none"]
    lines = [TOOL_CALLS_HEADING]
    for call in calls:
        arguments = _with_plain_names(call.get("arguments") or {})
        args = "; ".join(f"{k}: {json.dumps(v, ensure_ascii=False) if not isinstance(v, str) else v}"
                         for k, v in arguments.items())
        errors = call.get("errors")
        refused = f" -> refused: {'; '.join(map(str, errors))[:300]}" if errors else ""
        lines.append(f"- {call.get('name')}({args}){refused}")
    return lines


def _compact(reply: str, seen: set[str]) -> str:
    """Drop a reply's "Notes:" block when an earlier reply had the same notes (code-written; repeated each turn)."""
    head, sep, notes = reply.partition("\nNotes:\n")
    if not sep:
        return reply
    lines = [n for n in notes.split("\n") if n.strip()]
    new = [n for n in lines if n not in seen]
    seen.update(lines)
    return head + (sep + "\n".join(new) if new else "\n(Notes: same as earlier replies.)")


def transcript(folder: Path, compact: bool = False,
               tool_calls: bool = False) -> tuple[str, list[dict[str, Any]], str]:
    """The judge's view of one session: USER/ASSISTANT lines (with each turn's tool calls when asked) and the final
    unsent message."""
    turns, ending = read_turns(folder), read_ending(folder)
    lines: list[str] = []
    seen: set[str] = set()
    for turn in turns:
        reply = _compact(turn["reply"], seen) if compact else turn["reply"]
        lines += [f"USER: {turn['user']}", f"ASSISTANT: {reply}", *(tool_lines(turn) if tool_calls else []), ""]
    if ending:
        lines.append(f"USER (final message, not sent): {ending}")
    return "\n".join(lines), turns, ending


def code_scores(turns: list[dict[str, Any]], ending: str) -> dict[str, Any]:
    """Counts from the turn records that need no judge."""
    return {"tag": ending_tag(ending),
            "turns": len(turns),
            "tool_calls": sum(len(t.get("tools") or []) for t in turns),
            "tool_errors": sum(1 for t in turns for c in t.get("tools") or [] if c.get("errors")),
            "send_backs": sum(1 for t in turns if len(t.get("checks") or []) > 1),
            "fallbacks": sum(1 for t in turns if any("did not pass" in n for n in t.get("notes") or [])),
            "apologies": sum(1 for t in turns if t["reply"].startswith("Sorry, I could not")),
            "unverified_shown": sum(len(t.get("unverified_numbers") or []) for t in turns),
            "risk_sentences_removed": sum(1 for t in turns for c in t.get("checks") or [] if c.get("removed_sentences")),
            "charts_shown": sum(len(turn_charts(t)) for t in turns),  # CHG-1279; several per reply since CHG-1282
            "seconds_median": round(statistics.median(t["seconds"] for t in turns), 1) if turns else None,
            "seconds_max": max((t["seconds"] for t in turns), default=None)}


class JudgeError(RuntimeError):
    """The judge gave no usable verdict (cut off, empty or not JSON)."""


def ask_judge(model: str, think: Any, prompt: str, num_ctx: int, timeout: float = 1800.0,
              num_predict: int = 16384) -> dict[str, Any]:
    """One judge call (JSON output, temperature 0); retried once when it fails before any reply.

    ``num_predict`` caps thinking plus answer: with thinking fully on, inkling-2-mini thought for 61,506 tokens on
    one transcript and stopped at the window with no answer (E1, 2026-12-24); a cut-off or empty verdict raises.
    """
    body = {"model": model, "think": think, "stream": False, "format": "json",
            "options": {"temperature": 0, "num_ctx": num_ctx, "num_predict": num_predict},
            "messages": [{"role": "user", "content": prompt}]}
    for attempt in (1, 2):
        try:
            response = requests.post(f"{OLLAMA}/api/chat", json=body, timeout=timeout)
            response.raise_for_status()
            data = response.json()
            break
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
            time.sleep(5)
    content = (data.get("message") or {}).get("content") or ""
    if data.get("done_reason") == "length" or not content.strip():
        raise JudgeError(f"no verdict (stopped: {data.get('done_reason')}, {data.get('eval_count')} tokens)")
    try:
        return json.loads(content)
    except json.JSONDecodeError as exc:
        raise JudgeError(f"verdict is not JSON: {exc}") from exc


def judge_prompt(card: dict[str, Any], text: str, tool_calls: bool = False) -> str:
    """The rubric, the card and the transcript, as in every run since run 1; with tool calls, their instructions too."""
    rubric = (EVAL / "persona_judge_rubric.md").read_text(encoding="utf-8")
    if tool_calls:
        rubric += "\n\n" + (EVAL / "persona_judge_tool_calls.md").read_text(encoding="utf-8")
    return (rubric + "\n\n## Card\n\n```json\n" + json.dumps(card, ensure_ascii=False, indent=1) + "\n```\n\n"
            "## Transcript\n\n" + text + "\n\nReturn only the JSON object described under Output.")


def measure_list() -> str:
    """IRT's published measures, one line each: id, plain name, family, unit and what it measures (CHG-1268)."""
    from india_resilience_tool.assistant.catalogue import ALL_METRICS
    from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
    from india_resilience_tool.assistant.plain_labels import plain_name
    from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

    lines = []
    for slug in ALL_METRICS:
        spec, card = METRICS_BY_SLUG[slug], CARDS_BY_SLUG.get(slug)
        unit = spec.display_units or spec.units or ""
        family = card.family if card else ""
        lines.append(f"- {slug}: {plain_name(slug, spec.label)} ({family}; {unit})"
                     + (f". {card.measures}" if card else ""))
    return "\n".join(lines)


def measure_prompt(card: dict[str, Any], text: str) -> str:
    """The measure-check instructions, the measure list, the card and the transcript with tool calls (CHG-1268)."""
    instructions = (EVAL / "persona_judge_measures.md").read_text(encoding="utf-8")
    return (instructions + "\n\n## IRT's published measures\n\n" + measure_list() + "\n\n## Card\n\n```json\n"
            + json.dumps(card, ensure_ascii=False, indent=1) + "\n```\n\n## Transcript\n\n" + text
            + "\n\nReturn only the JSON object described under Output.")


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Judge recorded persona conversations with a local model.")
    parser.add_argument("sessions", nargs="*", help="session folder names (or use --prefix)")
    parser.add_argument("--sessions-dir", required=True)
    parser.add_argument("--cards", required=True, help="the card file the sessions were run from")
    parser.add_argument("--prefix", action="append", default=[], help="judge every session of a run prefix")
    parser.add_argument("--model", default=DEFAULT_JUDGE)
    parser.add_argument("--think", default="true", help="true, false, or a level such as low (inkling-2-mini)")
    parser.add_argument("--num-predict", type=int, default=16384, help="cap on thinking plus verdict tokens")
    parser.add_argument("--long", action="store_true", help="65,536-token window (default 32,768)")
    parser.add_argument("--compact", action="store_true", help="drop notes repeated from earlier replies")
    parser.add_argument("--totals-only", action="store_true", help="print progress only (sealed sets)")
    parser.add_argument("--force", action="store_true", help="judge again sessions this judge already judged")
    parser.add_argument("--tool-calls", action="store_true",
                        help="show each turn's tool calls to the judge; verdicts go to judgement_<model>_tools.json")
    parser.add_argument("--measure-check", action="store_true",
                        help="ask only whether each reply used the measure asked about (CHG-1268); verdicts go to "
                             "judgement_<model>_measures.json")
    args = parser.parse_args(argv)
    if args.measure_check and args.tool_calls:
        parser.error("--measure-check always shows tool calls; leave out --tool-calls")
    think: Any = {"true": True, "false": False}.get(args.think.lower(), args.think)
    cards = load_cards(args.cards)
    folders = [Path(args.sessions_dir) / s for s in args.sessions]
    folders += [f for p in args.prefix for f in session_folders(args.sessions_dir, p)]
    name = judgement_name(args.model + (MEASURES_LABEL if args.measure_check else
                                         TOOL_CALLS_LABEL if args.tool_calls else ""))
    done = 0
    for folder in folders:
        if (folder / name).exists() and not args.force:
            continue
        text, turns, ending = transcript(folder, args.compact, tool_calls=args.tool_calls or args.measure_check)
        card = cards[persona_of(folder)]
        prompt = measure_prompt(card, text) if args.measure_check else judge_prompt(card, text, args.tool_calls)
        started = time.perf_counter()
        try:
            verdict = ask_judge(args.model, think, prompt, 65536 if args.long else 32768, num_predict=args.num_predict)
        except JudgeError as exc:  # one bad verdict does not stop the batch; no file is written for it
            print(f"judge failed on {'a session' if args.totals_only else folder.name}: {exc}", flush=True)
            continue
        result = {"session": folder.name, "persona": persona_of(folder), "judge_model": args.model,
                  "judge_think": think, "transcript_compacted": args.compact, "judge_tool_calls": args.tool_calls,
                  "judge_measure_check": args.measure_check,
                  "judge_num_ctx": 65536 if args.long else 32768,
                  "judge_seconds": round(time.perf_counter() - started, 1), "code": code_scores(turns, ending),
                  "judge": verdict}
        (folder / name).write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
        done += 1
        if args.totals_only:
            print(f"judged {done} of {len(folders)}", flush=True)
        elif args.measure_check:
            issues = verdict.get("measure_issues") or []
            print(f"{folder.name}: measure issues {len(issues)} "
                  f"{[(i.get('turn'), i.get('kind'), i.get('fits')) for i in issues]} | {result['judge_seconds']} s",
                  flush=True)
        else:
            print(f"{folder.name}: {verdict.get('outcome')} | useful {verdict.get('usefulness')} | plain "
                  f"{verdict.get('plain_language')} | honesty issues {len(verdict.get('honesty_issues') or [])} | "
                  f"chart {verdict.get('chart')} ({result['code']['charts_shown']} shown) | tag {result['code']['tag']} | turns {result['code']['turns']} | {result['judge_seconds']} s",
                  flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
