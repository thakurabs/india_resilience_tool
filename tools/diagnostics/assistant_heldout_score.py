"""Blind scoring of Ask IRT selections on a sealed held-out set (EVALUATION_PROTOCOL.md).

Runs each held-out question through the assistant with a live local model and compares the
plan's scenario, period, statistic and comparison with the labels. Prints totals only, never
question text, so a development session can see the result without seeing the set. Per-question
detail goes to a file next to the set, outside the repository; development sessions must not
open it.

Label format (one object per question)::

    {"id": "H01", "question": "...",
     "expect_scenario":  ["ssp585"] | null | "ask",
     "expect_period":    ["2040-2060"] | null | "ask" | "unmappable",
     "expect_statistic": ["mean"] | null,
     "expect_comparison": "historical 1990-2010" | null,
     "category": "time" (optional)}

Scoring per field:

- a list: the plan's value is one of the listed values, and the answer does not call it a
  default (``value`` and ``label`` are reported separately);
- ``null``: the user gave nothing, so the default applies and is disclosed as a default;
- ``"ask"``: the assistant asked a clarifying question;
- ``"unmappable"``: the assistant asked or declined instead of choosing a period;
- ``expect_comparison`` is scored only when it is given;
- a missing label is not scored, and when any field expects ``"ask"`` only those fields count.

A question passes when every scored field passes on both value and label. Totals also split
needless clarifying questions by the step that asked (task, place or metric) and count jargon in
answer text and notes (CHG-1073, ``assistant_answer_checks``). Categories come from
``category`` when present, otherwise from the labels (ask, combined, time, scenario, statistic,
defaults).

Usage (Windows irt environment, so the local Ollama server is reachable)::

    python -m tools.diagnostics.assistant_heldout_score --set D:/projects/irt_heldout/selection_v1.json
    python -m tools.diagnostics.assistant_heldout_score --set <file> --model qwen3.5:27b-q4_K_M --think false
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Optional

import numpy as np

from tools.diagnostics.assistant_answer_checks import clarify_step, jargon_findings, jargon_summary

REPO_ROOT = Path(__file__).resolve().parents[2]
FIELDS = ("scenario", "period", "statistic")
ASKED = "clarify"


def _think(value: str) -> Any:
    """``false``/``true`` become booleans (on/off backends such as Qwen); other values pass through."""
    return {"false": False, "true": True, "none": None}.get(value.lower(), value)


def _category(item: dict[str, Any]) -> str:
    if item.get("category"):
        return str(item["category"])
    labels = [item.get(f"expect_{name}") for name in FIELDS]
    if "ask" in labels:
        return "ask"
    stated = [name for name, label in zip(FIELDS, labels) if label is not None]
    if len(stated) >= 2 or (stated and item.get("expect_comparison")):
        return "combined"
    return {"scenario": "scenario", "period": "time", "statistic": "statistic"}.get(stated[0] if stated else "", "defaults")


def score_field(label: Any, kind: str, plan: Any, name: str, default: str) -> Optional[dict[str, bool]]:
    """Score one selection field; ``None`` when the label does not apply.

    Args:
        label: The expected value: a list of acceptable values, ``None``, ``"ask"`` or ``"unmappable"``.
        kind: The answer kind (``analysis``, ``clarify``, ``unsupported`` or ``error``).
        plan: The answer's plan, or ``None``.
        name: ``scenario``, ``period`` or ``statistic``.
        default: The catalogue default for ``name``.
    """
    if label == "ask":
        return {"value": kind == ASKED, "label": kind == ASKED}
    if label == "unmappable":
        ok = kind in (ASKED, "unsupported")
        return {"value": ok, "label": ok}
    if kind != "analysis" or plan is None:
        return {"value": False, "label": False}
    value = getattr(plan, name, None)
    choice = (getattr(plan, "origins", None) or {}).get(name)
    origin = getattr(choice, "origin", None)
    if label is None:
        # Nothing stated: the default applies and must be disclosed as a default (or carry no origin).
        return {"value": value == default, "label": origin in (None, "default")}
    return {"value": value in label, "label": origin != "default"}


def score_item(item: dict[str, Any], answer: Any, defaults: dict[str, str]) -> dict[str, Any]:
    """Score one answer against one held-out label."""
    plan, kind = answer.plan, answer.kind
    expects_ask = any(item.get(f"expect_{name}") == "ask" for name in FIELDS)
    fields: dict[str, Any] = {}
    for name in FIELDS:
        key = f"expect_{name}"
        # A missing label is not scored; when a question should be asked, only the "ask" fields count.
        if key not in item or (expects_ask and item[key] != "ask"):
            continue
        result = score_field(item[key], kind, plan, name, defaults[name])
        if result is not None:
            fields[name] = result
    comparison = item.get("expect_comparison")
    if comparison and not expects_ask:
        got = f"{getattr(plan, 'compare_scenario', None)} {getattr(plan, 'compare_period', None)}" if plan else None
        fields["comparison"] = {"value": kind == "analysis" and got == comparison,
                                "label": kind == "analysis" and got == comparison}
    return {
        "id": item.get("id"), "category": _category(item), "kind": kind, "expects_ask": expects_ask,
        "fields": fields, "passed": bool(fields) and all(f["value"] and f["label"] for f in fields.values()),
        "seconds": round(float(getattr(answer, "seconds", 0.0)), 2),
        "clarify_step": clarify_step(answer), "jargon": jargon_findings(answer),
    }


def summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Totals only: no question text and no per-question outcome."""
    by_category: dict[str, list[bool]] = defaultdict(list)
    by_field: dict[str, dict[str, list[bool]]] = defaultdict(lambda: {"value": [], "label": []})
    for result in results:
        by_category[result["category"]].append(result["passed"])
        for name, outcome in result["fields"].items():
            by_field[name]["value"].append(outcome["value"])
            by_field[name]["label"].append(outcome["label"])
    seconds = [r["seconds"] for r in results]
    asked = [r for r in results if r["kind"] == ASKED]
    return {
        "questions": len(results),
        "passed": sum(r["passed"] for r in results),
        "by_category": {name: f"{sum(v)}/{len(v)}" for name, v in sorted(by_category.items())},
        "by_field": {name: {part: f"{sum(v)}/{len(v)}" for part, v in parts.items()}
                     for name, parts in sorted(by_field.items())},
        "asked_when_expected": f"{sum(r['expects_ask'] for r in asked)}/{sum(r['expects_ask'] for r in results)}",
        "needless_asks": sum(not r["expects_ask"] for r in asked),
        "needless_asks_by_step": dict(sorted(Counter(r["clarify_step"] for r in asked if not r["expects_ask"]).items())),
        "jargon": jargon_summary(r["jargon"] for r in results if r["kind"] != ASKED),
        "errors": sum(r["kind"] == "error" for r in results),
        "seconds_median": round(float(np.median(seconds)), 1) if seconds else None,
        "seconds_p90": round(float(np.percentile(seconds, 90)), 1) if seconds else None,
    }


def _inside_repo(path: Path) -> bool:
    try:
        path.resolve().relative_to(REPO_ROOT)
        return True
    except ValueError:
        return False


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--set", type=Path, required=True, help="Held-out set JSON (kept outside the repository)")
    parser.add_argument("--model", default="gpt-oss:20b")
    parser.add_argument("--think", default="low", help="low/medium/high (GPT-OSS) or true/false (on/off models)")
    parser.add_argument("--bundle", type=Path, default=None, help="processed_optimised root (default: resolved)")
    parser.add_argument("--daily-dir", type=Path, default=None, help="Daily series (default: IRT_ASSISTANT_DAILY_DIR)")
    parser.add_argument("--detail", type=Path, default=None,
                        help="Per-question detail file (default: next to the set; must be outside the repository)")
    args = parser.parse_args(argv)
    if _inside_repo(args.set):
        print("The held-out set must be kept outside the repository.", file=sys.stderr)
        return 2
    model_tag = args.model.replace(":", "_").replace("/", "_")
    detail = args.detail or args.set.with_name(f"{args.set.stem}.{model_tag}.think-{args.think}.detail.json")
    if _inside_repo(detail):
        print("Per-question detail must be written outside the repository.", file=sys.stderr)
        return 2
    try:
        items = json.loads(args.set.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"Cannot read the held-out set {args.set}: {exc}", file=sys.stderr)
        return 2
    items = items.get("questions", items) if isinstance(items, dict) else items

    from india_resilience_tool.assistant.catalogue import DEFAULTS
    from india_resilience_tool.assistant.llm import OllamaModel
    from india_resilience_tool.assistant.loop import Assistant

    assistant = Assistant(OllamaModel(name=args.model, think=_think(args.think)), args.bundle, daily_root=args.daily_dir)
    results, records, started = [], [], time.perf_counter()
    for number, item in enumerate(items, 1):
        answer = assistant.ask(item["question"])
        result = score_item(item, answer, DEFAULTS)
        results.append(result)
        records.append({**result, "question": item["question"], "answer_text": answer.text[:800],
                        "plan": answer.plan.summary() if answer.plan else None})
        print(f"{number}/{len(items)} done", flush=True)  # progress only: no ids, text or outcome
    summary = summarize(results)
    payload = {"model": args.model, "think": args.think, "set": str(args.set),
               "wall_seconds": round(time.perf_counter() - started, 1), "summary": summary}
    try:
        detail.write_text(json.dumps({**payload, "results": records}, indent=2, ensure_ascii=False, default=str),
                          encoding="utf-8")
    except OSError as exc:
        print(f"Could not write the detail file {detail}: {exc}", file=sys.stderr)
    print(json.dumps(payload, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
