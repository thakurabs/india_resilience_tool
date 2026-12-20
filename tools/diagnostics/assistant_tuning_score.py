"""Score Ask IRT planning against the labelled development set (CHG-1024, CHG-1077).

Runs each question through the assistant with a live local model and compares the outcome with
its labels. By default the development set is the tuning set plus the approved selection batches
(``assistant/evaluations/tuning_set.json``, ``dev_selection_batch1.json``,
``dev_selection_batch2.json``). Reports:

- kind accuracy (answered, asked or declined as labelled);
- task accuracy (planner task among the acceptable tasks);
- metric accuracy (chosen metrics non-empty and all acceptable);
- selection accuracy for questions with selection labels: scenario, period, statistic and
  comparison, each on value and on honest labelling (rules shared with the held-out scorer in
  ``assistant_answer_checks``; CHG-1077);
- journey labels (CHG-1108): the level answered at (``expect_level``), the place answered about
  (``expect_place``: state, district, block), the area a block ranking covers (``expect_scope``)
  and a briefing's template, focus, sections, formats and labelled gaps (``expect_briefing``).
  They are checked only on answers and briefings, not on questions or declines. The checks read
  ``plan.level``, ``plan.places`` (a block place carries ``block``), ``plan.state`` with
  ``plan.scope_district``, and ``answer.briefing``; the wave 1 build adds the fields that do not
  exist yet, and until then those items fail;
- pass counts by category (journey items by conversation), the wave 1 exit count, needless
  clarifications (also by the step that asked), jargon counts, errors, median and 90th-percentile
  answer time and model calls.

A follow-up question lists its earlier turns in ``setup``: they are asked first, each later turn
carrying the previous plan (or answering a clarification), and only the follow-up is scored.
Expected caveats (``expect_caveat``) are counted but not yet scored.

Writes one JSON results file to ``--out`` (keep it outside the repository, for example in a
scratch folder). Reads the published bundle; writes nothing else.

Usage:
    python -m tools.diagnostics.assistant_tuning_score --think low --out scratch/tuning/low.json
    python -m tools.diagnostics.assistant_tuning_score --model qwen3.5:27b-q4_K_M --think false --out q.json
    python -m tools.diagnostics.assistant_tuning_score --set assistant/evaluations/tuning_set.json --ids T05 --out m.json
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Callable, Optional

import numpy as np

from tools.diagnostics.assistant_wave2_checks import wave2_checks
from tools.diagnostics.assistant_wave3_checks import BandRecompute, task_matches, wave3_checks
from tools.diagnostics.assistant_answer_checks import (
    clarify_step, has_selection_labels, jargon_findings, jargon_summary, parse_think, score_selections,
)

EVALUATIONS = Path(__file__).resolve().parents[2] / "assistant" / "evaluations"
DEFAULT_SET = EVALUATIONS / "tuning_set.json"
DEFAULT_SETS = (DEFAULT_SET, EVALUATIONS / "dev_selection_batch1.json", EVALUATIONS / "dev_selection_batch2.json",
                EVALUATIONS / "dev_selection_batch3.json")


#: Send-back reasons by the check that raised them, matched on the planner's message wording (CHG-1084
#: follow-up). Quote checks are the ones the CHG-1084 kill criterion counts.
SEND_BACK_CHECKS: tuple[tuple[str, re.Pattern], ...] = (
    ("quote_not_in_question", re.compile(r"^evidence\.\w+ \".*\" is not in the question")),
    ("quote_sets_two_fields", re.compile(r"^the words \".*\" are quoted for both")),
    ("no_words_for_value", re.compile(r"^no words in the question set ")),
    ("quote_value_mismatch", re.compile(r"^the words \".*\" give ")),
    ("contradicts_wording", re.compile(r"^the user asked for ")),
)
QUOTE_CHECKS = frozenset({"quote_not_in_question", "quote_sets_two_fields", "no_words_for_value", "quote_value_mismatch"})


def send_backs(answer: Any) -> list[dict[str, Any]]:
    """Every rejected model reply in an answer's trace, with the check behind each reason."""
    found = []
    for step in answer.trace:
        for reason in [*(step.get("errors") or []), *(step.get("problems") or [])]:
            check = next((name for name, pattern in SEND_BACK_CHECKS if pattern.search(str(reason))), "other")
            found.append({"step": step.get("step"), "attempt": step.get("attempt"), "check": check,
                          "reason": str(reason)[:300]})
    return found


def daily_matches(expected: dict[str, Any], query: Any) -> bool:
    """Whether a daily calculation used the labelled variable, daily condition and months (T37: nights on tasmin).

    ``months`` [] means the whole year. A daily answer without a query (for example a published metric chosen
    instead) does not match.
    """
    if query is None:
        return False
    condition = getattr(query, "daily_condition", None)
    months = tuple(expected.get("months") or range(1, 13))
    return (query.variable == expected["variable"] and condition is not None
            and condition.comparator == expected["comparator"] and float(condition.threshold) == float(expected["value"])
            and tuple(sorted(query.months)) == months)


def _same(a: Any, b: Any) -> bool:
    return str(a or "").strip().casefold() == str(b or "").strip().casefold()


def place_matches(expected: dict[str, Any], places: Any) -> bool:
    """True when one planned place has the expected state, district and block (``None`` = a district).

    A district with a single block of the same name (Chennai) matches both levels (wave 3 label review, CHG-1152).
    """
    def same_block(place: Any) -> bool:
        block = place.get("block") if isinstance(place, dict) else getattr(place, "block", None)
        district = place.get("district") if isinstance(place, dict) else getattr(place, "district", None)
        wanted = expected.get("block")
        return (_same(block, wanted) or (wanted is None and _same(block, district))
                or (block is None and _same(wanted, expected.get("district"))))

    def field(place: Any, name: str) -> Any:
        return place.get(name) if isinstance(place, dict) else getattr(place, name, None)

    return any(_same(field(place, "state"), expected.get("state")) and _same(field(place, "district"),
               expected.get("district")) and same_block(place) for place in places or [])


def scope_matches(expected: dict[str, Any], plan: Any) -> bool:
    """True when a ranking covers the expected state and, for a district scope, that district only."""
    return (_same(getattr(plan, "state", None), expected.get("state"))
            and _same(getattr(plan, "scope_district", None), expected.get("district")))


def briefing_matches(expected: dict[str, Any], briefing: Any) -> bool:
    """True when a briefing has the expected template and focus and at least the expected sections, formats and gaps."""
    if not isinstance(briefing, dict):
        return False
    focus_ok = ((expected.get("focus") is None or briefing.get("focus") == expected["focus"])
                and (not expected.get("focus_any_of") or briefing.get("focus") in expected["focus_any_of"]))
    # Wave 3 keys (CHG-1152/1153): places covered, exact chart count, summary sentence limit.
    places_ok = all(place_matches(p, briefing.get("places") or []) for p in expected.get("places") or [])
    charts_ok = expected.get("charts") is None or briefing.get("charts") == expected["charts"]
    sentences_ok = (expected.get("max_summary_sentences") is None
                    or (briefing.get("summary_sentences") or 0) <= expected["max_summary_sentences"])
    return (briefing.get("template") == expected.get("template") and focus_ok and places_ok and charts_ok
            and sentences_ok
            and all(set(expected.get(key) or []) <= set(briefing.get(field) or [])
                    for key, field in (("required_sections", "sections"), ("formats", "formats"),
                                       ("gaps_labelled", "gaps_labelled"))))


def score_answer(item: dict[str, Any], answer: Any, defaults: Optional[dict[str, str]] = None,
                 setup_kinds: Optional[list[str]] = None, setup_answers: Optional[list[Any]] = None,
                 runnable: Optional[Callable[[dict[str, Any]], bool]] = None,
                 bands: Optional[Any] = None) -> dict[str, Any]:
    """Compare one answer with its labels. ``None`` means the check does not apply.

    Args:
        item: One labelled question.
        answer: The assistant's answer.
        defaults: Catalogue defaults, needed to score selection labels; selections are skipped when omitted.
        setup_kinds: Kinds of the item's setup turns (wave 2 question counting).
        setup_answers: The setup turns' answers (wave 2 carry-over and re-explaining checks).
        runnable: The build's check that an option's ``maps_to`` is a plan IRT can run
            (``Assistant.plan_is_runnable``, CHG-1144); 'answerable' checks fail without it.
    """
    plan = answer.plan
    task = getattr(plan, "task", None)
    metrics = [m.slug for m in getattr(plan, "metrics", [])] if plan else []
    expected_kind, tasks, allowed = item.get("expect_kind"), item.get("expect_tasks") or [], item.get("expect_metrics")
    kinds = expected_kind if isinstance(expected_kind, list) else [expected_kind] if expected_kind else []
    kind_ok = None if not kinds else answer.kind in kinds
    task_ok = None
    if answer.kind != "clarify" and tasks:
        task_ok = task in tasks or ("wave3_exit" in item and task_matches(task, tasks, answer))
    metric_ok = None
    if allowed is not None and answer.kind == "analysis":
        metric_ok = bool(metrics) and set(metrics) <= set(allowed)
    needless_ask = answer.kind == "clarify" and bool(kinds) and "clarify" not in kinds
    # Method subject (composite index, external source) and number-free clarifying options (label review, CHG-1083).
    subject_ok = (None if not item.get("expect_subject") or answer.kind != "analysis"
                  else getattr(plan, "method_subject", None) == item["expect_subject"])
    options_ok = None
    if item.get("expect_no_numbers_in_options") and answer.kind == "clarify":
        options_ok = not any(ch.isdigit() for option in getattr(plan, "clarify_options", []) or [] for ch in option)
    daily_ok = None
    if item.get("expect_daily") and answer.kind == "analysis":
        daily_ok = daily_matches(item["expect_daily"], getattr(plan, "daily_query", None))
    selections: dict[str, Any] = {}
    # An expected question or decline chooses no selections, so its null selection labels are not scored (CHG-1108).
    expected_no_analysis = answer.kind in ("clarify", "unsupported") and answer.kind in kinds
    wave2 = "expect_mode" in item  # wave 2 conversation labels (CHG-1118)
    if wave2 and (task == "method" or getattr(plan, "snapshot", False)):
        # Selection labels are not scored on method answers (wave 2 grading rule) or on snapshot-only plans, which
        # have no scenario, period or statistic (user decision 2026-12-13, W2-60..62).
        expected_no_analysis = True
    if defaults is not None and has_selection_labels(item) and not expected_no_analysis:
        selections, _ = score_selections(item, answer, defaults)
    selection_ok = all(f["value"] and f["label"] for f in selections.values()) if selections else None
    # Journey labels (CHG-1108): checked on answers and briefings only.
    answered = answer.kind in ("analysis", "briefing") and plan is not None
    # A label may list several acceptable levels (a one-block district matches both, user decision 2026-12-13 (9));
    # comparing a list with == never matched, so every such item failed its level check (CHG-1186).
    expect_level = item.get("expect_level")
    level_ok = ((getattr(plan, "level", None) in expect_level if isinstance(expect_level, list)
                 else getattr(plan, "level", None) == expect_level) if answered and expect_level else None)
    place_ok = (place_matches(item["expect_place"], getattr(plan, "places", None))
                if answered and item.get("expect_place") else None)
    scope_ok = scope_matches(item["expect_scope"], plan) if answered and item.get("expect_scope") else None
    briefing_ok = (briefing_matches(item["expect_briefing"], getattr(answer, "briefing", None))
                   if answer.kind == "briefing" and item.get("expect_briefing") else None)
    extra = (wave2_checks(item, answer, list(setup_kinds or []), list(setup_answers or []), runnable=runnable) if wave2 else {})
    wave3 = (wave3_checks(item, answer, list(setup_kinds or []), bands=bands) if "wave3_exit" in item else {})  # CHG-1153
    checks = [value for value in (kind_ok, task_ok, metric_ok, selection_ok, subject_ok, options_ok, daily_ok,
                                  level_ok, place_ok, scope_ok, briefing_ok, *extra.values(), *wave3.values())
              if value is not None]
    category = item.get("category") or (f"conversation {item['conversation']}" if item.get("conversation") else "tuning")
    return {"id": item["id"], "category": category, "kind": answer.kind, "task": task,
            "metrics": metrics, "kind_ok": kind_ok, "task_ok": task_ok, "metric_ok": metric_ok,
            "selection_ok": selection_ok, "selections": selections, "needless_ask": needless_ask,
            "subject_ok": subject_ok, "options_ok": options_ok, "daily_ok": daily_ok,
            "level_ok": level_ok, "place_ok": place_ok, "scope_ok": scope_ok, "briefing_ok": briefing_ok,
            "wave1_exit": item.get("wave1_exit"), "wave2_exit": item.get("wave2_exit"),
            "c13_mode": item.get("c13_mode"), "wave2": extra, "wave3": wave3,
            "wave3_exit": item.get("wave3_exit"), "wave2_regression": item.get("wave2_regression"),
            "mode": getattr(answer, "mode", None), "clarity": getattr(plan, "clarity", None),
            "expects_caveat": bool(item.get("expect_caveat")),
            "passed": all(checks) and not needless_ask and answer.kind != "error",
            "seconds": round(answer.seconds, 2), "model_calls": answer.stats.get("model_calls"),
            "revisions": answer.stats.get("revisions"), "send_backs": send_backs(answer), "text": answer.text,  # full text for plain-language grading (CHG-1115)
            "clarify_step": clarify_step(answer), "jargon": jargon_findings(answer)}


def summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Accuracy shares, pass counts by category, selection accuracy and timing over scored results."""
    def share(name: str) -> Optional[dict[str, int]]:
        values = [r[name] for r in results if r.get(name) is not None]
        return {"ok": sum(values), "of": len(values)} if values else None
    by_category: dict[str, list[bool]] = defaultdict(list)
    by_field: dict[str, dict[str, list[bool]]] = defaultdict(lambda: {"value": [], "label": []})
    for result in results:
        by_category[result.get("category", "tuning")].append(result["passed"])
        for name, outcome in (result.get("selections") or {}).items():
            by_field[name]["value"].append(outcome["value"])
            by_field[name]["label"].append(outcome["label"])
    seconds = [r["seconds"] for r in results]
    return {"questions": len(results), "passed": sum(r["passed"] for r in results),
            "by_category": {name: f"{sum(v)}/{len(v)}" for name, v in sorted(by_category.items())},
            "kind": share("kind_ok"), "task": share("task_ok"), "metric": share("metric_ok"),
            "method_subject": share("subject_ok"), "clarify_options_without_numbers": share("options_ok"),
            "daily_calculation": share("daily_ok"),
            "level": share("level_ok"), "place": share("place_ok"), "scope": share("scope_ok"),
            "briefing": share("briefing_ok"),
            "wave1_exit_passed": (f"{sum(r['passed'] for r in results if r.get('wave1_exit'))}/"
                                  f"{sum(1 for r in results if r.get('wave1_exit'))}"
                                  if any(r.get("wave1_exit") for r in results) else None),
            "wave2_exit_passed": (f"{sum(r['passed'] for r in results if r.get('wave2_exit'))}/"
                                  f"{sum(1 for r in results if r.get('wave2_exit'))}"
                                  if any(r.get("wave2_exit") for r in results) else None),
            "wave2_checks": ({name: f"{sum(v)}/{len(v)}" for name, v in sorted(_wave2_outcomes(results).items())}
                             or None),
            "wave3_exit_passed": (f"{sum(r['passed'] for r in results if r.get('wave3_exit'))}/"
                                  f"{sum(1 for r in results if r.get('wave3_exit'))}"
                                  if any(r.get("wave3_exit") for r in results) else None),
            "wave2_regression_passed": (f"{sum(r['passed'] for r in results if r.get('wave2_regression'))}/"
                                        f"{sum(1 for r in results if r.get('wave2_regression'))}"
                                        if any(r.get("wave2_regression") for r in results) else None),
            "wave3_checks": ({name: f"{sum(v)}/{len(v)}" for name, v in sorted(_wave2_outcomes(results, "wave3").items())}
                             or None),
            "by_c13_mode": ({mode: f"{sum(v)}/{len(v)}" for mode, v in sorted(_by_mode(results).items())} or None),
            "selection": share("selection_ok"),
            "selection_by_field": {name: {part: f"{sum(v)}/{len(v)}" for part, v in parts.items()}
                                   for name, parts in sorted(by_field.items())},
            "needless_asks": sum(r["needless_ask"] for r in results),
            "needless_asks_by_step": dict(sorted(Counter(r["clarify_step"] for r in results
                                                         if r["needless_ask"]).items())),
            "caveats_expected_not_scored": sum(r.get("expects_caveat", False) for r in results),
            "jargon": jargon_summary(r["jargon"] for r in results if r["kind"] != "clarify"),
            "errors": sum(r["kind"] == "error" for r in results),
            "seconds_p50": round(float(np.percentile(seconds, 50)), 2) if seconds else None,
            "seconds_p90": round(float(np.percentile(seconds, 90)), 2) if seconds else None,
            "model_calls_total": sum(r["model_calls"] or 0 for r in results),
            "send_backs_by_check": dict(sorted(Counter(b["check"] for r in results
                                                       for b in r.get("send_backs") or []).items())),
            "questions_with_quote_send_back": sum(any(b["check"] in QUOTE_CHECKS for b in r.get("send_backs") or [])
                                                  for r in results)}


def _wave2_outcomes(results: list[dict[str, Any]], key: str = "wave2") -> dict[str, list[bool]]:
    outcomes: dict[str, list[bool]] = defaultdict(list)
    for result in results:
        for name, value in (result.get(key) or {}).items():
            if value is not None:
                outcomes[name].append(value)
    return outcomes


def _by_mode(results: list[dict[str, Any]]) -> dict[str, list[bool]]:
    modes: dict[str, list[bool]] = defaultdict(list)
    for result in results:
        if result.get("wave2") is not None and "c13_mode" in result and result.get("wave2"):
            modes[result.get("c13_mode") or "not need-finding"].append(result["passed"])
    return modes


def load_items(paths: list[Path]) -> list[dict[str, Any]]:
    """Questions from one or more labelled sets, each tagged with its file name.

    Raises:
        ValueError: when a file cannot be read, lacks ``questions``, or repeats an id.
    """
    items, seen = [], set()
    for path in paths:
        try:
            questions = json.loads(path.read_text(encoding="utf-8"))["questions"]
        except (OSError, ValueError, KeyError) as exc:
            raise ValueError(f"Cannot read the labelled set {path}: {exc}") from exc
        for item in questions:
            if item["id"] in seen:
                raise ValueError(f"Question id {item['id']} appears twice ({path.name})")
            seen.add(item["id"])
            items.append({**item, "source": path.name})
    return items


def ask_with_setup(assistant: Any, item: dict[str, Any]) -> tuple[Any, list[str]]:
    """Ask the ``setup`` turns, then the question, carrying the plan; returns the last answer and setup kinds."""
    answer, kinds, _ = ask_with_setup_answers(assistant, item)
    return answer, kinds


def ask_with_setup_answers(assistant: Any, item: dict[str, Any]) -> tuple[Any, list[str], list[Any]]:
    """As ``ask_with_setup``, also returning the setup turns' answers (wave 2 checks, CHG-1118)."""
    previous, pending, kinds, answers = None, None, [], []
    for turn in item.get("setup", []):
        answer = assistant.ask(turn, previous, pending)
        kinds.append(answer.kind)
        answers.append(answer)
        pending = answer.pending if answer.kind == "clarify" else None
        previous = answer.remember_plan(previous)
    return assistant.ask(item["question"], previous, pending), kinds, answers


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--set", type=Path, nargs="+", default=list(DEFAULT_SETS),
                        help="Labelled set JSON file(s) (default: tuning set plus the approved selection batches)")
    parser.add_argument("--think", default="low", help="low/medium/high (GPT-OSS) or true/false (on/off models)")
    parser.add_argument("--model", default="gpt-oss:20b")
    parser.add_argument("--task-think", default=None,
                        help="Reasoning for the task step only (CHG-1084 D4), e.g. medium for GPT-OSS or low for "
                             "Qwen 3.8; other steps use --think. Check the model's levels in Ollama /api/show")
    parser.add_argument("--ids", nargs="*", help="Score only these question ids")
    parser.add_argument("--categories", nargs="*", help="Score only these categories (tuning questions are 'tuning')")
    parser.add_argument("--bundle", type=Path, default=None, help="processed_optimised root (default: resolved)")
    parser.add_argument("--daily-dir", type=Path, default=None, help="Daily pilot bundle (default: IRT_ASSISTANT_DAILY_DIR)")
    parser.add_argument("--no-clarity", action="store_true",
                        help="Skip the C-13 clarity reading (CHG-1145), for latency comparisons")
    parser.add_argument("--out", type=Path, required=True, help="Results JSON to write")
    args = parser.parse_args(argv)
    try:
        items = load_items(args.set)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 2
    if args.ids:
        items = [item for item in items if item["id"] in set(args.ids)]
    if args.categories:
        items = [item for item in items if item.get("category", "tuning") in set(args.categories)]

    from india_resilience_tool.assistant.catalogue import DEFAULTS
    from india_resilience_tool.assistant.llm import OllamaModel
    from india_resilience_tool.assistant.loop import Assistant

    step_think = {"task": parse_think(args.task_think)} if args.task_think is not None else None
    assistant = Assistant(OllamaModel(name=args.model, think=parse_think(args.think)), args.bundle,
                          daily_root=args.daily_dir, step_think=step_think, read_clarity=not args.no_clarity,
                          interface="tuning")  # every item in logs/ask_irt (CHG-1172)
    results = []
    bands = BandRecompute(assistant.reader, assistant.catalogue)  # independent wave 3 band check (CHG-1153)
    started = time.perf_counter()
    for item in items:
        answer, setup_kinds, setup_answers = ask_with_setup_answers(assistant, item)
        result = score_answer(item, answer, DEFAULTS, setup_kinds, setup_answers,
                              runnable=getattr(assistant, "plan_is_runnable", None), bands=bands)
        result.update(source=item["source"], setup_kinds=setup_kinds)
        results.append(result)
        flag = "PASS" if result["passed"] else "FAIL"
        failed = [name for name, f in result["selections"].items() if not (f["value"] and f["label"])]
        print(f"{item['id']} {flag} {result['kind']:<11} task={result['task']} metrics={result['metrics']} "
              f"{'selections failed=' + ','.join(failed) + ' ' if failed else ''}{result['seconds']}s", flush=True)
    summary = summarize(results)
    payload = {"think": args.think, "task_think": args.task_think, "model": args.model, "sets": [str(path) for path in args.set],
               "wall_seconds": round(time.perf_counter() - started, 1), "summary": summary, "results": results}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
