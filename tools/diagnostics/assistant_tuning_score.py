"""Score Ask IRT planning against the labelled tuning set (CHG-1024).

Runs each question through the assistant with a live local model, compares the outcome
with the labels in ``assistant/evaluations/tuning_set.json`` and reports:

- kind accuracy (answered, asked or declined as labelled);
- task accuracy (planner task among the acceptable tasks);
- metric accuracy (chosen metrics non-empty and all acceptable);
- needless clarifications (asked when the label expects an answer);
- median and 90th-percentile answer time and model calls;
- needless clarifications by the step that asked, and jargon counts (CHG-1073).

Writes one JSON results file to ``--out`` (keep it outside the repository, for example in a
scratch folder). Reads the published bundle; writes nothing else.

Usage:
    python -m tools.diagnostics.assistant_tuning_score --think low --out scratch/tuning/low.json
    python -m tools.diagnostics.assistant_tuning_score --think medium --ids T05 T13 --out m.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any, Optional

import numpy as np

from tools.diagnostics.assistant_answer_checks import clarify_step, jargon_findings, jargon_summary

DEFAULT_SET = Path(__file__).resolve().parents[2] / "assistant" / "evaluations" / "tuning_set.json"


def score_answer(item: dict[str, Any], answer: Any) -> dict[str, Any]:
    """Compare one answer with its labels. ``None`` means the check does not apply."""
    plan = answer.plan
    task = getattr(plan, "task", None)
    metrics = [m.slug for m in getattr(plan, "metrics", [])] if plan else []
    expected_kind, tasks, allowed = item.get("expect_kind"), item.get("expect_tasks") or [], item.get("expect_metrics")
    kind_ok = None if expected_kind is None else answer.kind == expected_kind
    task_ok = None
    if answer.kind != "clarify" and tasks:
        task_ok = task in tasks
    metric_ok = None
    if allowed is not None and answer.kind == "analysis":
        metric_ok = bool(metrics) and set(metrics) <= set(allowed)
    needless_ask = answer.kind == "clarify" and expected_kind not in (None, "clarify")
    checks = [value for value in (kind_ok, task_ok, metric_ok) if value is not None]
    return {"id": item["id"], "kind": answer.kind, "task": task, "metrics": metrics,
            "kind_ok": kind_ok, "task_ok": task_ok, "metric_ok": metric_ok, "needless_ask": needless_ask,
            "passed": all(checks) and not needless_ask and answer.kind != "error",
            "seconds": round(answer.seconds, 2), "model_calls": answer.stats.get("model_calls"),
            "revisions": answer.stats.get("revisions"), "text": answer.text[:300],
            "clarify_step": clarify_step(answer), "jargon": jargon_findings(answer)}


def summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Accuracy shares and timing percentiles over scored results."""
    def share(name: str) -> Optional[dict[str, int]]:
        values = [r[name] for r in results if r[name] is not None]
        return {"ok": sum(values), "of": len(values)} if values else None
    seconds = [r["seconds"] for r in results]
    return {"questions": len(results), "passed": sum(r["passed"] for r in results),
            "kind": share("kind_ok"), "task": share("task_ok"), "metric": share("metric_ok"),
            "needless_asks": sum(r["needless_ask"] for r in results),
            "needless_asks_by_step": dict(sorted(Counter(r["clarify_step"] for r in results
                                                         if r["needless_ask"]).items())),
            "jargon": jargon_summary(r["jargon"] for r in results if r["kind"] != "clarify"),
            "errors": sum(r["kind"] == "error" for r in results),
            "seconds_p50": round(float(np.percentile(seconds, 50)), 2) if seconds else None,
            "seconds_p90": round(float(np.percentile(seconds, 90)), 2) if seconds else None,
            "model_calls_total": sum(r["model_calls"] or 0 for r in results)}


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--set", type=Path, default=DEFAULT_SET, help="Labelled tuning set JSON")
    parser.add_argument("--think", default="low", help="Thinking level passed to Ollama (low/medium/high)")
    parser.add_argument("--model", default="gpt-oss:20b")
    parser.add_argument("--ids", nargs="*", help="Score only these question ids")
    parser.add_argument("--bundle", type=Path, default=None, help="processed_optimised root (default: resolved)")
    parser.add_argument("--daily-dir", type=Path, default=None, help="Daily pilot bundle (default: IRT_ASSISTANT_DAILY_DIR)")
    parser.add_argument("--out", type=Path, required=True, help="Results JSON to write")
    args = parser.parse_args(argv)
    from india_resilience_tool.assistant.llm import OllamaModel
    from india_resilience_tool.assistant.loop import Assistant
    try:
        items = json.loads(args.set.read_text(encoding="utf-8"))["questions"]
    except (OSError, ValueError, KeyError) as exc:
        print(f"Cannot read the tuning set {args.set}: {exc}", file=sys.stderr)
        return 2
    if args.ids:
        items = [item for item in items if item["id"] in set(args.ids)]
    assistant = Assistant(OllamaModel(name=args.model, think=args.think), args.bundle, daily_root=args.daily_dir)
    results = []
    started = time.perf_counter()
    for item in items:
        answer = assistant.ask(item["question"])
        result = score_answer(item, answer)
        results.append(result)
        flag = "PASS" if result["passed"] else "FAIL"
        print(f"{item['id']} {flag} {result['kind']:<11} task={result['task']} metrics={result['metrics']} "
              f"{result['seconds']}s", flush=True)
    summary = summarize(results)
    payload = {"think": args.think, "model": args.model, "set": str(args.set),
               "wall_seconds": round(time.perf_counter() - started, 1), "summary": summary, "results": results}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
