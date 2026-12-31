"""Response statistics for Ask IRT: one record per answer, an optional local log, summaries (CHG-1023).

Each record times the stages of one answer: model calls for the task, metric and explanation
steps (with time to first token, reasoning time and token counts from ``llm.OllamaModel``),
code checks, data reads, calculations and the remaining answer writing. Records are appended
as JSON lines to the file named by ``IRT_ASSISTANT_STATS_LOG``; logging is off when it is unset.

The user's question text is stored only when ``IRT_ASSISTANT_STATS_QUESTIONS=1``; otherwise a
record keeps the question's length. Choose the log location and retention to suit the
project's policy for conversational content (ARCHITECTURE.md §11).
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

import numpy as np

STATS_LOG_ENV = "IRT_ASSISTANT_STATS_LOG"
STATS_QUESTIONS_ENV = "IRT_ASSISTANT_STATS_QUESTIONS"
SCHEMA_VERSION = 1
MODEL_STEPS = ("task", "metrics", "explain")
#: Per-call fields summarised across records, in display order.
CALL_FIELDS = ("seconds", "first_token_seconds", "first_content_seconds", "reasoning_seconds", "prompt_eval_seconds",
               "generation_seconds", "load_seconds", "check_seconds", "prompt_eval_tokens", "generated_tokens",
               "reasoning_chars")
STAGE_FIELDS = ("total", "planning", "checks", "explanation", "data_read", "execute", "other")


def answer_record(answer: Any, *, question: str, model_name: str, think: Any, read_seconds: float,
                  startup_seconds: Optional[float] = None, include_question: bool = False) -> dict[str, Any]:
    """Build the statistics record for one answer.

    Stage seconds: ``planning`` is the task and metric model calls, ``checks`` the code checks
    on their replies, ``explanation`` the explanation calls, ``data_read`` the bundle reads,
    ``execute`` the calculation step (which includes its reads), and ``other`` the remainder
    (answer writing, disclosures, audit). Values are wall-clock seconds.
    """
    calls = []
    for step in answer.trace:
        if step.get("step") not in MODEL_STEPS or "seconds" not in step:
            continue
        call = {"step": step["step"], "attempt": step.get("attempt", 1), "seconds": step["seconds"],
                "rejected": bool(step.get("errors") or step.get("problems"))}
        if "check_seconds" in step:
            call["check_seconds"] = step["check_seconds"]
        call.update(step.get("model_metrics") or {})
        calls.append(call)
    planning = sum(c["seconds"] for c in calls if c["step"] in ("task", "metrics"))
    checks = sum(c.get("check_seconds", 0.0) for c in calls)
    explanation = sum(c["seconds"] for c in calls if c["step"] == "explain")
    execute = sum(step.get("seconds", 0.0) for step in answer.trace if step.get("step") == "execute")
    total = float(answer.seconds)
    plan = answer.plan
    record: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "time_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "model": model_name, "think": think,
        "kind": answer.kind,
        "task": getattr(plan, "task", None),
        "metrics": [m.slug for m in getattr(plan, "metrics", [])] if plan else [],
        "level": getattr(plan, "level", None),
        "model_calls": len(calls),
        "revisions": sum(c["rejected"] for c in calls),
        "stages": {
            "total": round(total, 3), "planning": round(planning, 3), "checks": round(checks, 4),
            "explanation": round(explanation, 3), "data_read": round(read_seconds, 3), "execute": round(execute, 3),
            "other": round(max(total - planning - checks - explanation - execute, 0.0), 3),
        },
        "calls": calls,
        "question_chars": len(question),
    }
    if startup_seconds is not None:
        record["startup_seconds"] = round(startup_seconds, 3)
    if include_question:
        record["question"] = question
    return record


def log_path() -> Optional[Path]:
    """The statistics log named by ``IRT_ASSISTANT_STATS_LOG``, or None when logging is off."""
    value = os.getenv(STATS_LOG_ENV, "").strip()
    return Path(value) if value else None


def include_questions() -> bool:
    """Whether records may store the user's question text."""
    return os.getenv(STATS_QUESTIONS_ENV, "").strip() == "1"


def append_record(record: dict[str, Any], path: Path) -> None:
    """Append one record as a JSON line.

    Raises:
        OSError: if the log cannot be written.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def load_records(path: Path) -> list[dict[str, Any]]:
    """Read every record from a statistics log, skipping malformed lines."""
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            records.append(value)
    return records


def _percentiles(values: Iterable[float]) -> Optional[dict[str, float]]:
    numbers = [float(v) for v in values if isinstance(v, (int, float))]
    if not numbers:
        return None
    return {"n": len(numbers), "p50": round(float(np.percentile(numbers, 50)), 3),
            "p90": round(float(np.percentile(numbers, 90)), 3), "max": round(max(numbers), 3)}


def summarize(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Median, 90th percentile and maximum of stage and model-call measures.

    Returns stage summaries for all answers and by task, and per-call summaries by model step.
    """
    by_task: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        by_task.setdefault(str(record.get("task") or record.get("kind")), []).append(record)

    def stages(group: list[dict[str, Any]]) -> dict[str, Any]:
        return {name: _percentiles(r.get("stages", {}).get(name) for r in group) for name in STAGE_FIELDS}

    calls_by_step: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        for call in record.get("calls", []):
            calls_by_step.setdefault(call.get("step", "?"), []).append(call)
    return {
        "answers": len(records),
        "stages": stages(records),
        "by_task": {task: {"answers": len(group), "stages": stages(group)} for task, group in sorted(by_task.items())},
        "model_calls": {step: {name: _percentiles(c.get(name) for c in group) for name in CALL_FIELDS}
                        for step, group in sorted(calls_by_step.items())},
    }
