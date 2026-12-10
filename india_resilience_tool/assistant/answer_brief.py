"""Answer brief: everything the writing step may say, built by code (CHG-1082 phase 2, wave 2).

Design: ``assistant/design_chg1082_plain_answers.md`` §4. Code computes the result and every
derived fact; the model only phrases them. The brief is stored on the answer so a later turn can
re-explain the same result in simpler words without running a new analysis (§6).
"""

from __future__ import annotations

from typing import Any, Iterable, Optional

from india_resilience_tool.assistant.plain_labels import PLAIN_LABELS

TASK_WORDS = {
    "profile": "an overview of one place's climate hazards",
    "rank": "a ranking of places on one measure",
    "compare_places": "a comparison of places on one measure",
    "compare_periods": "how one measure changes between two periods for one place",
    "threshold_crossing": "when a yearly value first reaches a level",
    "model_agreement": "whether the climate models agree on the direction of change",
    "screen": "places that meet several conditions together",
}

MUST_NOT_ALL = (
    "give causes, reasons or explanations for why the values change",
    "give advice or recommend actions",
    "describe values as risk, danger, safety or vulnerability: they measure a hazard",
    "describe model values as observed, measured or recorded weather",
    "use numbers that are not in allowed_numbers, or calculate new ones",
    "write metric codes in brackets, scenario codes on their own, or data field names",
)
MUST_NOT_TASK = {
    "rank": ("call a place 'worst' or 'first' when the key points say the order is uncertain",),
    "threshold_crossing": ("give a single crossing year as the headline: give the typical year and the range",),
    "profile": ("rank the hazards against each other or add them into one score",),
    "screen": ("invent a cutoff: use only the conditions given",),
}


def _metric_lines(metrics: Iterable[Any]) -> list[dict[str, str]]:
    lines = []
    for metric in metrics:
        plain = PLAIN_LABELS.get(metric.slug)
        lines.append({"name": metric.name, "counts": plain.counts if plain else metric.description,
                      "units": metric.units})
    return lines


def build_brief(question: str, plan: Any, result: Any, key_points: list[str], selections: list[str],
                allowed_numbers: list[float], register: str = "standard") -> dict[str, Any]:
    """The brief for one answer.

    Args:
        question: The user's words.
        plan: The checked plan.
        result: The operation result (title, columns, rows, facts, notes).
        key_points: Points written by code that the answer must keep (the code finding with its derived
            facts, e.g. "their order is uncertain"); the model rephrases, never contradicts them.
        selections: The "Based on" lines (measure, scenario, period, statistic in words with their origin).
        allowed_numbers: Every number the text may use.
        register: ``standard``, or ``simple`` for re-explaining.
    """
    rows = list(getattr(result, "rows", []) or [])[:20]
    return {
        "question": question,
        "task": TASK_WORDS.get(plan.task, plan.task),
        "places": [p.label for p in getattr(plan, "places", []) or []],
        "area": getattr(plan, "scope_district", None) or getattr(plan, "state", None),
        "level": getattr(plan, "level", "district"),
        "metrics": _metric_lines(getattr(plan, "metrics", []) or []),
        "selections": list(selections),
        "key_points": [p for p in key_points if p],
        "title": getattr(result, "title", ""),
        "columns": list(getattr(result, "columns", []) or []),
        "rows": rows,
        "notes": list(getattr(result, "notes", []) or []),
        "allowed_numbers": sorted({round(float(n), 4) for n in allowed_numbers}),
        "must_not": list(MUST_NOT_ALL) + list(MUST_NOT_TASK.get(plan.task, ())),
        "register": register,
    }


def subject_names(brief: dict[str, Any]) -> list[str]:
    """Names the written answer must mention at least one of: a place, the area, a row's place or a measure."""
    names = [*brief.get("places", []), *(m["name"] for m in brief.get("metrics", []))]
    if brief.get("area"):
        names.append(brief["area"])
    for row in brief.get("rows", [])[:5]:
        names += [str(row[k]) for k in ("district", "block", "place", "hazard") if row.get(k)]
    return [n for n in names if n]


def names_subject(text: str, brief: dict[str, Any]) -> bool:
    """True when ``text`` mentions the place, area or measure it answers about (structural check)."""
    lowered = (text or "").lower()
    return any(name.lower().split(",")[0].split("(")[0].strip() in lowered for name in subject_names(brief))


def brief_for_prompt(brief: dict[str, Any], limit_rows: Optional[int] = 20) -> dict[str, Any]:
    """The brief as sent to the model (rows capped)."""
    shown = dict(brief)
    shown["rows"] = brief.get("rows", [])[:limit_rows]
    return shown
