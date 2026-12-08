"""Checks on one Ask IRT answer shared by the tuning and held-out scorers (CHG-1073).

- ``clarify_step``: which planning step produced a clarifying question: ``task`` (the model
  classified the question as ambiguous), ``place`` (code asked which district was meant) or
  ``metric`` (the model asked which measure, or for a cutoff).
- ``jargon_findings``: technical wording a planner should not see, found in the answer text and
  in the notes shown under it. Objective patterns only; naturalness is graded separately.
- ``jargon_summary``: totals over many answers, safe to print for a held-out set.
- ``score_selections``: scenario, period, statistic and comparison against labels, on value and on
  honest labelling (CHG-1072 rules, shared since CHG-1077 by the held-out and development scorers).
"""

from __future__ import annotations

import re
from collections import Counter
from typing import Any, Iterable, Optional

#: ``{metric}__{scenario}__{period}__{statistic}`` master column names.
_COLUMN = re.compile(r"\b[A-Za-z0-9_]+__[a-z0-9]+__[A-Za-z0-9-]+__[a-z0-9_]+\b")
#: Raw scenario codes; "SSP5-8.5" and "SSP2-4.5" are the plain forms.
_SCENARIO_CODE = re.compile(r"\bssp\s?(?:245|585)\b", re.IGNORECASE)
#: Data field names that leaked into prose.
_FIELD = re.compile(r"\b(?:district_key|block_key|compare_period|compare_scenario|change_pct|units_with_values"
                    r"|units_total|key_finding|model_count|n_models|statistic_note)\b")
#: Technical terms a planner may not know. Reported, not banned: some are needed with an explanation.
TECHNICAL_TERMS = ("ensemble", "CMIP6", "NEX-GDDP", "SPI", "draft default", "percentile", "anomaly")
_TERMS = re.compile(r"\b(?:" + "|".join(re.escape(term) for term in TECHNICAL_TERMS) + r")\b")
CATEGORIES = ("column_names", "metric_ids", "scenario_codes", "field_names", "technical_terms")


def _metric_ids() -> frozenset[str]:
    from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS

    return frozenset(PERMITTED_METRICS)


def clarify_step(answer: Any) -> Optional[str]:
    """``task``, ``place`` or ``metric`` for a clarifying answer; ``None`` otherwise."""
    if getattr(answer, "kind", None) != "clarify":
        return None
    steps = [s for s in getattr(answer, "trace", []) if s.get("step") in ("task", "metrics") and not s.get("errors")]
    if not steps:
        return "task"
    last = steps[-1]
    if last["step"] == "metrics":
        return "metric"
    return "task" if (last.get("raw") or {}).get("task") == "clarify" else "place"


def _found(text: str, metric_ids: frozenset[str]) -> dict[str, bool]:
    without_columns = _COLUMN.sub(" ", text)  # a column name is not counted again as a metric id
    return {
        "column_names": bool(_COLUMN.search(text)),
        "metric_ids": any(re.search(rf"(?<![A-Za-z0-9_]){re.escape(slug)}(?![A-Za-z0-9_])", without_columns)
                          for slug in metric_ids),
        "scenario_codes": bool(_SCENARIO_CODE.search(without_columns)),
        "field_names": bool(_FIELD.search(text)),
        "technical_terms": bool(_TERMS.search(text)),
    }


def jargon_findings(answer: Any) -> dict[str, dict[str, bool]]:
    """Jargon categories present in the answer text and in its notes."""
    ids = _metric_ids()
    return {"text": _found(getattr(answer, "text", "") or "", ids),
            "notes": _found("\n".join(getattr(answer, "notes", []) or []), ids)}


def jargon_summary(findings: Iterable[dict[str, dict[str, bool]]]) -> dict[str, Any]:
    """Counts of answers with each category, in the text and in the notes; no answer content."""
    findings = list(findings)
    text, notes = Counter(), Counter()
    for item in findings:
        text.update(name for name, hit in item["text"].items() if hit)
        notes.update(name for name, hit in item["notes"].items() if hit)
    hard = ("column_names", "metric_ids", "scenario_codes", "field_names")
    return {
        "answers": len(findings),
        "answers_with_hard_jargon": sum(any(item[part][name] for part in ("text", "notes") for name in hard)
                                        for item in findings),
        "text": {name: text[name] for name in CATEGORIES},
        "notes": {name: notes[name] for name in CATEGORIES},
    }


# ----- selection scoring (shared by the held-out and development scorers, CHG-1077) ------------------
SELECTION_FIELDS = ("scenario", "period", "statistic")
ASKED = "clarify"


def parse_think(value: str) -> Any:
    """``false``/``true``/``none`` become Python values (on/off backends such as Qwen); others pass through."""
    return {"false": False, "true": True, "none": None}.get(value.lower(), value)


def score_field(label: Any, kind: str, plan: Any, name: str, default: str) -> Optional[dict[str, bool]]:
    """Score one selection field.

    Args:
        label: A list of acceptable values; ``None`` (default expected); ``"ask"``; ``"unmappable"``;
            or ``{"all": [...]}`` (every value must be answered, for example two scenarios).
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
    if kind not in ("analysis", "briefing") or plan is None:  # a briefing carries its selections too (CHG-1108)
        return {"value": False, "label": False}
    value = getattr(plan, name, None)
    if isinstance(label, dict) and "all" in label:
        # A plan answering several values lists them in ``<name>s``; today plans hold one value.
        answered = set(getattr(plan, f"{name}s", None) or [value])
        ok = set(label["all"]) <= answered
        return {"value": ok, "label": ok}
    choice = (getattr(plan, "origins", None) or {}).get(name)
    origin = getattr(choice, "origin", None)
    if label is None:
        # Nothing stated: the default applies and must be disclosed as a default (or carry no origin).
        return {"value": value == default, "label": origin in (None, "default")}
    return {"value": value in label, "label": origin != "default"}


def has_selection_labels(item: dict[str, Any]) -> bool:
    """Whether a question carries any selection label."""
    return any(f"expect_{name}" in item for name in (*SELECTION_FIELDS, "comparison"))


def score_selections(item: dict[str, Any], answer: Any, defaults: dict[str, str]) -> tuple[dict[str, Any], bool]:
    """Score the labelled selections of one answer; returns ``(fields, expects_ask)``.

    A missing label is not scored; when any field expects ``"ask"`` only those fields count.
    ``expect_comparison`` is scored when given, as ``"<scenario> <period>"``.
    """
    plan, kind = answer.plan, answer.kind
    expects_ask = any(item.get(f"expect_{name}") == "ask" for name in SELECTION_FIELDS)
    fields: dict[str, Any] = {}
    for name in SELECTION_FIELDS:
        key = f"expect_{name}"
        if key not in item or (expects_ask and item[key] != "ask"):
            continue
        result = score_field(item[key], kind, plan, name, defaults[name])
        if result is not None:
            fields[name] = result
    comparison = item.get("expect_comparison")
    if comparison and not expects_ask:
        got = f"{getattr(plan, 'compare_scenario', None)} {getattr(plan, 'compare_period', None)}" if plan else None
        ok = kind == "analysis" and got == comparison
        fields["comparison"] = {"value": ok, "label": ok}
    return fields, expects_ask
