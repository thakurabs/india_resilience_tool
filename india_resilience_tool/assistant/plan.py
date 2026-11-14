"""Typed analysis plan and its validation against the catalogue (ARCHITECTURE.md 15.6 step 2).

The model returns a plan as JSON matching ``PLAN_SCHEMA``. ``validate_plan`` fills disclosed
defaults, resolves places to canonical districts and rejects anything the catalogue or the
operations cannot support. Validation never guesses: an ambiguous place becomes a
clarification, an unknown metric becomes an error the model is asked to fix.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Optional

from india_resilience_tool.assistant.catalogue import DEFAULTS, INTERPRETATIONS, MetricEntry, interpretation_by_id
from india_resilience_tool.assistant.data import Place, resolve_place
from india_resilience_tool.utils.naming import alias

OPERATIONS = ("rank", "profile", "compare", "compare_places", "threshold_crossing", "model_agreement")
#: Operations that may run on the historical reference climate itself (CHG-0871).
HISTORICAL_OPERATIONS = ("rank", "compare_places")
#: Metric used for questions about outdoor work (registry interpretation outdoor_work_heat_stress).
OUTDOOR_WORK_METRIC = "wbgt_outdoor_route_b_days_ge_30"
OUTDOOR_WORK_RE = re.compile(
    r"\boutdoors?\b[^.?!]*\b(work|workers?|labou?r\w*|jobs?)\b"
    r"|\b(labou?rers?|construction workers?|farm ?workers?|agricultural workers?|street vendors?)\b",
    re.IGNORECASE)
KINDS = ("analysis", "clarify", "unsupported")
MAX_LIMIT = 50

PLAN_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "kind": {"type": "string", "enum": list(KINDS)},
        "operation": {"type": ["string", "null"], "enum": [*OPERATIONS, None]},
        "interpretation": {"type": ["string", "null"], "enum": [*(i.id for i in INTERPRETATIONS), None]},
        "metric": {"type": ["string", "null"]},
        "places": {"type": "array", "items": {"type": "string"}},
        "state": {"type": ["string", "null"]},
        "scenario": {"type": ["string", "null"], "enum": ["historical", "ssp245", "ssp585", None]},
        "period": {"type": ["string", "null"]},
        "statistic": {"type": ["string", "null"], "enum": ["mean", "median", None]},
        "compare_scenario": {"type": ["string", "null"], "enum": ["historical", "ssp245", "ssp585", None]},
        "compare_period": {"type": ["string", "null"]},
        "limit": {"type": ["integer", "null"]},
        "threshold": {"type": ["number", "null"]},
        "clarify_question": {"type": ["string", "null"]},
        "clarify_options": {"type": "array", "items": {"type": "string"}},
        "unsupported_reason": {"type": ["string", "null"]},
        "assumptions": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["kind", "operation", "metric", "places", "scenario", "period", "assumptions"],
}


@dataclass
class ResolvedPlan:
    """A validated plan ready for execution."""

    kind: str
    operation: Optional[str] = None
    metric: Optional[MetricEntry] = None
    interpretation: Optional[str] = None
    places: list[Place] = field(default_factory=list)
    state: Optional[str] = None
    scenario: str = DEFAULTS["scenario"]
    period: str = DEFAULTS["period"]
    statistic: str = DEFAULTS["statistic"]
    compare_scenario: Optional[str] = None
    compare_period: Optional[str] = None
    limit: int = 5
    threshold: Optional[float] = None
    defaults_used: list[str] = field(default_factory=list)
    assumptions: list[str] = field(default_factory=list)
    clarify_question: Optional[str] = None
    clarify_options: list[str] = field(default_factory=list)
    unsupported_reason: Optional[str] = None

    def summary(self) -> dict[str, Any]:
        """Compact, JSON-safe view for the trace and the explanation prompt."""
        return {
            "kind": self.kind, "operation": self.operation, "metric": self.metric.slug if self.metric else None,
            "interpretation": self.interpretation, "places": [p.label for p in self.places], "state": self.state,
            "scenario": self.scenario, "period": self.period, "statistic": self.statistic,
            "compare": [self.compare_scenario, self.compare_period] if self.compare_period else None,
            "limit": self.limit, "threshold": self.threshold, "defaults_used": self.defaults_used,
            "assumptions": self.assumptions,
        }


def validate_plan(raw: dict[str, Any], catalogue: dict[str, MetricEntry], places: list[Place]) -> tuple[Optional[ResolvedPlan], list[str]]:
    """Validate a model plan. Returns (plan, errors); plan is None when errors must be fixed."""
    errors: list[str] = []
    raw = dict(raw)
    # Tolerate two observed model slips (gpt-oss, 2026-11-13): an operation name given as the
    # kind, and a "clarify" that carries a complete plan but no question (it is an analysis).
    if raw.get("kind") in OPERATIONS:
        raw["operation"], raw["kind"] = raw["kind"], "analysis"
    if (raw.get("kind") == "clarify" and not (raw.get("clarify_question") or "").strip()
            and raw.get("operation") in OPERATIONS):
        raw["kind"] = "analysis"
    kind = raw.get("kind")
    if kind not in KINDS:
        return None, [f"kind must be one of {KINDS}"]
    if kind == "clarify":
        question = (raw.get("clarify_question") or "").strip()
        if not question:
            return None, ["clarify plans need clarify_question"]
        return ResolvedPlan(kind="clarify", clarify_question=question,
                            clarify_options=[str(o) for o in raw.get("clarify_options") or []][:4]), []
    if kind == "unsupported":
        # Keep uniquely resolved districts so a declined advice question can still carry that
        # district's hazard data (CHG-0868). Unresolved or ambiguous names are ignored here.
        named: list[Place] = []
        for name in raw.get("places") or []:
            match = resolve_place(str(name), places, raw.get("state"))
            if match.kind == "district" and len(match.matches) == 1:
                named.append(match.matches[0])
        return ResolvedPlan(kind="unsupported", places=named,
                            unsupported_reason=(raw.get("unsupported_reason") or "outside the prototype's scope")), []

    plan = ResolvedPlan(kind="analysis", assumptions=[str(a) for a in raw.get("assumptions") or []][:6])
    operation = raw.get("operation")
    if operation not in OPERATIONS:
        errors.append(f"operation must be one of {OPERATIONS}")
    plan.operation = operation

    interp = interpretation_by_id(raw.get("interpretation"))
    slug = raw.get("metric") or (interp.metric if interp else None)
    if operation != "profile":
        if slug not in catalogue:
            errors.append(f"metric must be one of {sorted(catalogue)}")
        else:
            plan.metric = catalogue[slug]
    elif slug in catalogue:
        plan.metric = catalogue[slug]
    plan.interpretation = interp.id if interp else None

    for name in ("scenario", "period", "statistic"):
        value = raw.get(name)
        if value:
            setattr(plan, name, str(value))
        elif name == "period" and plan.scenario == DEFAULTS["baseline_scenario"]:
            plan.period = DEFAULTS["baseline_period"]  # historical runs have one reference period
        else:
            plan.defaults_used.append(name)
    if plan.scenario == DEFAULTS["baseline_scenario"] and operation not in HISTORICAL_OPERATIONS:
        errors.append(f"scenario 'historical' (the {DEFAULTS['baseline_period']} reference climate) is only "
                      f"for {' or '.join(HISTORICAL_OPERATIONS)}; {operation} compares against it already")
    if plan.metric and not plan.metric.supports(plan.scenario, plan.period, plan.statistic):
        published = sorted({p for s, p in plan.metric.scenario_periods if s == plan.scenario})
        errors.append(f"{plan.metric.slug} has no {plan.scenario} {plan.period} {plan.statistic}; "
                      f"published periods for {plan.scenario}: {published}")

    state_hint = raw.get("state")
    resolved: list[Place] = []
    for name in raw.get("places") or []:
        match = resolve_place(str(name), places, state_hint)
        if match.kind == "none":
            errors.append(f"place not found at district level: {name!r}")
        elif match.kind == "state":
            plan.state = match.matches[0].state
        elif len(match.matches) > 1:
            return ResolvedPlan(kind="clarify", clarify_question=f"Which {name} do you mean?",
                                clarify_options=[p.label for p in match.matches][:4]), []
        else:
            resolved.extend(match.matches)
    if state_hint and not plan.state:
        state_match = resolve_place(str(state_hint), places)
        if state_match.kind == "state":
            plan.state = state_match.matches[0].state
        elif not resolved:
            errors.append(f"state not found: {state_hint!r}")
    plan.places = resolved

    if operation in ("profile", "compare", "threshold_crossing", "model_agreement") and len(resolved) != 1:
        hint = (" If the user named no district, return kind 'clarify' with clarify_question asking which district."
                if not resolved else "")
        errors.append(f"{operation} needs exactly one district; got {len(resolved)}.{hint}")
    if operation == "compare_places" and not 2 <= len(resolved) <= 10:
        errors.append(f"compare_places needs 2-10 districts; got {len(resolved)}")
    if operation == "rank" and resolved:
        errors.append("rank works within a state (put the state in places) or all India (places = []); "
                      "to compare named districts use compare_places")
    if operation == "rank":
        limit = raw.get("limit") or 5
        plan.limit = max(1, min(int(limit), MAX_LIMIT))
    if operation == "compare":
        plan.compare_scenario = raw.get("compare_scenario") or DEFAULTS["baseline_scenario"]
        plan.compare_period = raw.get("compare_period") or DEFAULTS["baseline_period"]
        if plan.metric and not plan.metric.supports(plan.compare_scenario, plan.compare_period, plan.statistic):
            errors.append(f"{plan.metric.slug} has no {plan.compare_scenario} {plan.compare_period}")
    if operation == "threshold_crossing":
        threshold = raw.get("threshold")
        if threshold is None:
            errors.append("threshold_crossing needs a threshold in the metric's units")
        else:
            plan.threshold = float(threshold)
        if plan.metric and not plan.metric.has_yearly_ensemble:
            errors.append(f"{plan.metric.slug} has no yearly series")
    if operation == "model_agreement" and plan.metric and not plan.metric.has_yearly_models:
        errors.append(f"{plan.metric.slug} has no per-model yearly series")
    return (None if errors else plan), errors


def scope_errors(question: str, plan: ResolvedPlan, places: list[Place]) -> list[str]:
    """Check that a ranking keeps the state the question names (CHG-0861).

    The model can state "ranking within Maharashtra" in its assumptions yet leave the state out
    of the plan, which silently ranks all India. A state name found as whole words in the
    question but absent from a rank plan is sent back as an error.
    """
    if plan.kind != "analysis" or plan.operation != "rank" or plan.state is not None:
        return []
    text = f" {alias(question)} "
    named = sorted({p.state for p in places if f" {alias(p.state)} " in text})
    if not named:
        return []
    return [f"the question names {', '.join(named)} but the rank plan covers all India; "
            f"put the state in places to rank within it"]


def metric_choice_errors(question: str, plan: ResolvedPlan, catalogue: dict[str, MetricEntry]) -> list[str]:
    """Require outdoor WBGT for outdoor-work questions, or a stated reason for another metric (CHG-0870).

    The interpretation registry maps outdoor work to outdoor WBGT, but the model chose wet-bulb
    days for R04 without saying why. A justification counts only if an assumption names
    outdoor WBGT, i.e. the plan says why it is not used. A plan that does use outdoor WBGT
    is tagged with the outdoor-work interpretation so its limits are disclosed.
    """
    if (plan.kind != "analysis" or plan.metric is None or OUTDOOR_WORK_METRIC not in catalogue
            or not OUTDOOR_WORK_RE.search(question)):
        return []
    if plan.metric.slug == OUTDOOR_WORK_METRIC:
        if plan.interpretation is None:
            plan.interpretation = "outdoor_work_heat_stress"
        return []
    if any("outdoor wbgt" in a.lower() or OUTDOOR_WORK_METRIC in a for a in plan.assumptions):
        return []
    return [f"the question is about outdoor work: use metric {OUTDOOR_WORK_METRIC} (outdoor WBGT), or keep "
            f"{plan.metric.slug} and add an assumption saying why outdoor WBGT is not used"]
