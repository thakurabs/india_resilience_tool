"""Typed analysis plan and its validation against the catalogue (ARCHITECTURE.md 15.6 step 2).

The model returns a plan as JSON matching ``PLAN_SCHEMA``. ``validate_plan`` resolves places
to canonical districts, decides every selection in code with its origin (``context``), and
rejects anything the catalogue or the operations cannot support. Validation never guesses:

- an unknown metric or place becomes an error the model is asked to fix;
- a missing district or metric, an ambiguous or several named places, and a "clarify" that
  carries an operation become a *typed* clarification written by code (assessment R2-P02,
  CHG-0874), which a reply can resume;
- a malformed clarification is never silently executed as an analysis.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field, replace
from datetime import date
from math import isfinite
from typing import Any, Callable, Optional

from india_resilience_tool.assistant.catalogue import (DAYTIME_HEAT_SCREEN, DEFAULTS, INTERPRETATIONS, MasterSelection, MetricEntry,
                                                       SCREEN_HEAT_METRIC, SHORTLIST_PURPOSES, interpretation_by_id)
from india_resilience_tool.assistant.context import (ACCEPT_RE, DEFAULT, USER, Choice, choose, metric_named,
                                                     places_named_in, stated_comparison_periods, stated_crossing_count,
                                                     stated_period, stated_scenario, stated_statistic)
from india_resilience_tool.assistant.data import Place, PlaceMatch, resolve_place
from india_resilience_tool.assistant.daily_climate import DailyQuery
from india_resilience_tool.assistant.operations import ScreenMinimum
from india_resilience_tool.utils.naming import alias

OPERATIONS = ("rank", "profile", "compare", "compare_places", "screen_places", "threshold_crossing", "model_agreement")
#: Operations that need exactly one district.
SINGLE_PLACE_OPERATIONS = ("profile", "compare", "threshold_crossing", "model_agreement")
#: Operations that may run on the historical reference period itself (CHG-0871).
HISTORICAL_OPERATIONS = ("rank", "compare_places")
#: Metric used for questions about outdoor work (registry interpretation outdoor_work_heat_stress).
OUTDOOR_WORK_METRIC = "wbgt_outdoor_route_b_days_ge_30"
OUTDOOR_WORK_RE = re.compile(
    r"\boutdoors?\b[^.?!]*\b(work|workers?|labou?r\w*|jobs?)\b"
    r"|\b(?:work(?:ing|s)?|labou?r(?:ing|s)?)\s+(?:outdoors?|outside)\b"
    r"|\b(labou?rers?|construction workers?|farm ?workers?|agricultural workers?|street vendors?)\b",
    re.IGNORECASE)
KINDS = ("analysis", "clarify", "unsupported")
#: Why a request is declined; code writes the public reason for every category but "other".
UNSUPPORTED_CATEGORIES = ("advice", "methodology", "observed_records", "non_heat_hazard", "blocks",
                          "missing_metric", "composite_risk", "other")
MAX_LIMIT = 50
MAX_SCREEN_CANDIDATES = 10
_COUNT_WORDS = {
    "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10,
}
_COUNT = r"(?:[0-9]{1,3}|" + "|".join(_COUNT_WORDS) + r")"
_RANK_LIMIT = re.compile(rf"\b(?:top|first|which|just|only|list|show me|give me)\s+(?:the\s+)?({_COUNT})\b",
                         re.IGNORECASE)
_NATIONAL_SCOPE = re.compile(r"\b(?:all india|across india|in india|india wide|nationwide|nationally)\b")
_RANK_FOLLOWUP = re.compile(
    r"\b(?:i meant|instead|reconsider|rerank|re-rank|(?:revise|redo|update|change)\s+(?:the\s+)?"
    r"(?:ranking|shortlist)|(?:that|the same)\s+(?:ranking|shortlist)|just the top)\b", re.IGNORECASE)
_OUTDOOR_RANK_REPLY = re.compile(
    r"(?:(?:what|how) about |for )?(?:outdoor workers?|outdoor work|outdoor wbgt)[.?!]?", re.IGNORECASE)
_HEAT_RISK = re.compile(r"\bheat(?:[- ]stress)? risk\b", re.IGNORECASE)
_RISK_OTHER_SCOPE = re.compile(
    r"\b(?:index|composite|ceew|cravis|blocks?|wards?|humidity|humid heat|drought|rain\w*|flood\w*|"
    r"observed|records?|today|current\w*|deaths?|mortality|vulnerability|exposure|should|recommend\w*)\b",
    re.IGNORECASE)
_RISK_COMPARISON = re.compile(
    r"\b(?:why|compare|comparison|than|versus|vs\.?|difference)\b", re.IGNORECASE)
_HEAT_PURPOSES = {
    SCREEN_HEAT_METRIC: re.compile(r"\b(?:daytime heat|hot days)\b", re.IGNORECASE),
    "tasmin_tropical_nights_gt25": re.compile(r"\b(?:hot nights|warm nights|overnight heat|nighttime heat)\b",
                                            re.IGNORECASE),
    OUTDOOR_WORK_METRIC: re.compile(OUTDOOR_WORK_RE.pattern + r"|\boutdoor wbgt\b", re.IGNORECASE),
}
_SHORTLIST_PURPOSE_WORDS = {
    "hazard": re.compile(r"\b(?:heat\s*wave (?:hazards?|screening|scan)|(?:general )?heat hazard (?:screening|scan))\b",
                         re.IGNORECASE),
    "hospital": re.compile(r"\b(?:hospitals?|emergency departments?|health[- ]?care (?:facilit(?:y|ies)|capacity|surge)|"
                           r"bed shortfalls?)\b",
                           re.IGNORECASE),
    "outdoor": OUTDOOR_WORK_RE,
    "dry": re.compile(r"\b(?:dry (?:cooling|coolers?|heat rejection)|dry[- ]cooled|air[- ]cooled chillers?)\b",
                      re.IGNORECASE),
    "wet": re.compile(r"\b(?:wet (?:cooling|heat rejection)|evaporative (?:cooling|heat rejection)|"
                       r"evaporatively cooled|cooling towers?)\b",
                       re.IGNORECASE),
}
_DATA_CENTRE = re.compile(r"\b(?:data[- ]cent(?:re|er)s?|datacent(?:re|er)s?)\b", re.IGNORECASE)
_SHORTLIST_UNIT = re.compile(r"\b(districts?|blocks?)\b", re.IGNORECASE)
_SHORTLIST_RANK = re.compile(
    r"\b(?:which|rank|shortlist|top|highest|lowest|prioriti[sz]e|first|most|fewest|best|least)\b",
    re.IGNORECASE)
_OTHER_SHORTLIST = re.compile(
    r"\b(?:ceew|cravis|composite|heat[- ]risk index|drought|rainfall|flood\w*|"
    r"wards?|villages?|trend\w*)\b", re.IGNORECASE)
_OTHER_DAYTIME_SCREEN_INTENT = re.compile(
    r"\b(?:humid\w*|wet[- ]bulb|wbgt|warm\w*|night\w*|heat[- ]stress|health\w*|illness\w*|"
    r"deaths?|mortality|expos\w*|vulnerab\w*|workers?|crops?|agricultur\w*|schools?|"
    r"cooling|electricity|lowest|least|fewest|change|increase|so that|in order to|"
    r"(?:rank|sort|order)\s+by)\b"
    r"|\bheat risk\s+for\s+(?!(?:the\s+)?(?:mid|late|early)[- ]century)[a-z]", re.IGNORECASE)
_OBSERVED_SHORTLIST = re.compile(
    r"\b(?:observed|today|currently|this (?:year|summer|week)|next (?:summer|week|month|year|heat season)|"
    r"coming heat season|forecast)\b",
    re.IGNORECASE)
_MODEL_CONSENSUS = re.compile(r"\bmodels?\b[^.?!]*\b(?:agree\w*|consensus)\b"
                              r"|\b(?:agree\w*|consensus)\b[^.?!]*\bmodels?\b", re.IGNORECASE)
_SPATIAL_CONSENSUS = re.compile(
    r"\b(?:which|among|across) (?:the )?(?:districts?|places)\b"
    r"|\b(?:district|national) (?:rankings?|shortlists?)\b", re.IGNORECASE)
_OTHER_CONSENSUS = re.compile(
    r"\b(?:rain\w*|drought|flood\w*|blocks?|villages?|exposure|vulnerability|composite|heat[- ]risk index|"
    r"multi[- ]hazard|all hazards|observed|current\w*|today|least|lowest|decrease\w*|compare scenarios)\b",
    re.IGNORECASE)
_REVIEW_SLOTS = re.compile(
    rf"\b(?:assess|review|screen|investigate|shortlist|prioriti[sz]e|pick|choose|which|look at|capacity for|room for)\s+"
    rf"(?:(?:only|the top|the first)\s+)?({_COUNT})\b|"
    rf"\b({_COUNT})\s+(?:(?:district|field|site|heat|detailed)\s+)*(?:assessments|reviews|review slots)\b",
    re.IGNORECASE)
_CANDIDATE_COUNT = re.compile(
    rf"\b(?:of|from|among)\s+(?:(?:these|the|our)\s+)?({_COUNT})\s+(?:named\s+|candidate\s+)?districts\b",
    re.IGNORECASE)
_CANDIDATE_LIST = re.compile(r"\b(?:candidates|(?:candidate |named )?districts)\s*:\s*([^.!?\n]+)", re.IGNORECASE)
_OUTDOOR_SCREEN_RE = re.compile(r"\boutdoor (?:wbgt|heat)\b", re.IGNORECASE)
_REVIEW_INTENT = re.compile(r"\b(?:assess\w*|review\w*|investigat\w*|screen\w*|examin\w*|look at|look into)\b",
                            re.IGNORECASE)
_NEW_SCREEN_RE = re.compile(r"^\s*(?:start\s+(?:a\s+)?)?(?:new|fresh)\s+(?:screen(?:ing)?|decision brief)\b",
                            re.IGNORECASE)
TROPICAL_NIGHTS_METRIC = "tasmin_tropical_nights_gt25"
_FILTER_REQUEST = re.compile(
    r"^\s*(?:please\s+)?(?:only (?:include|keep)|also require|filter (?:to|for))\b", re.IGNORECASE)
_FILTER_OPERATORS = {
    "more than": ">", "greater than": ">", "over": ">", "above": ">", ">": ">",
    "at least": "≥", "no fewer than": "≥", ">=": "≥", "≥": "≥",
    "fewer than": "<", "less than": "<", "under": "<", "below": "<", "<": "<",
    "at most": "≤", "no more than": "≤", "<=": "≤", "≤": "≤",
}
_NIGHT_CONDITION = re.compile(
    r"(?:districts\s+)?(?:(?:with|averaging|that (?:average|have))\s+)?"
    r"(?P<operator>" + "|".join(_FILTER_OPERATORS) + r")\s*(?P<threshold>\d+(?:\.\d+)?)"
    r"\s+(?:(?:tropical|hot) nights(?:\s+(?:a|per|each) year)?"
    r"|nights(?:\s+(?:a|per|each) year)?\s+(?:(?:above|over|warmer than)\s+|>\s*)25\s*(?:°\s*c|c|degrees? celsius))"
    r"[.?!]?\s*$", re.IGNORECASE)

_JOINT_HEAT = re.compile(r"\b(?:heat|hot days|tmax)\b", re.IGNORECASE)
_JOINT_DROUGHT = re.compile(r"\b(?:drought|spi[- ]?3)\b", re.IGNORECASE)
_JOINT_REVISION = re.compile(
    r"^\s*(?:what if|(?:please )?(?:use|try|set|change|lower|raise|adjust|sort|make))\b", re.IGNORECASE)
_JOINT_SORT = re.compile(r"\b(?:sort|order)\s+(?:the results\s+)?by\s+(heat|drought)\b", re.IGNORECASE)
_JOINT_TEMPERATURE = re.compile(
    r"(?:(at or above|at least|above|over|≥|>=|>)\s*)?\b(\d+(?:\.\d+)?)\s*(?:°\s*c|degrees?\s+celsius)\b",
    re.IGNORECASE)
_MINIMUM_OPERATOR = "|".join(sorted(_FILTER_OPERATORS, key=len, reverse=True))
_JOINT_SPI_THRESHOLD = re.compile(
    rf"\bspi[- ]?3\s*({_MINIMUM_OPERATOR})\s*([−-]?\d+(?:\.\d+)?)\b",
    re.IGNORECASE)
_CUTOFF_NUMBER = r"[−-]?(?:\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|\.\d+)"
_MINIMUM_VALUE = rf"(?:(?P<operator>{_MINIMUM_OPERATOR})\s*)?(?P<value>{_CUTOFF_NUMBER})(?![\d,])"
_JOINT_MINIMA = {
    name: re.compile(
        rf"\b{name} (?:cutoff|threshold|minimum)\s*(?:to|of|is|=)?\s*{_MINIMUM_VALUE}"
        rf"|(?<![\d.,−\-]){_MINIMUM_VALUE.replace('operator', 'unit_operator').replace('value', 'unit_value')}"
        rf"\s*(?:(?:{adjective})\s+)?{units}\b", re.IGNORECASE)
    for name, adjective, units in (("heat", r"(?:extreme[- ]?)?heat|hot", "days?"),
                                   ("drought", "drought|dry", "months?"))
}
PROPOSED_HEAT_MINIMUM = ScreenMinimum(100)
PROPOSED_DROUGHT_MINIMUM = ScreenMinimum(2)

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
        "unsupported_category": {"type": ["string", "null"], "enum": [*UNSUPPORTED_CATEGORIES, None]},
        "unsupported_reason": {"type": ["string", "null"]},
        "assumptions": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["kind", "operation", "metric", "places", "scenario", "period", "assumptions"],
}


@dataclass(frozen=True)
class RankFilter:
    """A user-stated comparison against one published district metric."""

    metric: MetricEntry
    comparator: str
    threshold: float


@dataclass(frozen=True)
class RankRequest:
    """User-supplied ranking scope and size, including when no metric could be ranked."""

    scope: Optional[str] = None
    limit: Optional[int] = None


@dataclass(frozen=True)
class BedShortfallRequest:
    """Geography, list size and any specified selection for the hospital outcome."""

    state: Optional[str]
    limit: int
    scenario: Optional[str]
    window: Optional[tuple[date, date]]


@dataclass(frozen=True)
class HeatDroughtScreen:
    """The two chosen lower bounds and optional evidence-table ordering."""

    heat: Optional[ScreenMinimum] = None
    drought: Optional[ScreenMinimum] = None
    sort_by: Optional[str] = None
    provisional: tuple[str, ...] = ()


@dataclass
class ResolvedPlan:
    """A validated plan: an analysis to run, a typed clarification, or a typed decline."""

    kind: str
    operation: Optional[str] = None
    metric: Optional[MetricEntry] = None
    interpretation: Optional[str] = None
    places: list[Place] = field(default_factory=list)
    state: Optional[str] = None
    scenario: str = DEFAULTS["scenario"]
    period: str = DEFAULTS["period"]
    statistic: str = DEFAULTS["statistic"]
    origins: dict[str, Choice] = field(default_factory=dict)
    compare_scenario: Optional[str] = None
    compare_period: Optional[str] = None
    limit: int = 5
    review_slots: Optional[int] = None
    screening_audience: Optional[str] = None
    rank_filter: Optional[RankFilter] = None
    rank_request: Optional[RankRequest] = None
    admin_level: str = "district"
    shortlist_purpose: Optional[str] = None
    evidence_metrics: tuple[MetricEntry, ...] = ()
    heat_drought: Optional[HeatDroughtScreen] = None
    threshold: Optional[float] = None
    threshold_comparator: str = "≥"
    defaults_used: list[str] = field(default_factory=list)
    assumptions: list[str] = field(default_factory=list)
    clarify_reason: Optional[str] = None
    missing: list[str] = field(default_factory=list)
    clarify_question: Optional[str] = None
    clarify_options: list[str] = field(default_factory=list)
    unsupported_category: Optional[str] = None
    unsupported_reason: Optional[str] = None
    daily_query: Optional[DailyQuery] = None
    computed_statistic: Optional[str] = None
    analysis_method: Optional[str] = None
    analysis_source: Optional[str] = None

    def summary(self) -> dict[str, Any]:
        """Compact, JSON-safe view for the trace and the explanation prompt."""
        fields = {
            "kind": self.kind, "operation": self.operation, "metric": self.metric.slug if self.metric else None,
            "interpretation": self.interpretation, "places": [p.label for p in self.places], "state": self.state,
            "scenario": self.scenario, "period": self.period, "statistic": self.statistic,
            "origins": {k: {"origin": c.origin, "inherited": c.inherited} for k, c in self.origins.items()},
            "compare": [self.compare_scenario, self.compare_period] if self.compare_period else None,
            "limit": self.limit, "threshold": self.threshold, "defaults_used": self.defaults_used,
            "assumptions": self.assumptions, "clarify_reason": self.clarify_reason, "missing": self.missing,
            "unsupported_category": self.unsupported_category,
        }
        if self.daily_query is not None:
            fields["daily_query"] = asdict(self.daily_query)
        if self.computed_statistic is not None:
            fields["computed_statistic"] = self.computed_statistic
        if self.rank_filter:
            fields["rank_filter"] = {"metric": self.rank_filter.metric.slug,
                                     "comparator": self.rank_filter.comparator,
                                     "threshold": self.rank_filter.threshold, "origin": USER}
        if self.operation == "threshold_crossing":
            fields["threshold_comparator"] = self.threshold_comparator
        if self.rank_request is not None:
            fields["rank_request"] = {"scope": self.rank_request.scope, "limit": self.rank_request.limit}
        if self.shortlist_purpose or self.clarify_reason == "decision_shortlist":
            fields.update(admin_level=self.admin_level, shortlist_purpose=self.shortlist_purpose)
        if self.evidence_metrics:
            fields["evidence_metrics"] = [entry.slug for entry in self.evidence_metrics]
        if self.heat_drought is not None:
            fields["heat_drought"] = {
                name: {"comparator": minimum.symbol, "threshold": minimum.value} if minimum is not None else None
                for name, minimum in (("heat", self.heat_drought.heat), ("drought", self.heat_drought.drought))
            }
            fields["heat_drought"]["sort_by"] = self.heat_drought.sort_by
            if self.heat_drought.provisional:
                fields["heat_drought"]["provisional"] = list(self.heat_drought.provisional)
        if self.operation == "screen_places":
            fields["review_slots"] = self.review_slots
            fields["screening_audience"] = self.screening_audience
        return fields


def _published_periods(catalogue: dict[str, MetricEntry]) -> set[str]:
    return {period for entry in catalogue.values() for _, period, _ in entry.selections}


def _master_selection_errors(entry: MetricEntry, selection: MasterSelection, states: set[str]) -> list[str]:
    missing = sorted(state for state in states if not entry.supports(*selection, state=state))
    if missing:
        return [f"{entry.label} has no {' '.join(selection)} district master column published for "
                f"{', '.join(missing)}"]
    return []


def _ranking_states(state: Optional[str], catalogue: dict[str, MetricEntry]) -> set[str]:
    return {state} if state else {name for entry in catalogue.values() for name in entry.master_selections}


def _rank_scope(text: str, places: list[Place]) -> tuple[list[str], bool]:
    normalized = f" {alias(text)} "
    states = sorted({p.state for p in places if f" {alias(p.state)} " in normalized})
    national = normalized.strip() == "india" or bool(_NATIONAL_SCOPE.search(normalized))
    return states, national


def _rank_request(text: str, places: list[Place], base: Optional[ResolvedPlan] = None, *,
                  bare_limit: bool = False) -> RankRequest:
    previous = RankRequest()
    if base is not None and base.operation == "rank":
        previous = (RankRequest(base.state or "India", base.limit) if base.kind == "analysis"
                    else base.rank_request or previous)
    states, national = _rank_scope(text, places)
    if states:
        scope = states[0] if len(states) == 1 else None
    else:
        scope = "India" if national else previous.scope
    count = _RANK_LIMIT.search(text)
    bare = re.fullmatch(rf"({_COUNT})[.!?]?", text.strip(), re.IGNORECASE) if bare_limit else None
    limit = _read_count((count or bare)[1]) if count or bare else previous.limit
    return RankRequest(scope, limit if limit is None or 1 <= limit <= MAX_LIMIT else None)


def resolve_bed_shortfall(question: str, places: list[Place]) -> Optional[BedShortfallRequest]:
    """Keep explicit expected bed shortfall requests separate from climate-only rankings."""
    if not (re.search(r"\b(?:bed shortfalls?|bed shortages?|unmet bed demand)\b", question, re.IGNORECASE)
            and re.search(r"\bdistricts?\b", question, re.IGNORECASE)
            and re.search(r"\b(?:rank|shortlist|top|highest|largest|which)\b", question, re.IGNORECASE)):
        return None
    states, national = _rank_scope(question, places)
    scope = _rank_request(question, places)
    if (len(states) > 1 or (states and national) or scope.scope is None
            or places_named_in(question, places)):
        raise ValueError("Choose one state or all India for the district bed-shortfall shortlist")
    if _RANK_LIMIT.search(question) and scope.limit is None:
        raise ValueError(f"Shortlist size must be between 1 and {MAX_LIMIT}")
    if re.search(r"\b(?:observed|recorded|current\w*|today|right now|lowest|least|fewest)\b", question, re.IGNORECASE):
        raise ValueError("This analysis ranks the highest projected bed shortfalls")
    dates = re.findall(r"\b\d{4}-\d{2}-\d{2}\b", question)
    undated = re.sub(r"\d{4}-\d{2}-\d{2}", "", question)
    relative = re.search(r"\b(?:this|next|coming)\s+(?:week|month|season|summer|year)\b", question, re.I)
    if (len(dates) not in (0, 2) or relative or re.search(r"\b(?:19|20|21)\d{2}\b", undated)):
        raise ValueError("Give the first and last forecast dates as YYYY-MM-DD, or use the published dates")
    window = (date.fromisoformat(dates[0]), date.fromisoformat(dates[1])) if dates else None
    scenario = stated_scenario(question)
    scenario_tokens = {re.sub(r"\D", "", token) for token in
                       re.findall(r"\bssp\s*\d\s*[-–]?\s*\d\.?\d\b", question, re.IGNORECASE)}
    if scenario_tokens and (not scenario or scenario_tokens != {scenario.removeprefix("ssp")}):
        raise ValueError("Select one published future emissions scenario")
    return BedShortfallRequest(None if national else scope.scope, scope.limit or 5, scenario, window)


def _screen_minimum(
    question: str, name: str, ceiling: float, previous: Optional[ScreenMinimum],
) -> Optional[ScreenMinimum]:
    matches = list(_JOINT_MINIMA[name].finditer(question))
    if not matches:
        return previous
    if len(matches) != 1:
        raise ValueError(f"Give one lower cutoff for {name}.")
    match = matches[0]
    operator = match["operator"] or match["unit_operator"]
    cutoff = float((match["value"] or match["unit_value"]).replace("−", "-").replace(",", ""))
    comparison = _FILTER_OPERATORS[operator.lower()] if operator else previous.symbol if previous else "≥"
    if comparison not in (">", "≥") or not 0 <= cutoff <= ceiling:
        raise ValueError(f"The {name} cutoff must be a lower bound between 0 and {ceiling:g}.")
    return ScreenMinimum(cutoff, comparison == "≥")


def resolve_heat_drought(
    question: str, base: Optional[ResolvedPlan], catalogue: dict[str, MetricEntry], drought: Optional[MetricEntry],
    places: list[Place],
) -> Optional[tuple[Optional[ResolvedPlan], list[str]]]:
    """Validate a joint district screen, a confirmation, or a revision of its criteria."""
    prior = base if base and base.heat_drought else None
    standalone = (_JOINT_HEAT.search(question) and _JOINT_DROUGHT.search(question)
                  and re.search(r"\b(?:districts?|where)\b", question, re.IGNORECASE))
    confirmed = bool(prior and (prior.kind == "clarify" or prior.heat_drought.provisional) and
                     (ACCEPT_RE.search(question) or question.strip().lower() == "use these criteria"))
    ordering = _JOINT_SORT.search(question)
    mentions_minimum = any(pattern.search(question) for pattern in _JOINT_MINIMA.values())
    revising = prior and (confirmed or ordering
                         or (_JOINT_REVISION.match(question) and mentions_minimum)
                         or any(pattern.fullmatch(question.strip().rstrip(".?!"))
                                for pattern in _JOINT_MINIMA.values()))
    if not (standalone or revising):
        return None
    if standalone and not revising and prior and prior.kind != "clarify":
        prior = None
    heat = catalogue.get(SCREEN_HEAT_METRIC)
    if heat is None:
        return None, ["this bundle is missing the published extreme-heat day count for the joint screen"]
    if drought is None:
        return None, ["this bundle is missing a drought measure for the joint screen "
                      "(the published count of months with SPI-3 below −1)"]
    temperatures = _JOINT_TEMPERATURE.findall(question)
    spi_thresholds = _JOINT_SPI_THRESHOLD.findall(question)
    if (any(float(value) != 35 or sign.lower() in (">", "above", "over") for sign, value in temperatures)
            or any(_FILTER_OPERATORS[sign.lower()] != "<" or float(value.replace("−", "-")) != -1
                   for sign, value in spi_thresholds)
            or re.search(r"\b(?:wbgt|humid heat|heat index|heat risk index|tropical nights|aridity|"
                         r"concurrent|simultaneous|same (?:months?|days?)|blocks?|observed|currently|today)\b"
                         r"|\bspi[- ]?(?!3\b)\d+\b", question, re.IGNORECASE)):
        return None, ["this screen pairs days with Tmax at or above 35°C and months with SPI-3 below −1 "
                      "as separate annual indicators"]

    states, national = _rank_scope(question, places)
    if len(states) > 1:
        return None, ["choose one state or all India for this screen"]
    if (not states and not national and re.search(r"\bdistricts?\s+(?:in|across|within)\s+", question, re.IGNORECASE)):
        return None, ["name a published state or select all India for this screen"]
    state = states[0] if states else None if national or prior is None else prior.state
    existing = prior.heat_drought if prior else HeatDroughtScreen()
    try:
        heat_minimum = _screen_minimum(question, "heat", 366, None)
        drought_minimum = _screen_minimum(question, "drought", 12, None)
    except ValueError as exc:
        return None, [str(exc)]
    provisional = tuple(name for name, explicit, prior_value in (
        ("heat", heat_minimum, existing.heat), ("drought", drought_minimum, existing.drought),
    ) if not confirmed and explicit is None and (prior_value is None or name in existing.provisional))
    screen = HeatDroughtScreen(
        heat_minimum or existing.heat or PROPOSED_HEAT_MINIMUM,
        drought_minimum or existing.drought or PROPOSED_DROUGHT_MINIMUM,
        ordering[1].lower() if ordering else existing.sort_by,
        provisional,
    )
    plan = ResolvedPlan("analysis", operation="screen_heat_drought", metric=heat, state=state, heat_drought=screen)
    _apply_selections(plan, {}, question, prior, {**catalogue, drought.slug: drought})
    selection = (plan.scenario, plan.period, plan.statistic)
    for metric in (heat, drought):
        if not metric.supports(*selection, state=state):
            return None, [f"{metric.label} has no {' '.join(selection)} value published for {state or 'India'}"]
    return plan, []


def is_rank_followup(question: str, base: Optional[ResolvedPlan]) -> bool:
    """Identify an explicit revision of an earlier ranking request."""
    return bool(base and base.operation == "rank" and
                (_RANK_FOLLOWUP.search(question) or _OUTDOOR_RANK_REPLY.fullmatch(question.strip())))


def _asked_for_rank(question: str) -> bool:
    return bool(re.search(r"\bdistricts?\b", question, re.IGNORECASE) and
                (_RANK_LIMIT.search(question) or re.search(
                    r"\b(?:rank|ranking|shortlist|top|highest|lowest|hottest|coldest)\b", question, re.IGNORECASE)))


def resolve_outdoor_rank(
    question: str, base: Optional[ResolvedPlan], catalogue: dict[str, MetricEntry], places: list[Place], *,
    pending_rank: bool = False,
) -> Optional[tuple[Optional[ResolvedPlan], list[str]]]:
    """Resolve an explicit outdoor-worker metric revision without another model guess."""
    if base is None or base.operation != "rank" or base.rank_filter is not None:
        return None
    metric = catalogue.get(OUTDOOR_WORK_METRIC)
    resuming = pending_rank and base.clarify_reason == "outdoor_rank"
    if not resuming:
        if not (pending_rank or is_rank_followup(question, base)):
            return None
        # A discarded comparison, such as "rather than outdoor heat", cannot select WBGT.
        wanted = re.split(r"\b(?:rather than|instead of|as opposed to)\b", question, maxsplit=1,
                          flags=re.IGNORECASE)[0]
        explicit_wbgt = re.search(r"\boutdoor wbgt\b", wanted, re.IGNORECASE)
        if not (OUTDOOR_WORK_RE.search(wanted) or explicit_wbgt):
            return None
        if re.search(r"\b(?:not\s+(?:for\s+)?outdoor|observed|recorded|today|this year|drought|rainfall|"
                     r"interventions?|what should|how (?:can|should|to))\b", wanted, re.IGNORECASE):
            return None
        if (re.search(r"\d\s*(?:°\s*c\b|degrees?\b)", wanted, re.IGNORECASE)
                and (metric is None or not metric_named(wanted, metric.label, metric.slug))):
            return None
        if any(metric_named(wanted, entry.label, entry.slug) for entry in catalogue.values()
               if entry.slug != OUTDOOR_WORK_METRIC):
            return None
    if metric is None:
        return None, ["the published outdoor WBGT indicator is unavailable in this bundle"]

    request = _rank_request(question, places, base, bare_limit=resuming and "limit" in base.missing)
    plan = ResolvedPlan("analysis", operation="rank", metric=metric, interpretation="outdoor_work_heat_stress",
                        state=None if request.scope == "India" else request.scope, rank_request=request)
    _apply_selections(plan, {}, question, base, catalogue)
    if request.scope is None:
        return _clarification(plan, "outdoor_rank", ["scope"]), []
    if request.limit is None:
        return _clarification(plan, "outdoor_rank", ["limit"]), []
    plan.limit = request.limit
    errors = _master_selection_errors(metric, (plan.scenario, plan.period, plan.statistic),
                                      _ranking_states(plan.state, catalogue))
    return (None, errors) if errors else (plan, [])


def resolve_decision_shortlist(
    question: str, base: Optional[ResolvedPlan], catalogue_for: Callable[[str], dict[str, MetricEntry]],
    places: list[Place], *, resuming: bool = False,
) -> Optional[tuple[Optional[ResolvedPlan], list[str]]]:
    """Turn a stated heat-planning purpose into a published shortlist or a focused question."""
    wanted = re.split(r"\b(?:rather than|instead of|as opposed to)\b", question, maxsplit=1, flags=re.IGNORECASE)[0]
    if base and base.shortlist_purpose and _FILTER_REQUEST.search(question):
        return None, ["the decision shortlist needs a verified dataset for that filter; its ranking is unchanged"]
    levels = {match.rstrip("s").lower() for match in _SHORTLIST_UNIT.findall(question)}
    data_centre = bool(_DATA_CENTRE.search(wanted))
    purposes = [key for key, pattern in _SHORTLIST_PURPOSE_WORDS.items()
                if pattern.search(wanted) and (key not in ("dry", "wet") or data_centre or resuming)]
    purpose_reply = bool(base and base.shortlist_purpose == DAYTIME_HEAT_SCREEN and (purposes or data_centre) and (
        re.match(r"\s*for\s+", wanted, re.IGNORECASE)
        or alias(wanted) in {alias(SHORTLIST_PURPOSES[key].label) for key in purposes}
        or alias(wanted) in {"hospital preparedness", "data centre siting", "data center siting"}))
    revising = bool(base and base.operation == "rank" and not base.rank_filter and (
        purpose_reply or (base.shortlist_purpose and is_rank_followup(question, base))
        or (data_centre or any(key != "outdoor" for key in purposes))
        and re.match(r"\s*(?:what about|how about|i meant|reconsider)\b", question, re.IGNORECASE)))
    fresh_rank = bool(levels and _SHORTLIST_RANK.search(question) and (_HEAT_RISK.search(question) or purposes
                      or data_centre or re.search(r"\bheat\s*wave", question, re.IGNORECASE)))
    if (not (resuming or revising or fresh_rank) or _OTHER_SHORTLIST.search(question)
            or _CANDIDATE_LIST.search(question) or _CANDIDATE_COUNT.search(question)):
        return None
    continuing = base if resuming or revising else None
    if continuing and continuing.shortlist_purpose in ("dry", "wet"):
        data_centre = data_centre or "dry" in purposes or "wet" in purposes
    request = _rank_request(question, places, continuing, bare_limit=resuming and "limit" in base.missing)
    if request.limit is None and (review := _REVIEW_SLOTS.search(question)) and review[1]:
        size = _read_count(review[1])
        request = replace(request, limit=size if 1 <= size <= MAX_LIMIT else None)
    if not request.scope and re.search(r"\bindian\s+(?:districts?|blocks?)\b", question, re.IGNORECASE):
        request = replace(request, scope="India")
    states, national = _rank_scope(question, places)
    if len(states) > 1 or (states and national):
        return None, ["choose one state or all India for this shortlist"]
    named_places = [group for group in places_named_in(question, places)
                    if not all(place.district == place.state and place.state in states for place in group)]
    if named_places:
        return None if not (purposes or data_centre) else (None, ["choose a state or all India for the shortlist"])
    if not (resuming or revising or purposes or data_centre or "block" in levels):
        if not request.scope or not request.limit:
            return None  # preserve the existing route for unscoped district questions
    if _OBSERVED_SHORTLIST.search(question):
        return None, ["this shortlist uses published model periods; the requested observed or operational period "
                      "requires a separate weather or health data source"]
    if re.search(r"\d\s*(?:°\s*c|degrees?)\b", question, re.IGNORECASE):
        return None if not (purposes or data_centre or "block" in levels) else (
            None, ["this decision shortlist uses its published indicator; a custom threshold needs a matching dataset"])
    if _RANK_LIMIT.search(question) and request.limit is None:
        return None, [f"shortlist size must be between 1 and {MAX_LIMIT}"]

    level = next(iter(levels)) if len(levels) == 1 else continuing.admin_level if continuing else "district"
    catalogue = catalogue_for(level)
    available = [key for key, purpose in SHORTLIST_PURPOSES.items() if purpose.primary in catalogue]
    if not (available or purposes or data_centre or "block" in levels or resuming or revising):
        return None
    if not available and not purposes and not data_centre:
        return None, [f"this bundle has no supported {level} indicators for decision shortlists"]
    if not resuming and not revising and re.search(
        r"\b(?:districts?|blocks?)\s+(?:in|across|within)\s+", question, re.IGNORECASE,
    ) and not (states or request.scope):
        return None, ["name a published state or choose all India for the shortlist"]
    named = [entry for entry in catalogue.values() if metric_named(wanted, entry.label, entry.slug)]
    if purposes == ["outdoor"] and (any(entry.slug != OUTDOOR_WORK_METRIC for entry in named)
                                    or re.search(r"\b(?:most|fewest|by) (?:extreme )?hot days\b",
                                                 wanted, re.IGNORECASE)):
        return None if level == "district" else (None, ["choose a supported planning purpose for this block shortlist"])
    if (named or any(pattern.search(wanted) for pattern in _HEAT_PURPOSES.values())) and not purposes and not data_centre:
        # An explicit measure remains a supported legacy choice on a district shortlist.
        return None if level == "district" else (None, ["choose a supported planning purpose for this block shortlist"])
    if (purposes or data_centre) and re.search(r"\b(?:rank|sort|order)\s+by\b", wanted, re.IGNORECASE):
        primary = {SHORTLIST_PURPOSES[key].primary for key in purposes}
        if not named or any(entry.slug not in primary for entry in named):
            return None, ["choose either the published measure for the planning purpose or a single-metric ranking"]
    if not purposes and not data_centre and continuing:
        if continuing.shortlist_purpose in SHORTLIST_PURPOSES:
            purposes = [continuing.shortlist_purpose]
        data_centre = continuing.shortlist_purpose == "cooling"
    if not purposes and not data_centre and re.search(r"\bheat\s*waves?\b", wanted, re.IGNORECASE):
        purposes = ["hazard"]
    key = purposes[0] if len(purposes) == 1 and (not data_centre or purposes[0] in ("dry", "wet")) else None
    if resuming and base.missing == ["cooling_design"] and not key:
        data_centre = True
    if (key is None and fresh_rank and not (continuing or purposes or data_centre or named)
            and len(levels) == 1 and request.scope and request.limit and SCREEN_HEAT_METRIC in catalogue
            and _HEAT_RISK.search(wanted) and not _OTHER_DAYTIME_SCREEN_INTENT.search(wanted)):
        key = DAYTIME_HEAT_SCREEN

    state = None if request.scope == "India" else request.scope
    plan = ResolvedPlan("analysis", operation="rank", rank_request=request, state=state, limit=request.limit or 5,
                        admin_level=level, shortlist_purpose=key or ("cooling" if data_centre else None))
    _apply_selections(plan, {}, question, continuing, catalogue)
    literal_scenarios = {re.sub(r"[^0-9]", "", value) for value in
                         re.findall(r"\bssp\s*\d\s*[-–]?\s*\d\.?\d\b", question, re.IGNORECASE)}
    if literal_scenarios and literal_scenarios != {plan.scenario.removeprefix("ssp")}:
        return None, ["choose one supported emissions scenario for this shortlist"]
    if len(set(re.findall(r"\b(\d{4})\s*(?:-|–|to)\s*(\d{4})\b", question))) > 1:
        return None, ["choose one published period for this shortlist"]
    if data_centre and re.search(
        r"\b(?:only|exclude|filter|must|require|subject to|with (?:enough|reliable))\b[^.!?]*"
        r"\b(?:water|tariff|grid (?:access|capacity)|power availability)\b", question, re.IGNORECASE,
    ):
        return None, ["apply site water, electricity or grid eligibility using verified site data before ranking"]
    if not data_centre and re.search(
        r"\b(?:(?:in|during|from|between|for)\s+(?:march|april|may|june|july|august|september|"
        r"october|november|december|january|february)|monsoon|seasonally|summer months)\b", wanted, re.IGNORECASE,
    ):
        return None, ["the published indicator is annual; a shortlist for specified months needs seasonal data"]
    if len(levels) > 1:
        return _clarification(plan, "decision_shortlist", ["level"], ["Districts", "Blocks"]), []
    if request.scope is None:
        return _clarification(plan, "decision_shortlist", ["scope"]), []
    if key is None:
        options = ("dry", "wet") if data_centre else ("hazard", "hospital", "outdoor")
        labels = [SHORTLIST_PURPOSES[name].label for name in options if name in available]
        if not data_centre and any(name in available for name in ("dry", "wet")):
            labels.append("Data-centre siting")
        return _clarification(plan, "decision_shortlist", ["cooling_design" if data_centre else "purpose"], labels), []
    if key not in available:
        return None, [f"{SHORTLIST_PURPOSES[key].label} needs a published {level} indicator for this bundle"]
    plan.metric = catalogue[SHORTLIST_PURPOSES[key].primary]
    selection = (plan.scenario, plan.period, plan.statistic)
    target = {state} if state else {p.state for p in places} | _ranking_states(None, catalogue)
    missing = sorted(name for name in target if not plan.metric.supports(*selection, state=name))
    if missing:
        return None, [f"{plan.metric.label} has no {' '.join(selection)} {level} values for {', '.join(missing)}"]
    return plan, []


def resolve_heat_risk(
    question: str, base: Optional[ResolvedPlan], catalogue: dict[str, MetricEntry], places: list[Place], *,
    resuming: bool = False,
) -> Optional[tuple[Optional[ResolvedPlan], list[str]]]:
    """Resolve generic heat-risk comparisons and rankings using published indicators."""
    named_metrics = [entry.slug for entry in catalogue.values() if metric_named(question, entry.label, entry.slug)]
    if _RISK_OTHER_SCOPE.search(question) or len(named_metrics) > 1:
        return None
    if not resuming and (not _HEAT_RISK.search(question)
                         or re.search(r"\d\s*(?:°\s*c|degrees?)\b", question, re.IGNORECASE)):
        return None
    purposes = [slug for slug, pattern in _HEAT_PURPOSES.items() if pattern.search(question)]
    groups = places_named_in(question, places)
    if not resuming and not named_metrics and len(groups) == 2 and all(len(group) == 1 for group in groups):
        slug = purposes[0] if len(purposes) == 1 else SCREEN_HEAT_METRIC
        if len(purposes) <= 1 and _RISK_COMPARISON.search(question) and slug in catalogue:
            raw = {"kind": "analysis", "operation": "compare_places", "metric": slug,
                   "places": [group[0].label for group in groups]}
            plan, errors = validate_plan(raw, catalogue, places, question=question)
            if plan and plan.kind == "analysis" and not purposes:
                plan.evidence_metrics = tuple(catalogue[other] for other in
                    ("tasmin_tropical_nights_gt25", "twb_days_ge_28") if other in catalogue)
            return plan, errors
    if not resuming and (groups or not _asked_for_rank(question) or named_metrics):
        return None

    request = _rank_request(question, places, base if resuming else None, bare_limit=resuming)
    if not resuming and (request.scope is None or request.limit is None):
        return None
    state = None if request.scope == "India" else request.scope
    metric = catalogue.get((named_metrics or purposes)[0]) if len(named_metrics or purposes) == 1 else None
    plan = ResolvedPlan("analysis", operation="rank", metric=metric, state=state,
                        rank_request=request, limit=request.limit, interpretation=(
                            "outdoor_work_heat_stress" if metric and metric.slug == OUTDOOR_WORK_METRIC else None))
    _apply_selections(plan, {}, question, base if resuming else None, catalogue)
    if metric is None:
        return _clarification(plan, "rank_purpose", ["metric"]), []
    errors = _master_selection_errors(metric, (plan.scenario, plan.period, plan.statistic),
                                      _ranking_states(state, catalogue))
    return (None, errors) if errors else (plan, [])


def resolve_spatial_agreement(
    question: str, catalogue: dict[str, MetricEntry], places: list[Place], *,
    other_hazards: tuple[MetricEntry, ...] = (),
) -> Optional[tuple[Optional[ResolvedPlan], list[str]]]:
    """Resolve geographic agreement on the largest changes in a published heat indicator."""
    if not (_MODEL_CONSENSUS.search(question) and _SPATIAL_CONSENSUS.search(question)):
        return None
    if _OTHER_CONSENSUS.search(question) or places_named_in(question, places):
        return None
    states, national = _rank_scope(question, places)
    if len(states) > 1:
        return None, ["choose one published state or all India for model agreement"]
    if not states and not national and re.search(r"\b(?:districts?|places)\s+(?:in|within)\s+", question, re.I):
        return None, ["name a published state or select all India for model agreement"]

    named = [entry for entry in catalogue.values() if metric_named(question, entry.label, entry.slug)]
    if not named:
        purposes = [slug for slug, pattern in _HEAT_PURPOSES.items() if pattern.search(question)]
        if any(slug not in catalogue for slug in purposes):
            return None, ["the requested heat indicator is unavailable for model agreement"]
        named = [catalogue[slug] for slug in purposes]
    if len(named) > 1:
        return None, ["select one published heat indicator for model agreement"]
    if not named and re.search(r"\b(?:wbgt|humid heat|tmax|tmin|heat index|temperature|warming)\b|\d\s*°",
                                question, re.IGNORECASE):
        return None, ["name a published heat indicator with annual per-model values for this analysis"]
    metric = named[0] if named else catalogue.get(SCREEN_HEAT_METRIC)
    if metric is None or not metric.has_yearly_models:
        return None, ["the selected heat indicator needs a published annual series for each climate model"]

    request = _rank_request(question, places)
    if _RANK_LIMIT.search(question) and request.limit is None:
        return None, [f"shortlist size must be between 1 and {MAX_LIMIT}"]
    count = request.limit or 5
    plan = ResolvedPlan("analysis", operation="spatial_agreement", metric=metric,
                        state=states[0] if states else None, limit=count,
                        evidence_metrics=() if named else other_hazards)
    _apply_selections(plan, {}, question, None, catalogue)
    scenarios = {re.sub(r"[^0-9]", "", value) for value in
                 re.findall(r"\bssp\s*\d\s*[-–]?\s*\d\.?\d\b", question, re.IGNORECASE)}
    if scenarios and scenarios != {plan.scenario.removeprefix("ssp")}:
        return None, ["choose one supported future emissions scenario for model agreement"]
    if plan.scenario == DEFAULTS["baseline_scenario"] or int(plan.period[:4]) < 2015:
        return None, ["select a future model window and scenario to compare with the historical reference"]
    if stated_comparison_periods(question) or stated_statistic(question) == "median":
        return None, ["this analysis ranks changes in each model's mean relative to the 1990–2010 reference"]
    plan.origins.pop("statistic")
    plan.defaults_used = [name for name in plan.defaults_used if name != "statistic"]
    return plan, []


def resolve_rank_filter(
    question: str, base: Optional[ResolvedPlan], catalogue: dict[str, MetricEntry], *, resume: bool = False,
) -> Optional[tuple[Optional[ResolvedPlan], list[str]]]:
    """Resolve a single tropical-night criterion added to the previous ranking."""
    request = _FILTER_REQUEST.match(question)
    adds_night_filter = request is not None and re.search(r"\bnights\b", question, re.IGNORECASE)
    if base is None or base.operation != "rank" or not (resume or (base.kind == "analysis" and adds_night_filter)):
        return None
    if base.rank_filter:
        return None, ["this ranking already has a filter. Start a new ranking to apply a different criterion"]
    metric = catalogue.get(TROPICAL_NIGHTS_METRIC)
    if metric is None:
        return None, ["the published tropical-night metric is unavailable in this bundle"]
    plan = replace(base, kind="analysis", clarify_reason=None, clarify_options=[], missing=[],
                   origins={name: replace(choice, inherited=True) for name, choice in base.origins.items()})
    condition = _NIGHT_CONDITION.fullmatch(question[request.end():].strip() if request else question.strip())
    if condition:
        threshold = float(condition["threshold"])
        if not isfinite(threshold):
            return None, ["the tropical-night condition needs a finite threshold"]
        selection = (plan.scenario, plan.period, plan.statistic)
        errors = _master_selection_errors(metric, selection, _ranking_states(plan.state, catalogue))
        if errors:
            return None, errors
        plan.rank_filter = RankFilter(metric, _FILTER_OPERATORS[condition["operator"].lower()], threshold)
        return plan, []
    return _clarification(plan, "rank_filter", ["tropical-night criterion"]), []


def _apply_selections(plan: ResolvedPlan, raw: dict[str, Any], question: str, base: Optional[ResolvedPlan],
                      catalogue: dict[str, MetricEntry], *, reply: Optional[str] = None) -> None:
    """Decide scenario, period and statistic in code, with their origins (R2-P01)."""
    inherited = base.origins if base is not None else {}
    baseline_scenario, baseline_period = DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]
    periods = _published_periods(catalogue)
    said_period = (stated_period(reply, periods) if reply else None) or stated_period(question, periods)
    said_scenario = (stated_scenario(reply) if reply else None) or stated_scenario(question)
    scenario = choose(said_scenario, inherited.get("scenario"), raw.get("scenario"), DEFAULTS["scenario"])
    future_period_named = said_period is not None and int(said_period[:4]) >= 2015
    # A historical scenario the user did not state cannot stand against a future period they did
    # state, nor run an operation that already compares against the reference period.
    if scenario.value == baseline_scenario and scenario.origin != USER and (
            future_period_named or plan.operation not in HISTORICAL_OPERATIONS):
        model_scenario = raw.get("scenario") if raw.get("scenario") != baseline_scenario else None
        scenario = choose(None, None, model_scenario, DEFAULTS["scenario"])
    if scenario.value == baseline_scenario and said_period is None:
        period = Choice(baseline_period, scenario.origin, scenario.inherited)
    else:
        inherited_period = inherited.get("period")
        if inherited_period is not None and inherited_period.value == baseline_period != scenario.value:
            inherited_period = None  # a reference-period choice does not carry into a future scenario
        model_period = raw.get("period") if raw.get("period") != baseline_period or scenario.value == baseline_scenario else None
        period = choose(said_period, inherited_period, model_period, DEFAULTS["period"])
    said_statistic = (stated_statistic(reply) if reply else None) or stated_statistic(question)
    statistic = choose(said_statistic, inherited.get("statistic"), raw.get("statistic"), DEFAULTS["statistic"])
    plan.origins = {"scenario": scenario, "period": period, "statistic": statistic}
    if base is not None and base.kind == "clarify":
        # Choices held by a pending clarification were never shown as an answer: they keep
        # their origin but are not "carried over from the earlier question".
        plan.origins = {k: Choice(c.value, c.origin) for k, c in plan.origins.items()}
    plan.scenario, plan.period, plan.statistic = scenario.value, period.value, statistic.value
    plan.defaults_used = [name for name, choice in plan.origins.items() if choice.origin == DEFAULT]


def _model_places(raw: dict[str, Any], places: list[Place]) -> tuple[list[Place], Optional[str], list[str], list[Place]]:
    """Resolve the model's place names: (districts, state, errors, ambiguous matches)."""
    state_hint = raw.get("state")
    resolved: list[Place] = []
    state: Optional[str] = None
    errors: list[str] = []
    for name in raw.get("places") or []:
        match = resolve_place(str(name), places, state_hint)
        if match.kind == "none":
            errors.append(f"place not found at district level: {name!r}")
        elif match.kind == "state":
            state = match.matches[0].state
        elif len(match.matches) > 1:
            return [], state, [], list(match.matches)
        else:
            resolved.extend(match.matches)
    if state_hint and not state:
        state_match = resolve_place(str(state_hint), places)
        if state_match.kind == "state":
            state = state_match.matches[0].state
        elif not resolved:
            errors.append(f"state not found: {state_hint!r}")
    return resolved, state, errors, []


def _place_from_request(question: str, places: list[Place], base: Optional[ResolvedPlan]) -> tuple[list[Place], list[Place], bool]:
    """A district the request names when the model gave none: (place, ambiguous matches, several named).

    The wording comes first; otherwise a single district from the earlier turn is kept. Several
    named districts or a shared name are reported, never reduced to one (R2-P01).
    """
    groups = places_named_in(question, places)
    if len(groups) == 1 and len(groups[0]) == 1:
        return [groups[0][0]], [], False
    if len(groups) == 1:
        return [], list(groups[0]), False
    if len(groups) > 1:
        return [], [], True
    if base is not None and len(base.places) == 1:
        return list(base.places), [], False
    return [], [], False


def _clarification(plan: ResolvedPlan, reason: str, missing: list[str], options: Optional[list[str]] = None) -> ResolvedPlan:
    """Turn a partly resolved plan into a typed clarification; code writes its text later."""
    plan.kind = "clarify"
    plan.clarify_reason = reason
    plan.missing = missing
    plan.clarify_options = list(options or [])[:4]
    return plan


def _read_count(token: str) -> int:
    return int(token) if token.isdecimal() else _COUNT_WORDS[token.lower()]


def _screen_candidates(
    text: str, model_names: list[str], places: list[Place], *, list_reply: bool = False,
) -> tuple[list[Place], bool]:
    """Resolve the named pool and indicate when a name needs confirmation."""
    explicit = _CANDIDATE_LIST.search(text)
    if explicit or list_reply:
        listed = explicit[1] if explicit else text.strip().rstrip(".!?")
        list_text = re.split(r"\s+(?:under\s+(?:ssp|rcp)|(?:in|during)\s+\d{4})", listed,
                             maxsplit=1, flags=re.IGNORECASE)[0]

        # State-qualified entries can be written as District (State).
        def resolve(name: str) -> PlaceMatch:
            return resolve_place(re.sub(r"\s+\(([^()]+)\)$", r", \1", name.strip()), places)

        matches = []
        for part in re.split(r"\s*[,;]\s*", list_text.strip()):
            if not part:
                continue
            match = resolve(part)
            if match.kind == "none":
                matches.extend(resolve(name) for name in re.split(r"\s+and\s+(?![^()]*\))", part, flags=re.IGNORECASE))
            else:
                matches.append(match)
        if any(match.kind != "district" or len(match.matches) != 1 for match in matches):
            return [], True
        candidates = [match.matches[0] for match in matches]
        return list(dict.fromkeys(candidates)), False

    groups = places_named_in(text, places)
    padded = f" {alias(text)} "
    unknown = any(f" {alias(name)} " in padded and resolve_place(name, places).kind == "none"
                  for name in model_names if name.strip())
    return [group[0] for group in groups if len(group) == 1], unknown or any(len(group) > 1 for group in groups)


def _validate_screen(
    raw: dict[str, Any], catalogue: dict[str, MetricEntry], places: list[Place], question: str,
    base: Optional[ResolvedPlan], reply: Optional[str],
) -> tuple[Optional[ResolvedPlan], list[str]]:
    """Validate the outdoor-heat review using the user's stated candidates and review capacity."""
    if base is not None and (base.operation != "screen_places" or reply is None and _NEW_SCREEN_RE.match(question)):
        base = None
    if base is None and not _REVIEW_INTENT.search(question):
        return None, ["screen_places is for selecting named districts for further heat assessment"]
    plan = ResolvedPlan("analysis", operation="screen_places")
    user_reply = reply or ""
    _apply_selections(plan, {}, question if reply is None else user_reply, base, catalogue)
    missing = set(base.missing) if base is not None and reply is not None else set()

    if re.search(r"\b(company|corporate|business|our sites?|our facilit(?:y|ies))\b", question, re.IGNORECASE):
        plan.screening_audience = "company"
    elif re.search(r"\b(government|department|public program(?:me)?|public agency|district administration)\b",
                   question, re.IGNORECASE):
        plan.screening_audience = "public"
    elif base is not None:
        plan.screening_audience = base.screening_audience

    candidate_text = user_reply if "candidates" in missing else question
    candidates, uncertain = _screen_candidates(candidate_text, raw.get("places") or [], places,
                                                list_reply="candidates" in missing)
    if base is not None and base.places and "candidates" not in missing:
        if reply is None and (uncertain or set(candidates).difference(base.places)):
            return None, ["this brief keeps its original districts. Start a new screening to change the candidate list"]
        candidates, uncertain = base.places, False
    declared = _CANDIDATE_COUNT.search(question)
    if not uncertain and 2 <= len(candidates) <= MAX_SCREEN_CANDIDATES and (
            declared is None or len(candidates) == _read_count(declared[1])):
        plan.places = candidates

    slot_text = user_reply if "review_slots" in missing else question
    counts = {_read_count(first or second) for first, second in _REVIEW_SLOTS.findall(slot_text)}
    if "review_slots" in missing and re.fullmatch(rf"{_COUNT}[.?!]?", slot_text.strip(), re.IGNORECASE):
        counts.add(_read_count(slot_text.strip().rstrip(".?!")))
    if base is not None and reply is not None and base.review_slots is not None and "review_slots" not in missing:
        plan.review_slots = base.review_slots
    elif len(counts) == 1:
        plan.review_slots = counts.pop()
    elif not counts and base is not None and "review_slots" not in missing:
        plan.review_slots = base.review_slots
    if plan.review_slots is not None and (
            plan.review_slots < 1 or plan.places and plan.review_slots > len(plan.places)):
        plan.review_slots = None

    if (OUTDOOR_WORK_RE.search(question) or _OUTDOOR_SCREEN_RE.search(question)
            or base is not None and base.interpretation == "outdoor_work_heat_stress"
            or "concern" in missing and ACCEPT_RE.search(user_reply)):
        plan.interpretation = "outdoor_work_heat_stress"
    if not plan.places:
        return _clarification(plan, "screening", ["candidates"]), []
    if plan.review_slots is None:
        return _clarification(plan, "screening", ["review_slots"]), []
    if plan.interpretation is None:
        return _clarification(plan, "screening", ["concern"]), []
    scenario_stated = stated_scenario(user_reply) if "scenario" in missing else stated_scenario(question)
    if (plan.scenario == DEFAULTS["baseline_scenario"]
            or "scenario" in missing and scenario_stated is None
            or re.search(r"\b(?:ssp|rcp)\s*\d", question, re.IGNORECASE) and plan.origins["scenario"].origin != USER):
        return _clarification(plan, "screening", ["scenario"], ["SSP2-4.5", "SSP5-8.5"]), []
    if plan.origins["period"].origin != USER:
        return _clarification(plan, "screening", ["period"]), []

    metric = catalogue.get(OUTDOOR_WORK_METRIC)
    if metric is None:
        return None, ["the published outdoor WBGT indicator is unavailable in this bundle"]
    plan.metric = metric
    if not metric.supports(plan.scenario, plan.period, plan.statistic):
        return _clarification(plan, "screening", ["period"]), []
    return plan, []


def validate_plan(raw: dict[str, Any], catalogue: dict[str, MetricEntry], places: list[Place], *,
                  question: str = "", base: Optional[ResolvedPlan] = None,
                  pending_operation: Optional[str] = None,
                  reply: Optional[str] = None) -> tuple[Optional[ResolvedPlan], list[str]]:
    """Validate a model plan. Returns (plan, errors); plan is None when errors must be fixed.

    Args:
        raw: The model's JSON plan.
        catalogue, places: What exists.
        question: The user's wording (for a reply to a clarification, the original question
            plus the reply). Selections and omitted places are read from it.
        base: The plan this request continues: the previous analysis for a follow-up, or the
            pending clarification being answered. Its choices are inherited with their origins.
        pending_operation: The operation a pending clarification belongs to; it is kept.
        reply: The user's reply to that clarification. A district or metric the clarification
            asked for counts only if the reply names it (or accepts the proposed metric);
            otherwise the model filled it in and the question is asked again (R2-P01).
    """
    raw = dict(raw)
    # An observed model slip (gpt-oss, 2026-11-13): an operation name given as the kind.
    if raw.get("kind") in OPERATIONS:
        raw["operation"], raw["kind"] = raw["kind"], "analysis"
    kind = raw.get("kind")
    if kind not in KINDS:
        return None, [f"kind must be one of {KINDS}"]
    if pending_operation:
        if raw.get("operation") not in (None, pending_operation):
            return None, [f"keep operation {pending_operation}: the user is answering a question about it"]
        raw["operation"] = pending_operation
        if kind == "clarify":
            kind = "analysis"  # the user has answered; re-check what is still missing below

    if kind == "unsupported":
        plan = ResolvedPlan(kind="unsupported",
                            unsupported_category=raw.get("unsupported_category")
                            if raw.get("unsupported_category") in UNSUPPORTED_CATEGORIES else "other",
                            unsupported_reason=(raw.get("unsupported_reason") or "").strip() or None)
        continuing_rank = pending_operation == "rank" or is_rank_followup(question, base)
        if _asked_for_rank(question) or continuing_rank:
            request_base = base if continuing_rank else None
            plan.operation = "rank"
            plan.rank_request = _rank_request(reply or question, places, request_base)
            plan.state = None if plan.rank_request.scope == "India" else plan.rank_request.scope
            if plan.rank_request.limit is not None:
                plan.limit = plan.rank_request.limit
            _apply_selections(plan, {}, reply or question, request_base, catalogue)
            return plan, []
        _apply_selections(plan, raw, question, None, catalogue)
        resolved, _, _, _ = _model_places(raw, places)
        if not resolved:
            resolved, _, _ = _place_from_request(question, places, None)
        plan.places = resolved[:1] if len(resolved) == 1 else []
        return plan, []

    operation = raw.get("operation")
    if operation == "screen_places":
        return _validate_screen(raw, catalogue, places, question, base, reply)
    if kind == "clarify" and operation not in OPERATIONS:
        question_text = (raw.get("clarify_question") or "").strip()
        if not question_text:
            return None, ["clarify plans need clarify_question"]
        plan = ResolvedPlan(kind="clarify", clarify_reason="model", clarify_question=question_text,
                            clarify_options=[str(o) for o in raw.get("clarify_options") or []][:4])
        if _asked_for_rank(question):
            plan.operation = "rank"
            plan.rank_request = _rank_request(question, places)
            _apply_selections(plan, {}, question, None, catalogue)
        return plan, []
    malformed_clarify = kind == "clarify"  # a clarify that carries an operation (R03, R09)

    errors: list[str] = []
    plan = ResolvedPlan(kind="analysis", assumptions=[str(a) for a in raw.get("assumptions") or []][:6])
    if operation not in OPERATIONS:
        return None, [f"operation must be one of {OPERATIONS}"]
    plan.operation = operation
    comparison_periods = ((stated_comparison_periods(reply) if reply else None)
                          or stated_comparison_periods(question))
    if comparison_periods and operation != "compare" and len(places_named_in(question, places)) == 1:
        return None, ["the question compares two time windows; use compare for a within-district comparison"]
    if operation != "compare":
        comparison_periods = None
    if operation == "rank":
        continuing_rank = pending_operation == "rank" or is_rank_followup(question, base)
        request = _rank_request(reply or question, places, base if continuing_rank else None)
        plan.rank_request = request
        if continuing_rank:
            if request.scope is not None:
                raw["places"] = []
                raw["state"] = None if request.scope == "India" else request.scope
        if request.limit is not None:
            raw["limit"] = request.limit

    interp = interpretation_by_id(raw.get("interpretation"))
    slug = raw.get("metric") or (interp.metric if interp else None)
    if slug is None and base is not None and base.metric is not None:
        slug = base.metric.slug
    missing: list[str] = []
    if slug is None:
        if operation != "profile":
            missing.append("metric")
    elif slug not in catalogue:
        errors.append(f"metric must be one of {sorted(catalogue)}")
    else:
        plan.metric = catalogue[slug]
    plan.interpretation = interp.id if interp else (base.interpretation if base is not None and slug and
                                                    base.metric is not None and base.metric.slug == slug else None)
    _apply_selections(plan, raw, question, base, catalogue, reply=reply)
    if comparison_periods:
        reference_period, plan.period = comparison_periods
        plan.origins["period"] = Choice(plan.period, USER)
        if "period" in plan.defaults_used:
            plan.defaults_used.remove("period")
        if reference_period == DEFAULTS["baseline_period"] and plan.scenario == DEFAULTS["baseline_scenario"]:
            scenario = choose(None, None, raw.get("scenario") if raw.get("scenario") != "historical" else None,
                              DEFAULTS["scenario"])
            plan.scenario = scenario.value
            plan.origins["scenario"] = scenario
            if scenario.origin == DEFAULT and "scenario" not in plan.defaults_used:
                plan.defaults_used.append("scenario")

    resolved, plan.state, place_errors, ambiguous = _model_places(raw, places)
    errors += place_errors
    several = False
    if operation in SINGLE_PLACE_OPERATIONS and not resolved and not ambiguous and not place_errors:
        resolved, ambiguous, several = _place_from_request(question, places, base)
    plan.places = resolved
    if ambiguous:
        return _clarification(plan, "ambiguous_place", ["district"], [p.label for p in ambiguous]), []
    if operation in SINGLE_PLACE_OPERATIONS:
        if several or len(resolved) > 1:
            return _clarification(plan, "several_places", ["district"]), []
        if not resolved and not place_errors:
            missing.insert(0, "district")
    if resolved and operation in (*SINGLE_PLACE_OPERATIONS, "compare_places") and not pending_operation:
        named_groups = places_named_in(question, places)
        if named_groups and any(not set(resolved).intersection(group) for group in named_groups):
            errors.append("keep every district explicitly named in the question")
    if pending_operation and base is not None and reply is not None:
        asked = set(base.missing)
        if "district" in asked and resolved and "district" not in missing:
            named = {p for group in places_named_in(reply, places) for p in group}
            if not set(resolved) & named:
                missing.insert(0, "district")
                plan.places = []  # not the user's: do not hold it for the next turn
        if "metric" in asked and plan.metric is not None and "metric" not in missing:
            intents = [i.intent for i in INTERPRETATIONS if i.metric == plan.metric.slug]
            accepted = ((ACCEPT_RE.search(reply) and base.metric is not None and base.metric.slug == plan.metric.slug)
                        # naming outdoor work selects the registered outdoor-work metric (CHG-0870)
                        or (plan.metric.slug == OUTDOOR_WORK_METRIC and OUTDOOR_WORK_RE.search(reply)))
            if not (accepted or metric_named(reply, plan.metric.label, plan.metric.slug, intents)):
                missing.append("metric")  # keep the model's metric as the proposal
    if missing and not errors:
        return _clarification(plan, "missing", missing), []

    if plan.scenario == DEFAULTS["baseline_scenario"] and operation not in HISTORICAL_OPERATIONS:
        errors.append(f"scenario 'historical' (the {DEFAULTS['baseline_period']} reference period) is only "
                      f"for {' or '.join(HISTORICAL_OPERATIONS)}; {operation} compares against it already")
    if plan.metric:
        selection = (plan.scenario, plan.period, plan.statistic)
        if operation == "rank":
            errors.extend(_master_selection_errors(plan.metric, selection, _ranking_states(plan.state, catalogue)))
        elif operation in ("compare", "compare_places"):
            errors.extend(_master_selection_errors(plan.metric, selection, {place.state for place in resolved}))
        elif operation in ("threshold_crossing", "model_agreement") and not plan.metric.supports(*selection):
            errors.append(f"{plan.metric.label} has no published {' '.join(selection)} selection")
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
        if comparison_periods:
            plan.compare_period = comparison_periods[0]
            plan.compare_scenario = (DEFAULTS["baseline_scenario"] if plan.compare_period == DEFAULTS["baseline_period"]
                                     else raw.get("compare_scenario") or plan.scenario)
        if plan.metric:
            reference = (plan.compare_scenario, plan.compare_period, plan.statistic)
            errors.extend(_master_selection_errors(plan.metric, reference, {place.state for place in resolved}))
    if operation == "threshold_crossing":
        threshold = raw.get("threshold")
        count = stated_crossing_count(reply or question)
        if count is not None:
            plan.threshold_comparator, threshold = count
        if threshold is None:
            errors.append("threshold_crossing needs a threshold in the metric's units")
        else:
            plan.threshold = float(threshold)
        if plan.metric and not plan.metric.has_yearly_ensemble:
            errors.append(f"{plan.metric.slug} has no yearly series")
    if operation == "model_agreement" and plan.metric and not plan.metric.has_yearly_models:
        errors.append(f"{plan.metric.slug} has no per-model yearly series")
    if errors:
        return None, errors
    if malformed_clarify:
        # The model asked a question without writing it, yet supplied a full plan: confirm the
        # measure instead of silently running the model's interpretation (R2-P02).
        return _clarification(plan, "confirm_metric", ["metric"]), []
    return plan, []


def scope_errors(question: str, plan: ResolvedPlan, places: list[Place]) -> list[str]:
    """Check that a ranking keeps the geographic scope named in the question."""
    if plan.kind != "analysis" or plan.operation != "rank":
        return []
    named, national = _rank_scope(question, places)
    if named and plan.state not in named:
        scope = plan.state or "all India"
        return [f"the question names {', '.join(named)} but the rank plan covers {scope}; "
                f"put the state in places to rank within it"]
    if not named and plan.state and national:
        return [f"the question asks for all India but the rank plan covers {plan.state}; omit the state"]
    return []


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
