"""The bounded assistant loop (ARCHITECTURE.md 15.6): the model proposes, code decides.

resolve (model) -> validate (code, max 2 retries) -> clarify / unsupported exits ->
execute (code) -> check (code; one revise) -> explain (model) -> verify (code; one retry).

Code owns everything the user relies on:

- Selections and their origins (user, default, model, inherited) are decided in code and
  disclosed; an unstated period is named in the opening lines (CHG-0873, R2-P01).
- Clarifications are typed and written by code, state the operation's limits, and can be
  resumed by a reply through ``Pending`` (CHG-0874, R2-P02).
- Every public field is checked for risk or vulnerability claims; public assumptions are
  written by code; an explanation that still fails after its retry is replaced by a
  code-written finding (CHG-0875, R2-P03).
- "Today" questions are told that current observations are unavailable; the 1990-2010
  historical runs are labelled a model reference period, never today's climate (R2-P05).
- Declines are typed, name the missing data (CHG-0867) and, for advice about one district,
  attach its heat profile for the selections the user asked about (CHG-0868/0872).
"""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

from india_resilience_tool.assistant import evidence
from india_resilience_tool.assistant import operations as ops
from india_resilience_tool.assistant.catalogue import (DAYTIME_HEAT_SCREEN, DEFAULTS, HEAT_METRICS, INTERPRETATIONS, SCENARIO_LABELS,
                                                       SCREEN_DROUGHT_METRIC, SCREEN_HEAT_METRIC, SHORTLIST_METRICS,
                                                       SHORTLIST_PURPOSES, MetricEntry, build_catalogue,
                                                       temperature_count_capability)
from india_resilience_tool.assistant.checks import analysis_claim_errors, unsupported_claims
from india_resilience_tool.assistant.context import MODEL, USER, fresh_question, places_named_in
from india_resilience_tool.assistant.data import BundleReader
from india_resilience_tool.assistant.daily_climate import (
    DailyRequestError, execute_daily_query, observed_climate_request, resolve_daily_query,
)
from india_resilience_tool.assistant.llm import ChatModel, ModelError, parse_json
from india_resilience_tool.assistant.plan import (HISTORICAL_OPERATIONS, OUTDOOR_WORK_METRIC, OUTDOOR_WORK_RE,
                                                  PLAN_SCHEMA, PROPOSED_DROUGHT_MINIMUM, PROPOSED_HEAT_MINIMUM,
                                                  SINGLE_PLACE_OPERATIONS, UNSUPPORTED_CATEGORIES,
                                                  ResolvedPlan, is_rank_followup, metric_choice_errors,
                                                  resolve_bed_shortfall,
                                                  resolve_decision_shortlist, resolve_heat_drought,
                                                  resolve_heat_risk,
                                                  resolve_outdoor_rank, resolve_rank_filter, resolve_spatial_agreement,
                                                  scope_errors, validate_plan)
from india_resilience_tool.assistant.rules import rules_for
from india_resilience_tool.data.daily_climate import DailyClimateReader
from india_resilience_tool.data.hospital_capacity import read_bed_shortfalls
from india_resilience_tool.utils.naming import alias

MAX_PLAN_TRIES = 3
NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_])-?\d+(?:,\d{3})*(?:\.\d+)?")
BRIEF_RAIN_METRIC = "pr_max_5day_precip"
DISTRICT_BRIEF_RE = re.compile(
    r"\b(?:climate (?:concerns?|hazards?|risks?|profile|outlook)|multi[- ]hazard)\b", re.IGNORECASE)
HEAT_ONLY_RE = re.compile(
    r"\b(?:heat[- ](?:only|related)|temperature only|(?:focus(?:ed)? on|only) heat)\b", re.IGNORECASE)

# Question wording that asks about risk rather than a hazard (CHG-0864).
RISK_QUESTION_RE = re.compile(r"\b(risks?|risky|vulnerab\w*|deaths?|mortality|dying)\b", re.IGNORECASE)
# Wording about the present, which model projections cannot describe (R2-P05).
TODAY_RE = re.compile(r"\b(today|now|nowadays|currently|current|present(?:ly)?|these days|at the moment|recent(?:ly)?"
                      r"|this year)\b", re.IGNORECASE)
# Requests for recommendations rather than data (CHG-0868).
ADVICE_RE = re.compile(
    r"\b(should|recommend\w*|advice|advise|interventions?|polic(?:y|ies)|action plan|what (?:can|must|to) .*\bdo"
    r"|how (?:can|do|should|to) .*\b(reduce|prevent|prepare|adapt|protect))\b", re.IGNORECASE)
# A temperature threshold named in a question, e.g. "above 40 °C" (CHG-0867).
TEMP_THRESHOLD_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(?:°\s*|deg(?:ree)?s?\s*)C\b", re.IGNORECASE)
OBSERVED_REQUEST_RE = re.compile(
    r"\b(?:observed|observations|historical record|weather station records|rain gauge records)\b", re.IGNORECASE)
# Daily-temperature metrics offered as the closest published measures (CHG-0867).
TEMPERATURE_METRICS = ("txge30_hot_days", "txge35_extreme_heat_days", "txx_annual_max")
# Data the prototype does not hold, keyed by the question words that need it (CHG-0867).
MISSING_DATA: tuple[tuple[re.Pattern, str], ...] = (
    (re.compile(r"\b(rain\w*|precipitation|monsoon|wet spells?)\b", re.IGNORECASE),
     "rainfall data; for a question about the past that means observed rainfall records, which projections "
     "cannot replace"),
    (re.compile(r"\b(drought\w*|dry spells?|aridity|water stress)\b", re.IGNORECASE),
     "a drought measure, such as a rainfall-deficit index, on periods that match the heat data (aridity is a "
     "long-term climate average, not drought)"),
    (re.compile(r"\b(flood\w*|inundation|sea level|cyclones?|storm surge)\b", re.IGNORECASE),
     "flood, cyclone or sea-level data; this prototype holds heat indicators only"),
    (re.compile(r"\b(observed|recorded|records?|actual|measured|stations?|IMD)\b", re.IGNORECASE),
     "observed weather records; every value here is climate-model output"),
    (re.compile(r"\b(blocks?|tehsils?|talukas?|mandals?)\b", re.IGNORECASE),
     "block-level values; this prototype answers at district level only"),
)
# Public decline reasons written by code, by category (R2-P03).
DECLINE_REASONS: dict[str, str] = {
    "advice": "Recommending actions or policies is outside what this assistant does: it reports climate hazard data.",
    "methodology": ("I don't have a reviewed source for that method. IRT has no approved composite heat-risk index. "
                    "Ask about a specific published indicator to see available calculation details."),
    "observed_records": "Observed weather records are not available here: every value is climate-model output.",
    "non_heat_hazard": ("I can answer district heat questions and screen for heat and drought together. "
                        "This request needs a different analysis."),
    "blocks": "This assistant answers at district level only; blocks are not yet supported.",
    "missing_metric": "No published heat indicator measures what you asked for.",
    "composite_risk": "There is no approved heat-risk index, so I cannot rank, compare or explain overall heat risk.",
}
GENERIC_DECLINE = "This is outside what the published heat data can answer."
# The limit each operation states when it has to ask (R2-P02).
OPERATION_LIMITS: dict[str, str] = {
    "model_agreement": "This analysis compares the direction of change in one district on one heat indicator.",
    "profile": "This analysis works for one district at a time.",
    "compare": "This analysis works for one district at a time.",
    "threshold_crossing": "This analysis works for one district at a time.",
}
# Operations whose answer depends on a chosen period.
PERIOD_OPERATIONS = ("rank", "compare_places", "profile", "district_brief", "compare", "model_agreement",
                     "screen_places", "spatial_agreement")
SCREENING_QUESTIONS = {
    "candidates": ("Which 2–10 districts should I screen? Give the full candidate list, for example "
                   "“Districts: Akola (Maharashtra), Nagpur (Maharashtra), Wardha (Maharashtra)”."),
    "review_slots": "How many of the named districts can you review?",
    "concern": "Is the review focused on heat conditions for outdoor workers? This screening uses outdoor WBGT.",
    "scenario": "Which future emissions scenario should I use for the screening?",
    "period": "Which published projection window should I use for the review, such as 2040–2060 (mid-century)?",
}
SCREENING_EVIDENCE = {
    "public": ("Before allocating programme resources, verify where outdoor workers are concentrated, "
               "when they work, and what workplace protections they can access."),
    "company": ("Before making a site decision, check site-level heat measurements, shift times, "
                "work intensity, and access to shade or cooling."),
    None: ("For the detailed assessment, verify where and when people work outdoors, "
           "how many workers are exposed, and what shade or cooling they can access."),
}


@dataclass
class Pending:
    """A clarification waiting for the user's reply (R2-P02)."""

    question: str
    plan: ResolvedPlan
    asked: str


@dataclass
class Answer:
    """What the assistant returns for one question."""

    kind: str
    text: str
    table: Optional[dict[str, Any]] = None
    plan: Optional[ResolvedPlan] = None
    notes: list[str] = field(default_factory=list)
    trace: list[dict[str, Any]] = field(default_factory=list)
    seconds: float = 0.0
    unverified_numbers: list[str] = field(default_factory=list)
    pending: Optional[Pending] = None
    coverage: dict[str, Any] = field(default_factory=dict)
    chart: Optional[dict[str, Any]] = None

    def remember_plan(self, previous: Optional[ResolvedPlan]) -> Optional[ResolvedPlan]:
        """Keep the latest analysis or resumable declined ranking in a chat session."""
        if self.kind == "analysis" or (self.kind == "unsupported" and self.plan and self.plan.rank_request):
            return self.plan
        if self.kind != "error" and previous and previous.kind == "unsupported":
            return None
        return previous


class Assistant:
    """Prototype district assistant for heat and a joint heat-and-drought screen."""

    def __init__(self, model: ChatModel, bundle_root: Optional[Path] = None,
                 slugs: tuple[str, ...] = HEAT_METRICS, *, daily_root: Optional[Path] = None) -> None:
        if bundle_root is None:
            from india_resilience_tool.data.optimized_bundle import resolve_optimized_bundle_root
            bundle_root = resolve_optimized_bundle_root()
        self.model = model
        self.reader = BundleReader(Path(bundle_root))
        self.bed_forecast = Path(os.getenv("IRT_ASSISTANT_BED_FORECAST") or
                                 (self.reader.bundle_root / "health_bed_forecast.json"))
        self.catalogue = build_catalogue(Path(bundle_root), slugs)
        self._shortlist_catalogues: dict[str, dict[str, MetricEntry]] = {}
        self.places = self.reader.places(next(iter(self.catalogue)))
        self.daily = DailyClimateReader(daily_root or Path(os.getenv("IRT_ASSISTANT_DAILY_DIR") or
                                                           (Path(bundle_root) / "daily_series")))
        optional = tuple(slug for slug in (SCREEN_DROUGHT_METRIC, BRIEF_RAIN_METRIC) if self.reader.states(slug))
        extra = build_catalogue(Path(bundle_root), optional)
        self.drought_metric = extra.get(SCREEN_DROUGHT_METRIC)
        self.brief_metrics = {
            "Heat": self.catalogue.get(SCREEN_HEAT_METRIC),
            "Heavy rainfall": extra.get(BRIEF_RAIN_METRIC),
            "Meteorological drought": self.drought_metric,
        }

    def _shortlist_catalogue(self, level: str) -> dict[str, MetricEntry]:
        if level not in self._shortlist_catalogues:
            existing = self.catalogue if level == "district" else {}
            slugs = tuple(slug for slug in SHORTLIST_METRICS
                          if slug not in existing and self.reader.states(slug, level=level))
            self._shortlist_catalogues[level] = {
                **existing, **build_catalogue(self.reader.bundle_root, slugs, level=level),
            }
        return self._shortlist_catalogues[level]

    # ----- prompts -------------------------------------------------------------------------
    def _resolver_prompt(self) -> str:
        metric_lines = []
        for entry in self.catalogue.values():
            statistics: dict[str, list[str]] = {}
            for scenario, period, statistic in sorted(entry.selections):
                statistics.setdefault(f"{scenario} {period}", []).append(statistic)
            selections = [f"{period} ({'/'.join(stats)})" for period, stats in statistics.items()]
            metric_lines.append(f"- {entry.slug}: {entry.label} [{entry.units}]. {entry.description[:180]} "
                                f"Published in one or more state masters: {'; '.join(selections)}.")
        interp_lines = [f"- {i.id}: {i.intent} -> {i.metric} (draft)" for i in INTERPRETATIONS]
        rule_lines = [f"- {r.text}" for r in rules_for(list(self.catalogue))]
        return "\n".join([
            "You turn a user's question about climate hazards in Indian districts into a JSON analysis plan.",
            "You never compute numbers yourself. Code runs the plan on published data.",
            "",
            "METRICS (district level only):", *metric_lines, "",
            "INTERPRETATIONS of broad concerns (use one when the question is broad):", *interp_lines, "",
            "OPERATIONS:",
            "- rank: top districts by one metric. Set places to a state name to rank within that state, or [] for all India. Use limit.",
            "- profile: all heat metrics for one district (baseline vs future). places = [district].",
            "- compare_places: one metric for 2-10 named districts side by side (same selection). Use for 'how or why does A differ from B'; the answer reports values only.",
            "- screen_places: prioritize a fixed list of candidate districts for a limited number of outdoor-heat "
            "assessments or reviews. Use for 'which districts should we assess first?' or 'which sites should we "
            "review first?' when the decision is where to investigate further. Put named candidates in places "
            "and keep unfamiliar names verbatim. Code checks the user-stated list, number of reviews and "
            "future period, and asks for missing details. Use this operation even if some details are missing.",
            "- compare: one district, one metric, between two selections (scenario/period vs compare_scenario/compare_period; default compare = historical 1990-2010).",
            "- threshold_crossing: first year one district's yearly value reaches threshold (in the metric's units). places = [district].",
            "- model_agreement: share of climate models agreeing on the direction of change for ONE district and one metric. It cannot compare places.",
            "",
            f"DEFAULTS (leave the field null to use them): scenario {DEFAULTS['scenario']}, period {DEFAULTS['period']}, statistic {DEFAULTS['statistic']}.",
            "Mid-century = 2040-2060; near term = 2020-2040; late century = 2060-2080. High emissions = ssp585.",
            "Leave scenario, period and statistic null unless the user states them; code fills the defaults.",
            f"Scenario 'historical' with period {DEFAULTS['baseline_period']} is a climate-model simulation for "
            f"past years. It is not today's climate and not observations. Use it only when the user asks for the "
            f"reference or baseline period, with {' or '.join(HISTORICAL_OPERATIONS)}.",
            "",
            "RULES:", *rule_lines, "",
            "For a general question about one district ('main concerns', 'tell me about'), use profile with metric null; do not clarify.",
            f"For questions about outdoor work or workers use {OUTDOOR_WORK_METRIC}; if you choose another metric, "
            "add an assumption saying why outdoor WBGT is not used.",
            "If the operation is clear but a district or metric is missing, use kind 'clarify' with that operation and "
            "leave the missing field null; code writes the question to the user.",
            "Never ask the user to confirm a plan you could run: run it.",
            "Use kind 'unsupported' for advice, methodology, observed records, non-heat hazards, blocks, overall risk, "
            f"or anything the metrics cannot answer; set unsupported_category to one of {list(UNSUPPORTED_CATEGORIES)} "
            "and give unsupported_reason. Put any district the question names in places.",
            "Put state names you are sure of in 'state' when the user names a district and its state.",
            "Return only the JSON plan.",
        ])

    _EXPLAIN_PROMPT = (
        "You write the answer to a user's climate question for a district planner, using ONLY the JSON result given. "
        "Lead with the finding in one or two sentences, then the key supporting values. Copy numbers exactly as they "
        "appear in the result; do not calculate new numbers, percentages or averages. Do not give causes or advice. "
        "If the result notes a premise problem, missing data or ties, say so plainly. Keep it under 150 words. "
        "Name scenarios exactly as given in scenario_label (for example SSP2-4.5). "
        "Describe historical results as model simulations and future results as model projections. "
        "Never present a calculated result as a measurement, an observed record, or an event that happened. "
        "Use plain words, never data field names such as first_single_year. For metrics measured in %, "
        "describe changes as percentage points. Keep threshold signs as in the metric name (>= stays 'at or above'). "
        "Never use the word 'risk': the values measure a heat hazard, not risk. Never tell the user their premise "
        "is wrong; say which place is higher on this metric. "
        "For a profile, lead with the two or three largest changes rather than listing every metric, and do not "
        "call heat indicators the district's climate concerns. If a baseline value is about zero, do not say a "
        "condition 'will appear'; say it rises from about zero. "
        "Do not repeat the method or caveats in detail; they are appended separately."
    )

    # ----- steps ---------------------------------------------------------------------------
    def _resolve(self, question: str, context: str, base: Optional[ResolvedPlan], pending: Optional[Pending],
                 trace: list) -> tuple[Optional[ResolvedPlan], list[str]]:
        count = temperature_count_capability(context, self.catalogue)
        if OBSERVED_REQUEST_RE.search(context):
            trace.append({"step": "check_data_capability", "reason": "observed_records", "seconds": 0.0})
            return ResolvedPlan("unsupported", unsupported_category="observed_records"), []
        if count is not None and not count[3]:
            trace.append({"step": "check_data_capability", "reason": "temperature_count", "seconds": 0.0})
            return ResolvedPlan("unsupported", unsupported_category="missing_metric"), []
        if pending is not None:
            user = (f"Original question: {pending.question}\nYou asked the user: {pending.asked}\n"
                    f"The user replied: {question}\n\nReturn the plan for the original question using the reply. "
                    f"Keep operation {pending.plan.operation}.")
        elif base is not None:
            user = (f"Previous plan (keep its fields unless the new message changes them): "
                    f"{json.dumps(base.summary())}\n\nNew message: {question}")
        else:
            user = question
        messages = [{"role": "system", "content": self._resolver_prompt()}, {"role": "user", "content": user}]
        errors: list[str] = []
        for attempt in range(1, MAX_PLAN_TRIES + 1):
            reply = self.model.chat(messages, schema=PLAN_SCHEMA)
            try:
                raw = parse_json(reply.text)
            except ModelError as exc:
                errors = [str(exc)]
                raw = None
            plan = None
            if raw is not None:
                plan, errors = validate_plan(raw, self.catalogue, self.places, question=context, base=base,
                                             pending_operation=pending.plan.operation if pending else None,
                                             reply=question if pending else None)
                if plan is not None:
                    errors = (scope_errors(context, plan, self.places)
                              + metric_choice_errors(context, plan, self.catalogue))
                    if count and plan.kind == "analysis" and (not plan.metric or plan.metric.slug not in count[3]):
                        errors.append("use the published metric that matches the requested temperature, "
                                      "daily variable and comparator: " + ", ".join(count[3]))
                    plan = None if errors else plan
            trace.append({"step": "resolve", "attempt": attempt, **reply.trace_metrics(),
                          "raw": raw, "errors": errors})
            if plan is not None:
                return plan, []
            messages += [{"role": "assistant", "content": reply.text},
                         {"role": "user", "content": "The plan is invalid: " + "; ".join(errors) + ". Return a corrected plan."}]
        return None, errors

    def _execute(self, plan: ResolvedPlan, *, previous: Optional[ResolvedPlan] = None) -> ops.OperationResult:
        entry = plan.metric
        if plan.shortlist_purpose:
            return self._execute_shortlist(plan)
        if plan.operation == "spatial_agreement":
            baseline = DEFAULTS["baseline_period"]
            annual = self.reader.model_windows(entry.slug, state=plan.state, scenario=plan.scenario, period=plan.period,
                                               baseline_period=baseline)
            places = [place for place in self.places if plan.state is None or place.state == plan.state]
            if plan.evidence_metrics:
                conversions = {}
                keys = {place.key for place in places}
                for metric in (entry, *plan.evidence_metrics):
                    source = annual if metric == entry else self.reader.model_windows(
                        metric.slug, state=plan.state, scenario=plan.scenario, period=plan.period,
                        baseline_period=baseline,
                    )
                    changes = ops.paired_model_changes(source, scenario=plan.scenario, period=plan.period,
                                                      baseline_period=baseline, keys=keys)
                    conversions[metric.label] = (changes, metric.higher_is_worse)
                result = ops.cross_hazard_model_agreement(conversions, places, limit=plan.limit,
                         scenario=plan.scenario, period=plan.period, baseline_period=baseline, scope=plan.state or "India")
                if result is not None:
                    return result
            units = "days/year" if entry.units == "days" else "percentage points" if entry.units == "%" else entry.units
            result = ops.spatial_agreement(annual, places, scenario=plan.scenario, period=plan.period,
                                         baseline_period=baseline, limit=plan.limit, metric_label=entry.label,
                                         units=units, higher_is_worse=entry.higher_is_worse, scope=plan.state or "India")
            if plan.evidence_metrics:
                result.notes.append("The requested hazards had insufficient shared model and district coverage. "
                                    "This table uses the available heat indicator.")
            return result
        if plan.operation == "screen_heat_drought":
            drought = self.drought_metric
            screen = plan.heat_drought
            selection = (plan.scenario, plan.period, plan.statistic)
            heat_column, drought_column = entry.column(*selection), drought.column(*selection)
            heat_frame = self.reader.master(entry.slug, plan.state)
            drought_frame = self.reader.master(drought.slug, plan.state)
            previous_minima = None
            if (previous and previous.kind == "analysis" and previous.heat_drought
                    and (previous.state, previous.scenario, previous.period, previous.statistic) ==
                        (plan.state, *selection)
                    and (previous.heat_drought.heat, previous.heat_drought.drought) != (screen.heat, screen.drought)):
                previous_minima = (previous.heat_drought.heat, previous.heat_drought.drought)
            return ops.screen_heat_drought(
                heat_frame, heat_column, drought_frame, drought_column,
                heat_minimum=screen.heat, drought_minimum=screen.drought, sort_by=screen.sort_by,
                previous_minima=previous_minima, provisional=screen.provisional,
            )
        if plan.operation == "rank":
            frame = self.reader.master(entry.slug, plan.state)
            scope = f"districts in {plan.state}" if plan.state else "all districts in India"
            column = entry.column(plan.scenario, plan.period, plan.statistic)
            if plan.rank_filter:
                criterion = plan.rank_filter
                filter_frame = self.reader.master(criterion.metric.slug, plan.state)
                filter_column = criterion.metric.column(plan.scenario, plan.period, plan.statistic)
                return ops.rank_with_filter(
                    frame, column, filter_frame, filter_column, limit=plan.limit, higher_is_worse=entry.higher_is_worse,
                    label=entry.label, units=entry.units, scope_label=scope, filter_label=criterion.metric.label,
                    comparator=criterion.comparator, threshold=criterion.threshold,
                )
            return ops.rank(frame, column, limit=plan.limit,
                            higher_is_worse=entry.higher_is_worse, label=entry.label, units=entry.units,
                            scope_label=scope)
        if plan.operation == "compare_places":
            if plan.evidence_metrics:
                return self._compare_heat_evidence(plan)
            frames = [self.reader.master(entry.slug, s) for s in sorted({p.state for p in plan.places})]
            return ops.compare_places(pd.concat(frames, ignore_index=True),
                                      entry.column(plan.scenario, plan.period, plan.statistic),
                                      [p.key for p in plan.places], units=entry.units, metric_label=entry.label,
                                      selection_label=f"{plan.scenario} {plan.period}, ensemble {plan.statistic}")
        if plan.operation == "screen_places":
            states = sorted({place.state for place in plan.places
                             if entry.supports(plan.scenario, plan.period, plan.statistic, state=place.state)})
            column = entry.column(plan.scenario, plan.period, plan.statistic)
            frames = [self.reader.master(entry.slug, state) for state in states]
            frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=["district_key", column])
            return ops.screen_places(frame, column, plan.places, review_slots=plan.review_slots,
                                     metric_label=entry.label)
        place = plan.places[0]
        if plan.operation in ("profile", "district_brief"):
            rows = {}
            baseline = (DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"])
            brief = plan.operation == "district_brief"
            entries = ({entry.slug: entry for entry in self.brief_metrics.values() if entry}
                       if brief else self.catalogue)
            for slug, metric in entries.items():
                if not (metric.supports(plan.scenario, plan.period, plan.statistic, state=place.state)
                        and metric.supports(*baseline, plan.statistic, state=place.state)):
                    continue
                frame = self.reader.master(slug, place.state)
                match = frame[frame["district_key"] == place.key]
                rows[slug] = match.iloc[0] if not match.empty else None
            result = ops.profile(rows, entries, scenario=plan.scenario, period=plan.period,
                                 statistic=plan.statistic, baseline=baseline, place_label=place.label)
            if brief:
                paired = {row["metric"]: row for row in result.rows}
                result.operation = "district_brief"
                result.title = f"Climate hazard evidence for {place.label}"
                result.facts["groups"] = {family: paired.get(entry.label) if entry else None
                                           for family, entry in self.brief_metrics.items()}
                result.coverage["hazards_requested"] = len(self.brief_metrics)
                result.coverage["hazards_compared"] = sum(row is not None and row["change"] is not None
                                                          for row in result.facts["groups"].values())
            return result
        if plan.operation == "compare":
            frame = self.reader.master(entry.slug, place.state)
            matches = frame[frame["district_key"] == place.key]
            if matches.empty:
                return ops.OperationResult("compare", f"{entry.label} for {place.label}", [], [], "",
                                           notes=[f"No district master row for {place.label}."])
            return ops.compare(matches.iloc[0], entry.column(plan.compare_scenario, plan.compare_period, plan.statistic),
                               entry.column(plan.scenario, plan.period, plan.statistic),
                               label_a=f"{plan.compare_scenario} {plan.compare_period}",
                               label_b=f"{plan.scenario} {plan.period}", units=entry.units,
                               place_label=place.label, metric_label=entry.label)
        if plan.operation == "threshold_crossing":
            return ops.threshold_crossing(self.reader.yearly_ensemble(entry.slug, place),
                                          self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                          threshold=plan.threshold, units=entry.units, metric_label=entry.label,
                                          place_label=place.label, comparator=plan.threshold_comparator)
        return ops.model_agreement(self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                   period=plan.period, baseline_period=DEFAULTS["baseline_period"], units=entry.units,
                                   metric_label=entry.label, place_label=place.label)

    def _compare_heat_evidence(self, plan: ResolvedPlan) -> ops.OperationResult:
        places = plan.places
        selection = (plan.scenario, plan.period, plan.statistic)
        columns = ["indicator", "units", *(place.label for place in places), "higher value",
                   "median paired difference", "model difference range", "matched models",
                   "models higher in first district", "models higher in second district", "models tied"]
        rows = []
        directions_by_indicator = set()
        disagreement = []
        models_compared = 0
        for metric in (plan.metric, *plan.evidence_metrics):
            column = metric.column(*selection)
            values = []
            for place in places:
                if metric.supports(*selection, state=place.state):
                    frame = self.reader.master(metric.slug, place.state)
                    series = frame.loc[frame["district_key"].eq(place.key), column]
                    value = pd.to_numeric(series, errors="coerce").iloc[0] if len(series) == 1 else np.nan
                    values.append(round(float(value), ops.DISPLAY_DECIMALS) if np.isfinite(value) else None)
                else:
                    values.append(None)
            levels = pd.DataFrame()
            if metric.has_yearly_models:
                try:
                    annual = pd.concat([
                        self.reader.model_windows(metric.slug, state=state, scenario=plan.scenario, period=plan.period)
                        for state in dict.fromkeys(place.state for place in places)
                    ], ignore_index=True)
                    levels = ops.paired_place_levels(annual, places=places, scenario=plan.scenario, period=plan.period)
                except (KeyError, ValueError, OSError):
                    pass
            higher = None
            detail = [None] * 6
            if len(levels.columns) >= 2:
                values = levels.median(axis=1).round(ops.DISPLAY_DECIMALS).tolist()
                differences = levels.iloc[0] - levels.iloc[1]
                spread = ops.model_spread(differences)
                positive = int(differences.round(ops.DISPLAY_DECIMALS).gt(0).sum())
                negative = int(differences.round(ops.DISPLAY_DECIMALS).lt(0).sum())
                detail = [round(spread.median, ops.DISPLAY_DECIMALS),
                          f"{spread.low:.1f} to {spread.high:.1f}", spread.count,
                          positive, negative, spread.count - positive - negative]
                models_compared += 1
                if positive and negative:
                    disagreement.append(metric.label)
            if all(value is not None for value in values):
                higher = "Tie at displayed precision" if values[0] == values[1] else places[int(values[1] > values[0])].label
                directions_by_indicator.add(higher)
            units = "nights/year" if metric.slug == "tasmin_tropical_nights_gt25" else self._shortlist_units(metric)
            rows.append(dict(zip(columns, (metric.label, units, *values, higher, *detail))))
        paired = sum(row["higher value"] is not None for row in rows)
        if paired:
            leader = next(iter(directions_by_indicator))
            directions = ("The higher district summary varies by indicator." if len(directions_by_indicator) > 1 else
                          f"{leader} on the available comparisons." if leader.startswith("Tie") else
                          f"{leader} has the higher displayed district summary for each indicator.")
            finding = f"{paired} of {len(rows)} heat indicators have values for both districts. {directions}"
        else:
            finding = "No heat indicator had published values for both districts under the requested selection."
        if disagreement:
            finding += f" The models disagree about which district is higher for {', '.join(disagreement)}."
        if models_compared:
            highest = next(row for row in rows if row["matched models"] is not None)
            first, second = places
            finding += (f" For {highest['indicator']}, the median paired difference "
                        f"({first.district} minus {second.district}) is {highest['median paired difference']:+g} "
                        f"{highest['units']} across {highest['matched models']} models "
                        f"(range {highest['model difference range']}).")
        else:
            columns = columns[:-6]
            rows = [{column: row[column] for column in columns} for row in rows]
        return ops.OperationResult("compare_places", "Modeled heat indicators by district", columns, rows,
                                   f"Same model experiment and period for each district. Paired summaries subtract "
                                   f"{places[1].district} from {places[0].district} within each model. District values "
                                   f"are matched-model medians where coverage permits and published ensemble "
                                   f"{plan.statistic} values otherwise. Blank model fields have insufficient coverage.",
                                   coverage={"indicators_compared": paired, "indicators_requested": len(rows),
                                             "indicators_with_paired_models": models_compared},
                                   facts={"key_finding": finding})

    def _execute_shortlist(self, plan: ResolvedPlan) -> ops.OperationResult:
        purpose = SHORTLIST_PURPOSES[plan.shortlist_purpose]
        metric = plan.metric
        level, state = plan.admin_level, plan.state
        key = f"{level}_key"
        selection = (plan.scenario, plan.period, plan.statistic)
        column = metric.column(*selection)
        frame = self.reader.master(metric.slug, state, level=level).copy()
        if frame[key].isna().any() or frame[key].eq("").any() or frame[key].duplicated().any():
            raise ValueError(f"Each {level} needs a non-empty, unique administrative key")
        catalogue = self._shortlist_catalogue(level)
        details: dict[str, str] = {}
        for slug in purpose.supporting:
            entry = catalogue.get(slug)
            if entry is None or not entry.supports(*selection, state=state):
                continue
            source = entry.column(*selection)
            evidence_frame = self.reader.master(slug, state, level=level)
            evidence_series = evidence_frame.set_index(key)[source]
            if not evidence_series.index.is_unique:
                continue
            values = pd.to_numeric(evidence_series, errors="coerce").astype("float64")
            frame[source] = frame[key].map(values.round(ops.DISPLAY_DECIMALS))
            units = "nights/year" if slug == "tasmin_tropical_nights_gt25" else self._shortlist_units(entry)
            details[source] = f"{entry.label} ({units})"

        units = self._shortlist_units(metric)
        scope = f"{level}s in {state or 'India'}"
        panel = pd.DataFrame()
        if metric.has_yearly_models:
            try:
                annual = self.reader.model_windows(metric.slug, state=state, scenario=plan.scenario,
                                                   period=plan.period, level=level)
                panel = ops.shortlist_model_levels(annual, candidates=pd.Index(frame[key]), level=level,
                                                   scenario=plan.scenario, period=plan.period)
            except (KeyError, ValueError, OSError):
                pass
        statistic_origin = plan.origins.get("statistic")
        explicitly_mean = (plan.statistic == "mean" and statistic_origin is not None
                           and statistic_origin.origin == USER)
        published = frame.loc[np.isfinite(pd.to_numeric(frame[column], errors="coerce")), key]
        rank_panel = panel.reindex(published).dropna(axis=1)
        use_model_median = not explicitly_mean and len(rank_panel.columns) >= 2 and len(rank_panel) > 0
        rank_column = column
        published_statistic = plan.statistic
        if use_model_median:
            rank_column = "_model_median"
            frame[rank_column] = frame[key].map(rank_panel.median(axis=1))
            for field, values in (("_model_low", rank_panel.min(axis=1)), ("_model_high", rank_panel.max(axis=1))):
                frame[field] = frame[key].map(values.round(ops.DISPLAY_DECIMALS))
            details.update({"_model_low": "Model minimum", "_model_high": "Model maximum"})
        elif not explicitly_mean and plan.statistic != "median":
            median_column = metric.column(plan.scenario, plan.period, "median")
            if median_column in frame and np.isfinite(pd.to_numeric(
                frame.loc[frame[key].isin(published), median_column], errors="coerce",
            )).all():
                rank_column, published_statistic = median_column, "median"
        result = ops.rank(frame, rank_column, limit=plan.limit, higher_is_worse=purpose.highest_first, label=metric.label,
                          units=units, scope_label=scope, details=details, level=level, include_keys=True)
        result.title += f" ({units})"
        if use_model_median:
            result.title += " · Median across models"
            result.coverage["models_in_rank"] = len(rank_panel.columns)
            result.method = ("Ranks the median of complete per-model period averages on common model coverage. "
                             f"Ties are equal at {ops.DISPLAY_DECIMALS} decimal place.")
            result.notes.append(f"Median and range use the same {len(rank_panel.columns)} models in every ranked place.")
        else:
            result.notes.append(f"Ranking uses the published ensemble {published_statistic}. "
                                "The ranking table does not have a model range.")
        plan.computed_statistic = "median" if use_model_median else published_statistic
        result.facts["ranking_statistic"] = ("median across models" if use_model_median
                                             else f"published ensemble {published_statistic}")
        result.method += " Supporting indicators use the same scenario and period and do not affect rank."
        result.notes.append("Source: IRT optimized climate-model bundle, using published polygon-aggregated values.")
        if purpose.supporting and len(details) < len(purpose.supporting):
            result.notes.append("Some supporting indicators were unavailable for this selection.")
        if any(row[heading] is None for row in result.rows for heading in details.values()):
            result.notes.append("Blank supporting values are missing. They do not affect eligibility.")
        if result.coverage["units_with_values"] > plan.limit and metric.has_yearly_models:
            candidates = frame.loc[np.isfinite(pd.to_numeric(frame[rank_column], errors="coerce")), key]
            common = rank_panel if use_model_median else panel.loc[panel.index.isin(candidates)].dropna()
            stability = ops.model_cutoff_membership(
                common, selected=result.facts["selected_keys"], candidates=len(candidates),
                limit=plan.limit, highest_first=purpose.highest_first,
            )
            result.coverage["shortlist_stability"] = stability
            if stability.get("variable_membership"):
                name = "Models selecting this place"
                result.columns.append(name)
                for row, unit in zip(result.rows, result.facts["selected_keys"]):
                    row[name] = stability["selected_model_counts"].get(unit)
            if "variable_membership" in stability:
                result.notes.append("The cutoff check ranks period-average levels within each model on common "
                                    "coverage. Model counts describe this ensemble.")
        return result

    @staticmethod
    def _shortlist_units(entry: MetricEntry) -> str:
        return "days/year" if entry.units == "days" else entry.units

    # ----- what the user reads, written by code --------------------------------------------
    @staticmethod
    def _selection_value(plan: ResolvedPlan, name: str) -> str:
        if name == "scenario":
            return SCENARIO_LABELS.get(plan.scenario, plan.scenario)
        if name == "period":
            return (f"{plan.period} (model reference period, not today's climate)"
                    if plan.scenario == DEFAULTS["baseline_scenario"] else plan.period)
        return f"ensemble {plan.statistic}"

    def _selection_note(self, plan: ResolvedPlan, *, include_statistic: bool = True) -> str:
        """Each selection with its origin (R2-P01)."""
        names = ("scenario", "statistic") if plan.operation == "threshold_crossing" else ("scenario", "period", "statistic")
        if not include_statistic:
            names = tuple(name for name in names if name != "statistic")
        parts = [f"{self._selection_value(plan, n)} — {plan.origins[n].describe()}" for n in names if n in plan.origins]
        return "Selection: " + "; ".join(parts) + "."

    def _disclosures(self, plan: ResolvedPlan, result: ops.OperationResult, question: str) -> list[str]:
        notes = list(result.notes)
        cov = result.coverage
        if (cov.get("units_missing") and not plan.rank_filter
                and plan.operation not in ("screen_places", "screen_heat_drought")):
            notes.append(f"{cov['units_missing']} of {cov['units_total']} {plan.admin_level}s have no value and are excluded.")
        if plan.operation == "profile":
            notes.append("This prototype covers heat indicators only; other hazards are not included.")
        if plan.origins:
            notes.append(self._selection_note(plan, include_statistic="models_in_rank" not in cov
                                              and not cov.get("indicators_with_paired_models")
                                              and plan.computed_statistic in (None, plan.statistic)))
        if plan.interpretation:
            interp = next(i for i in INTERPRETATIONS if i.id == plan.interpretation)
            notes.append(f"Your question was read as '{interp.id.replace('_', ' ')}' using {plan.metric.label}; "
                         f"this is a draft interpretation and does not measure {interp.not_measured}.")
        notes.append(f"Method: {result.method}")
        for rule in rules_for([plan.metric.slug] if plan.metric else []):
            if rule.enforcement == "disclose" and rule.disclosure:
                notes.append(rule.disclosure)
        # Model-written assumptions stay in the plan and trace; only a stated reason for not using
        # outdoor WBGT is published, and only if it passes the checks (R2-P03).
        if plan.metric and plan.metric.slug != OUTDOOR_WORK_METRIC and OUTDOOR_WORK_RE.search(question):
            reason = next((a for a in plan.assumptions if "outdoor wbgt" in a.lower() or OUTDOOR_WORK_METRIC in a), None)
            if reason and not unsupported_claims(reason):
                notes.append(f"Reason given for not using outdoor WBGT: {self._readable(reason)}")
        return notes

    def _lead(self, question: str, plan: ResolvedPlan) -> list[str]:
        """Opening lines written by code, so the answer stays within what it measures."""
        lines: list[str] = []
        if plan.operation == "profile":
            lines.append("Heat indicators only; other climate hazards are not covered.")  # CHG-0869
        reference = plan.scenario == DEFAULTS["baseline_scenario"]
        if TODAY_RE.search(question):  # R2-P05
            lines.append("Current observed conditions are not available here: every value is a climate-model estimate."
                         + (f" This uses the {DEFAULTS['baseline_period']} model reference period (model runs for "
                            "past years), not today's climate." if reference else ""))
        elif reference and plan.origins.get("scenario") and plan.origins["scenario"].origin == MODEL:
            lines.append(f"The assistant chose the {DEFAULTS['baseline_period']} model reference period (model runs "
                         "for past years); your question did not specify it.")
        if RISK_QUESTION_RE.search(question):  # CHG-0864
            measured = plan.metric.label if plan.metric and not plan.evidence_metrics else "heat hazard indicators"
            lines.append("I can't measure overall heat risk: there is no approved heat-risk index, and risk also "
                         f"depends on who is exposed and how vulnerable they are. This answer shows {measured} only.")
        lines += self._unstated_selection_lines(plan)
        return lines

    def _unstated_selection_lines(self, plan: ResolvedPlan) -> list[str]:
        """Name a period or scenario the user did not state (CHG-0873, R2-P01)."""
        period, scenario = plan.origins.get("period"), plan.origins.get("scenario")
        if period is None or scenario is None or plan.scenario == DEFAULTS["baseline_scenario"]:
            return []
        unstated: list[tuple[str, str, str]] = []
        if plan.operation in PERIOD_OPERATIONS and period.origin != USER and not period.inherited:
            unstated.append(("time period", plan.period, period.origin))
        if (plan.operation in (*PERIOD_OPERATIONS, "threshold_crossing") and scenario.origin != USER
                and not scenario.inherited):
            unstated.append(("emissions scenario", SCENARIO_LABELS.get(plan.scenario, plan.scenario), scenario.origin))
        if not unstated:
            return []
        how = {"default": "a draft default", "model": "chosen by the assistant"}
        names = " or ".join(name for name, _, _ in unstated)
        origins = {origin for _, _, origin in unstated}
        if len(origins) == 1:
            values = " under ".join(value for _, value, _ in unstated)
            origin = origins.pop()
            label = how[origin] if len(unstated) == 1 else {"default": "both draft defaults",
                                                            "model": "both chosen by the assistant"}[origin]
            line = f"Your question gave no {names}, so this uses {values} — {label}."
        else:
            values = " and ".join(f"{value} — {how[origin]} —" for _, value, origin in unstated).rstrip(" —")
            line = f"Your question gave no {names}, so this uses {values}."
        if period.origin != USER and plan.operation in HISTORICAL_OPERATIONS:
            line += f" Ask for the {DEFAULTS['baseline_period']} model reference period to compare."
        return [line]

    def _readable(self, text: str) -> str:
        """Replace metric ids with their labels and Python list syntax with plain text (CHG-0866)."""
        for slug in sorted(self.catalogue, key=len, reverse=True):
            text = text.replace(slug, self.catalogue[slug].label)
        return re.sub(r"\[([^\[\]]*)\]", lambda m: re.sub(r"['\"]", "", m.group(1)), text)

    def _metric_options(self, plan: ResolvedPlan) -> list[str]:
        """Readable metric choices: the proposed metric first, then its registered alternatives."""
        eligible = [e for e in self.catalogue.values()
                    if plan.operation != "model_agreement" or e.has_yearly_models]
        slugs: list[str] = []
        if plan.metric is not None:
            slugs.append(plan.metric.slug)
            for interp in INTERPRETATIONS:
                if interp.metric == plan.metric.slug:
                    slugs += list(interp.alternatives)
        slugs += [i.metric for i in INTERPRETATIONS]
        allowed = {e.slug for e in eligible}
        ordered = [s for s in dict.fromkeys(slugs) if s in allowed]
        labels = [self.catalogue[s].label + (" (proposed)" if plan.metric and s == plan.metric.slug else "")
                  for s in ordered]
        return labels[:4]

    def _clarify_text(self, plan: ResolvedPlan, question: str) -> tuple[str, list[str]]:
        """The clarification the user sees, built from its type (R2-P02)."""
        if plan.clarify_reason == "heat_drought":
            criteria = self._heat_drought_criteria(plan)
            scope = plan.state or "India"
            selection = f"{self._selection_value(plan, 'scenario')} for {plan.period}, ensemble {plan.statistic}"
            return (f"For {scope}, I can screen districts using {selection}. {criteria} "
                    "Use these criteria or give different minimums? The proposed cutoffs are planning choices.",
                    ["Use these criteria"])
        if plan.clarify_reason == "outdoor_rank":
            if "scope" in plan.missing:
                return "Should I rank outdoor heat across India or within a particular state?", []
            return "How many districts should I include in the outdoor-heat shortlist?", []
        if plan.clarify_reason == "rank_purpose":
            labels = [self.catalogue[slug].label for slug in
                      (SCREEN_HEAT_METRIC, "tasmin_tropical_nights_gt25", OUTDOOR_WORK_METRIC)
                      if slug in self.catalogue]
            scope = "across India" if plan.state is None else f"in {plan.state}"
            return (f"I can shortlist {plan.limit} districts {scope} using a published heat indicator. "
                    "I can't rank overall heat risk without exposure and vulnerability evidence. "
                    "Which heat condition should the shortlist prioritize?", labels)
        if plan.clarify_reason == "decision_shortlist":
            missing = plan.missing[0]
            if missing == "scope":
                return "Which state should I shortlist, or should I use all India?", []
            if missing == "level":
                return "Should I shortlist districts or blocks?", plan.clarify_options
            scope = f"in {plan.state}" if plan.state else "across India"
            opening = f"I can shortlist {plan.limit} {plan.admin_level}s {scope}."
            if missing == "cooling_design":
                return f"{opening} Which heat-rejection design should I screen for?", plan.clarify_options
            return (f"{opening} What decision will the shortlist inform?", plan.clarify_options)
        if plan.clarify_reason == "screening":
            return SCREENING_QUESTIONS[plan.missing[0]], plan.clarify_options
        if plan.clarify_reason == "model":
            text = self._readable(plan.clarify_question or "")
            options = [self._readable(o) for o in plan.clarify_options]
            if unsupported_claims(text) or any(unsupported_claims(o) for o in options):
                return "Could you say which district and which heat indicator you are asking about?", []
            return text, options
        parts: list[str] = []
        limit = OPERATION_LIMITS.get(plan.operation or "")
        options: list[str] = []
        if plan.clarify_reason == "ambiguous_place":
            parts.append("That name matches more than one district. Which do you mean?")
            options = list(plan.clarify_options)
        elif plan.clarify_reason == "several_places":
            parts += [limit or "", "Your question names more than one district. Which one should I use?"]
        elif plan.clarify_reason == "confirm_metric":
            if not RISK_QUESTION_RE.search(question):
                parts.append("More than one heat measure could answer this.")
            parts.append("Which heat measure should I use?")
            options = self._metric_options(plan)
        else:
            missing = plan.missing
            if "district" in missing:
                parts += [limit or "", "Which district should I use?"]
            elif "metric" in missing:
                parts.append("Which heat indicator should I use?")
                options = self._metric_options(plan)
        if options and plan.clarify_reason in ("confirm_metric", "missing") and RISK_QUESTION_RE.search(question):
            parts.insert(0, "I can't rank or compare overall heat risk: there is no approved heat-risk index. "
                            "I can use one heat measure instead.")
        return " ".join(p for p in parts if p), options

    def _missing_data(self, question: str) -> list[str]:
        """Name the data a declined question would need (CHG-0867)."""
        missing: list[str] = []
        count = temperature_count_capability(question, self.catalogue)
        if count is not None and not count[3]:
            unit, comparator, temperature, _ = count
            operator = {">": "above", "≥": "at or above", "<": "below", "≤": "at or below"}[comparator]
            variable = "minimum" if unit == "nights" else "maximum"
            missing.append(f"a count of {unit} {operator} {temperature:g} °C, which needs daily {variable} "
                           "temperatures or a published count with the same threshold and comparator.")
            alternatives = (["tasmin_tropical_nights_gt25"] if unit == "nights" else TEMPERATURE_METRICS)
            labels = [self.catalogue[slug].label for slug in alternatives if slug in self.catalogue]
            if labels:
                missing[-1] += (f" Available alternatives include {', '.join(labels)}. Each answers a different "
                                f"question, and none is a substitute for a {temperature:g} °C count.")
        named_thresholds = {float(x) for entry in self.catalogue.values()
                            for x in re.findall(r"\d+(?:\.\d+)?", entry.label)}
        offered = [self.catalogue[s].label for s in TEMPERATURE_METRICS if s in self.catalogue]
        for value in dict.fromkeys(float(v) for v in TEMP_THRESHOLD_RE.findall(question)):
            if value in named_thresholds or count is not None:
                continue
            text = (f"a count of days above {value:g} °C, which needs daily maximum temperatures; "
                    "they are not published here.")
            if offered:
                text += (f" The closest published measures are {', '.join(offered)}. Each answers a different "
                         f"question, and none is a substitute for a {value:g} °C count.")
            missing.append(text)
        missing += [need for pattern, need in MISSING_DATA if pattern.search(question)]
        return missing

    def _decline_reason(self, plan: ResolvedPlan) -> str:
        """Code-written reason by category; a model reason only for 'other', and only if it passes the checks."""
        if plan.unsupported_category in DECLINE_REASONS:
            return DECLINE_REASONS[plan.unsupported_category]
        reason = self._readable(plan.unsupported_reason or "").strip().rstrip(". ")
        if not reason or unsupported_claims(reason):
            return GENERIC_DECLINE
        return f"This is outside what I can answer from the published data: {reason}."

    def _decline(self, question: str, plan: ResolvedPlan, trace: list, started: float) -> Answer:
        """Decline an unsupported request, naming what is missing or attaching the hazard data (CHG-0867/0868/0872)."""
        text = self._decline_reason(plan)
        advice = plan.unsupported_category == "advice" or bool(ADVICE_RE.search(question))
        if advice and len(plan.places) == 1:
            place = plan.places[0]
            evidence = ResolvedPlan(kind="analysis", operation="profile", places=[place], scenario=plan.scenario,
                                    period=plan.period, statistic=plan.statistic, origins=dict(plan.origins),
                                    defaults_used=list(plan.defaults_used))
            t0 = time.perf_counter()
            result = self._execute(evidence)
            trace.append({"step": "execute", "operation": "profile (advice decline)",
                          "seconds": round(time.perf_counter() - t0, 2), "rows": len(result.rows)})
            if result.rows:
                text += (f"\n\nThe table below shows what the published data says about heat in {place.label}, for "
                         f"{plan.period} under {SCENARIO_LABELS.get(plan.scenario, plan.scenario)}. It describes heat "
                         "hazard only: projections alone cannot show how many people may die from heat, or which "
                         "interventions would work.")
                return Answer("unsupported", text,
                              table={"title": result.title, "columns": result.columns, "rows": result.rows},
                              plan=plan, notes=self._disclosures(evidence, result, question), trace=trace,
                              seconds=time.perf_counter() - started)
        missing = self._missing_data(question)
        if missing:
            text += "\n\nWhat would be needed:" + "".join(f"\n- {item}" for item in missing)
        text += ("\n\nWith heat indicators I can rank districts, profile a district, compare periods or scenarios, "
                 "find when a heat threshold is reached, or check whether climate models agree for one district.")
        return Answer("unsupported", text, plan=plan, trace=trace, seconds=time.perf_counter() - started)

    def _source_answer(self, question: str, started: float, previous: Optional[ResolvedPlan] = None) -> Optional[Answer]:
        if previous and previous.analysis_method and evidence.is_result_method_followup(question):
            notes = [f"Data: {previous.analysis_source}."] if previous.analysis_source else []
            return Answer("analysis", previous.analysis_method, notes=notes, seconds=time.perf_counter() - started,
                          trace=[{"step": "reviewed_sources", "topic": "previous_result_method", "seconds": 0.0}])
        entries = {**self.catalogue, **{entry.slug: entry for entry in self.brief_metrics.values() if entry}}
        method = None
        if evidence.is_method_question(question):
            entries.update(self._shortlist_catalogue("district"))
            method = evidence.indicator_method(question, entries,
                                               bundle_manifest=self.reader.bundle_root / "bundle_manifest.json")
        if method is not None:
            text, citations = method
            elapsed = time.perf_counter() - started
            return Answer("analysis", text, notes=citations, seconds=elapsed,
                          trace=[{"step": "reviewed_sources", "topic": "indicator_method", "seconds": elapsed}])
        if not (ADVICE_RE.search(question) and evidence.DISTRICT_HEAT_PLANNING.search(question)
                and evidence.PUBLIC_AUTHORITY.search(question)):
            return None
        groups = places_named_in(question, self.places)
        if len(groups) != 1 or len(groups[0]) != 1:
            return None
        place = groups[0][0]
        plan, _ = validate_plan({"kind": "analysis", "operation": "profile", "places": [place.label]},
                                self.catalogue, self.places, question=question)
        text = evidence.district_heat_guidance(place.label, place.state)
        t0 = time.perf_counter()
        trace = [{"step": "reviewed_sources", "topic": "district_heat_health", "seconds": round(t0 - started, 2)}]
        if plan is None:
            return Answer("analysis", text + "\n\nThe requested projection selection is unavailable.",
                          trace=trace, seconds=time.perf_counter() - started)
        result = self._execute(plan)
        trace.append({"step": "execute", "operation": "profile", "rows": len(result.rows),
                      "seconds": round(time.perf_counter() - t0, 2)})
        profile = self._profile_finding(plan, result)
        table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
        return Answer("analysis", f"{text}\n\n{profile}", table=table, plan=plan, coverage=result.coverage,
                      notes=self._disclosures(plan, result, question), seconds=time.perf_counter() - started,
                      trace=trace)

    # ----- explanation and its checks ------------------------------------------------------
    def _allowed_numbers(self, plan: ResolvedPlan, result: ops.OperationResult) -> list[float]:
        allowed = result.numbers()
        allowed += [float(plan.limit)] + ([plan.threshold] if plan.threshold is not None else [])
        for period in (plan.period, plan.compare_period or "", DEFAULTS["baseline_period"]):
            allowed += [float(x) for x in re.findall(r"\d{4}", period)]
        allowed += [2.0, 4.5, 5.0, 8.5, 245.0, 585.0, 10.0, ops.HISTORICAL_LAST_YEAR]
        # Thresholds that are part of metric names ("TX >= 35 C", "Twb >= 28 C") may be quoted.
        labels = [plan.metric.label] if plan.metric else [e.label for e in self.catalogue.values()]
        for label in labels:
            allowed += [float(x) for x in re.findall(r"\d+(?:\.\d+)?", label)]
        return allowed

    @staticmethod
    def _unverified(text: str, allowed: list[float]) -> list[str]:
        bad: list[str] = []
        for token in NUMBER_RE.findall(text):
            value = float(token.replace(",", ""))
            if abs(value) <= 3 and value == int(value):
                continue  # list markers and small counts in prose
            # Magnitudes count: "194.6 fewer" correctly states a difference of -194.6 (CHG-0861).
            if not any(abs(abs(value) - abs(a)) <= 0.051 or round(abs(a)) == abs(value) for a in allowed):
                bad.append(token)
        return bad

    @staticmethod
    def _wording_problems(text: str) -> list[str]:
        """Wording the answer may not use, whatever the model was told (CHG-0864, CHG-0869, R2-P03)."""
        problems: list[str] = []
        if unsupported_claims(text):
            problems.append("Do not describe the values as risk or vulnerability: the data measures a heat hazard. "
                            "Name the metric instead, and do not confirm or deny any claim about risk.")
        if re.search(r"\b(?:was|were|have been|has been)\s+(?:observed|measured|recorded)\b|"
                     r"\b(?:recorded|observed|measured)\s+(?:\d[\d.,]*|temperature|rainfall|heat|weather|conditions|"
                     r"data|records?|days?|nights?)\b|\b(?:observations?|station records?) (?:show|report|indicate)\b",
                     text, re.I):
            problems.append("Refer to historical model simulations or future projections. The computed values "
                            "come from climate models and must not be described as observations.")
        return problems

    @staticmethod
    def _code_summary(result: ops.OperationResult) -> str:
        """A finding written by code from the result, used when the explanation fails its checks."""
        key = result.facts.get("key_finding")
        if key:
            return str(key)
        items: list[str] = []
        for row in result.rows[:10]:
            if result.operation == "rank":
                items.append(f"{row['rank']}. {row['district']}, {row['state']} ({row['value']:g})")
            elif result.operation == "profile":
                items.append(f"{row['metric']}: {row['baseline']} to {row['future']} {row['units']}")
            else:
                items.append(", ".join(f"{c} {row[c]}" for c in result.columns if row.get(c) is not None))
        return f"{result.title}: " + "; ".join(items) + "."

    def _explain(self, question: str, plan: ResolvedPlan, result: ops.OperationResult,
                 trace: list) -> tuple[str, list[str], list[str]]:
        payload = {"plan": plan.summary(), "scenario_label": SCENARIO_LABELS.get(plan.scenario, plan.scenario),
                   "title": result.title, "columns": result.columns,
                   "rows": result.rows, "facts": result.facts, "notes": result.notes}
        key = result.facts.get("key_finding")
        user = (f"Question: {question}\n\nResult data:\n{json.dumps(payload, default=str)}\n\n"
                + (f"Key finding computed by code (state it first, in your own words): {key}\n\n" if key else "")
                + "Write the answer now in plain sentences (not JSON).")
        messages = [{"role": "system", "content": self._EXPLAIN_PROMPT}, {"role": "user", "content": user}]
        allowed = self._allowed_numbers(plan, result)
        bad: list[str] = []
        problems: list[str] = []
        text = ""
        for attempt in (1, 2):
            reply = self.model.chat(messages)
            text = reply.text.strip()
            looks_like_data = text.startswith("{") or text.startswith("[")
            field_names = sorted(k for k in result.facts if "_" in k and k in text)
            bad = self._unverified(text, allowed)
            wording = self._wording_problems(text)
            problems = []
            if looks_like_data:
                problems.append("Write the answer as plain sentences for a planner, not JSON.")
            if bad:
                problems.append(f"These numbers are not in the result: {bad}. Use only numbers from the result.")
            if field_names:
                problems.append(f"Replace data field names {field_names} with plain words.")
            problems += wording
            problems += analysis_claim_errors(text, result)
            trace.append({"step": "explain", "attempt": attempt, **reply.trace_metrics(), "unverified": bad,
                          "not_prose": looks_like_data, "field_names": field_names, "wording": wording,
                          "problems": problems})
            if not problems:
                break
            messages += [{"role": "assistant", "content": text}, {"role": "user", "content": " ".join(problems)}]
        if problems:
            # Do not publish prose that failed its checks twice; state what code computed (R2-P03).
            text = self._code_summary(result)
        return text, bad, problems

    @staticmethod
    def _modeled_source(plan: ResolvedPlan) -> str:
        """Label the climate experiment represented by the calculated values."""
        if plan.scenario == "historical":
            if plan.compare_scenario and plan.compare_scenario != "historical":
                return ("Historical climate-model simulations and future climate-model projections under "
                        f"{SCENARIO_LABELS.get(plan.compare_scenario, plan.compare_scenario)}")
            return "Historical climate-model simulations"
        projection = f"future climate-model projections under {SCENARIO_LABELS.get(plan.scenario, plan.scenario)}"
        if (plan.compare_scenario == "historical" or plan.operation in
                {"profile", "district_brief", "model_agreement", "spatial_agreement", "threshold_crossing"}):
            return f"Historical climate-model simulations and {projection}"
        if plan.compare_scenario and plan.compare_scenario != plan.scenario:
            projection += f" and {SCENARIO_LABELS.get(plan.compare_scenario, plan.compare_scenario)}"
        return projection[0].upper() + projection[1:]

    def _audit(self, answer: Answer) -> Answer:
        """Last check over every public field (R2-P03): no risk or vulnerability claims survive."""
        removed = [n for n in answer.notes if unsupported_claims(n)]
        if removed:
            answer.notes = [n for n in answer.notes if n not in removed]
        claims = unsupported_claims(answer.text)
        if claims:
            answer.text = GENERIC_DECLINE if answer.kind == "unsupported" else (
                "The written answer did not pass the checks; see the table below.")
        if removed or claims:
            answer.trace.append({"step": "audit", "removed_notes": removed, "text_claims": claims, "seconds": 0.0})
        if answer.kind == "analysis" and answer.plan and answer.table:
            plan = answer.plan
            source = plan.analysis_source or self._modeled_source(plan)
            plan.analysis_source = source
            answer.table["source"] = source
            if not plan.daily_query:
                answer.notes.append(f"Climate data: {source}.")
        return answer

    @staticmethod
    def _chosen_option(reply: str, pending: Pending) -> str:
        """Turn a numbered reply ("2", "option 2") into the option it chose (R2-P02)."""
        match = re.fullmatch(r"\s*(?:option\s*)?(\d+)\s*\.?\s*", reply, re.IGNORECASE)
        options = pending.plan.clarify_options
        if match and 1 <= int(match.group(1)) <= len(options):
            return options[int(match.group(1)) - 1].replace(" (proposed)", "")
        return reply

    def _outdoor_rank_finding(
        self, plan: ResolvedPlan, result: ops.OperationResult, previous: Optional[ResolvedPlan],
    ) -> str:
        """Describe the revised ranking and, when comparable, its change in membership."""
        scope = plan.state or "India"
        coverage = result.coverage
        text = (f"The shortlist for {scope} ranks modeled days per year with outdoor WBGT at or above 30°C. "
                f"{coverage['units_with_values']} of {coverage['units_total']} published districts had values.")
        if not result.rows:
            return text + " The shortlist is empty."
        top = result.rows[0]
        if len(result.rows) == 1 or result.rows[1]["rank"] > 1:
            text += f" {top['district']} ({top['state']}) leads at {top['value']:g} days per year."
        else:
            leaders = sum(row["rank"] == 1 for row in result.rows)
            text += f" {leaders} districts share first place at {top['value']:g} days per year."
        if (previous and previous.kind == "analysis" and previous.operation == "rank" and previous.metric
                and previous.metric != plan.metric and not previous.rank_filter
                and (previous.state, previous.limit, previous.scenario, previous.period, previous.statistic)
                == (plan.state, plan.limit, plan.scenario, plan.period, plan.statistic)):
            text += f" The measure changed from {previous.metric.label} to outdoor WBGT."
            try:
                old = self._execute(previous)
            except (KeyError, ValueError, FileNotFoundError):
                return text
            old_places = {(row["state"], row["district"]) for row in old.rows}
            retained = sum((row["state"], row["district"]) in old_places for row in result.rows)
            text += f" {retained} of the {len(old.rows)} districts in the previous shortlist remain."
        return text

    @staticmethod
    def _heat_drought_criteria(plan: ResolvedPlan) -> str:
        heat = plan.heat_drought.heat or PROPOSED_HEAT_MINIMUM
        drought = plan.heat_drought.drought or PROPOSED_DROUGHT_MINIMUM
        return (f"Heat criterion {heat.symbol}{heat.value:g} days/year with Tmax ≥35°C. "
                f"Drought criterion {drought.symbol}{drought.value:g} months/year with SPI-3 below −1.")

    def _heat_drought_finding(self, plan: ResolvedPlan, result: ops.OperationResult) -> str:
        scope = plan.state or "India"
        coverage = result.coverage
        matches = result.facts["qualifying"]
        finding = f"**{len(matches)} districts in {scope} meet both criteria.**"
        if not coverage["units_with_both"]:
            finding = f"**No district in {scope} could be evaluated against both criteria.**"
        if 0 < len(matches) <= 5:
            finding += " " + ", ".join(matches) + "."
        finding += (f" Both indicators were available for {coverage['units_with_both']} of "
                    f"{coverage['units_total']} districts. {coverage['units_missing']} were unevaluable.")
        notes = [finding, self._heat_drought_criteria(plan)]
        if plan.heat_drought.provisional:
            defaults = " and ".join(plan.heat_drought.provisional)
            notes.append(f"The {defaults} cutoff{'s are' if len(plan.heat_drought.provisional) > 1 else ' is'} "
                         "provisional for planning. You can supply different minimums.")
        for name, step, lower, higher in result.facts.get("sensitivity", []):
            unit = "days/year" if name == "heat" else "months/year"
            notes.append(f"Changing only the {name} cutoff by {step:g} {unit} gives {lower} matches at the lower "
                         f"cutoff and {higher} at the higher cutoff.")

        nearest = [f"{row['district']} ({row['state']}) at {row['value']:.6g} for {row['indicator']}"
                   for row in result.facts["near_cutoff"] if row["meets_cutoff"] == bool(matches)]
        if nearest:
            notes.append("Closest to each cutoff while meeting the other criterion: " + "; ".join(nearest) + ".")
        if "previous_qualifying" in result.facts:
            old_count = result.facts["previous_qualifying"]
            change = (f"The shortlist changed from {old_count} to {len(matches)} districts."
                      if old_count != len(matches) else f"The shortlist still has {len(matches)} districts.")
            for status, verb in (("Entered", "entered"), ("Left", "left")):
                group = [f"{row['district']} ({row['state']})" for row in result.rows
                         if row["Shortlist change"] == status]
                if group:
                    labels = ", ".join(group) if len(group) <= 5 else f"{len(group)} districts"
                    change += f" {labels} {verb}."
            notes.insert(1, change)
        notes.append("This screen compares annual district conditions over the selected window. "
                     "Testing whether the hazards occur in the same months requires time-aligned data.")
        return "\n\n".join(notes)

    def _profile_finding(self, plan: ResolvedPlan, result: ops.OperationResult) -> str:
        """Summarize coverage and distinct heat conditions using the computed profile."""
        place = plan.places[0].label
        count = result.coverage["metrics_compared"]
        requested = result.coverage["metrics_requested"]
        if count == 0:
            return f"No published heat indicators for {place} had values in both selected periods."
        directions = (("increased", result.facts["increasing"]), ("decreased", result.facts["decreasing"]),
                      ("were unchanged at the displayed precision", result.facts["unchanged"]))
        changes = ", ".join(f"{number} {direction}" for direction, number in directions if number)
        scenario = self._selection_value(plan, "scenario")
        headline = (f"For {place}, {count} of {requested} published heat indicators had values in both periods. "
                    f"The comparison uses the {DEFAULTS['baseline_period']} model reference and {plan.period} "
                    f"projections under {scenario} with the ensemble {plan.statistic}. "
                    f"Of the indicators with both values, {changes}.")
        findings = [f"- **{row['metric']}** from {row['baseline']:g} to {row['future']:g} {row['units']}."
                    for row in result.facts["highlights"]]
        return "\n\n".join([headline, "\n".join(findings)]) if findings else headline

    def _district_brief_finding(self, plan: ResolvedPlan, result: ops.OperationResult) -> str:
        scenario = self._selection_value(plan, "scenario")
        heading = (f"**Climate hazard brief for {plan.places[0].label}**\n\n"
                   f"Comparing the {DEFAULTS['baseline_period']} model reference with {plan.period} under "
                   f"{scenario}, ensemble {plan.statistic}. "
                   f"{result.coverage['hazards_compared']} of {result.coverage['hazards_requested']} hazard groups "
                   "had values in both periods.")
        findings = []
        for family, row in result.facts["groups"].items():
            if row and row["change"] is not None:
                units = {"days": "days/year", "months": "months/year"}.get(row["units"], row["units"])
                findings.append(f"- **{family}** · {row['metric']} from {row['baseline']:g} to {row['future']:g} {units}.")
            else:
                findings.append(f"- **{family}** · Paired values are unavailable for this selection.")
        return heading + "\n\n" + "\n".join(findings)

    def _analysis_headline(self, plan: ResolvedPlan, result: ops.OperationResult) -> str:
        """Produce a concise finding for the common operations, directly from computed results."""
        if plan.operation == "rank":
            top = result.rows[0]
            tied = [row for row in result.rows if row["rank"] == top["rank"]]
            units = "days/year" if plan.metric.units == "days" else plan.metric.units
            scope = plan.state or "India"
            selection = f"{self._selection_value(plan, 'scenario')} for {plan.period}, ensemble {plan.statistic}"
            names = ", ".join(f"{row['district']} ({row['state']})" for row in tied[:3])
            lead = f"{names} leads" if len(tied) == 1 else f"{len(tied)} districts tie for first, including {names},"
            return (f"{lead} at {top['value']:g} {units} on {plan.metric.label} in {scope} under {selection}. "
                    f"{result.coverage['units_with_values']} of {result.coverage['units_total']} districts had values.")
        if plan.operation == "threshold_crossing":
            place = plan.places[0].label
            return (f"{result.facts['key_finding']} This uses {plan.metric.label} for {place} under "
                    f"{self._selection_value(plan, 'scenario')}.")
        if plan.operation in ("compare", "compare_places"):
            return result.facts.get("key_finding", "There are too few published values to compare the requested districts.")
        return ""

    def _shortlist_finding(self, plan: ResolvedPlan, result: ops.OperationResult) -> str:
        purpose = SHORTLIST_PURPOSES[plan.shortlist_purpose]
        scope, level = plan.state or "India", plan.admin_level
        coverage = result.coverage
        coverage_text = f"{coverage['units_with_values']} of {coverage['units_total']} published {level}s had values."
        selection = (f"{self._selection_value(plan, 'scenario')} for {plan.period}, "
                     f"{result.facts['ranking_statistic']}")
        headline = (f"The shortlist for {scope} supports **{purpose.label.lower()}**. "
                    f"It ranks {level}s by {plan.metric.label}, {'highest' if purpose.highest_first else 'lowest'} "
                    f"first, using {selection}.")
        if plan.shortlist_purpose == DAYTIME_HEAT_SCREEN:
            defaulted = [name for name in plan.defaults_used if name != "statistic" or (
                "models_in_rank" not in coverage and plan.computed_statistic == plan.statistic)]
            defaults = f" (draft defaults for {', '.join(defaulted)})" if defaulted else ""
            headline = (f"**Provisional daytime heat screening for {scope}**\n\n"
                        f"The shortlist ranks {level}s by days with Tmax ≥35°C, highest first, "
                        f"using {selection}{defaults}.")
        findings = []
        if result.rows:
            first = result.rows[0]
            leaders = [row for row in result.rows if row["rank"] == 1]
            name = f"{first['district']} ({first['state']})"
            if level == "block":
                name = f"{first['block']} ({first['district']}, {first['state']})"
            lead = f"**{name}** leads" if len(leaders) == 1 else f"**{len(leaders)} {level}s tie for first**"
            findings.append(f"{lead} at {first['value']:g} {self._shortlist_units(plan.metric)}. {coverage_text}")
            if "models_in_rank" in coverage:
                findings.append(f"The leading value has a model range of {first['Model minimum']:g}–"
                                f"{first['Model maximum']:g} {self._shortlist_units(plan.metric)} "
                                f"across {coverage['models_in_rank']} models.")
        else:
            findings.append(f"No {level} could be ranked for this selection. {coverage_text}")
        stability = coverage.get("shortlist_stability", {})
        if "variable_membership" in stability:
            n = stability["variable_membership"]
            change = (f"{n} {level}s enter or leave the shortlist across models." if n
                      else "Shortlist membership is the same across these models.")
            findings.append(f"{change} The cutoff check uses {stability['models']} models and "
                            f"{stability['units_comparable']} of {stability['units_ranked']} rankable {level}s "
                            "with complete annual series in those models.")
        elif stability:
            findings.append("There were too few models or comparable places for a model-by-model cutoff check.")
        return "\n\n".join([headline, *findings, purpose.rationale, purpose.next_evidence])

    def _spatial_agreement_finding(self, plan: ResolvedPlan, result: ops.OperationResult) -> str:
        scope = plan.state or "India"
        coverage = result.coverage
        supported = coverage["models_used"]
        if "all_models_all_indicators" in result.facts:
            shared = result.facts["all_models_all_indicators"]
            conclusion = (f"{len(shared)} districts appeared in every model's shortlist for every indicator."
                          if shared else "No district appeared in every model's shortlist across all the indicators.")
            if 0 < len(shared) <= 5:
                conclusion += " " + ", ".join(shared) + "."
            return (f"For {scope}, I compared adverse changes across {len(result.rows)} published hazard indicators "
                    f"using {supported} common models and {coverage['units_comparable']} of {coverage['units_total']} "
                    f"districts with complete coverage. {conclusion}\n\n"
                    f"Each model selects up to {plan.limit} districts per indicator, plus cutoff ties. "
                    f"The comparison uses {plan.period} under {self._selection_value(plan, 'scenario')} "
                    f"against the {DEFAULTS['baseline_period']} model reference.")
        metric = plan.metric.label
        direction = "increases" if plan.metric.higher_is_worse else "decreases"
        heading = (f"Across {scope}, I compared where models project the largest {direction} in **{metric}**. "
                   f"This uses {plan.period} under {self._selection_value(plan, 'scenario')} against the "
                   f"{DEFAULTS['baseline_period']} model reference.")
        coverage_text = (f"{supported} of {coverage['models_published']} published models had at least one complete "
                         f"district pair. {coverage['units_comparable']} of {coverage['units_total']} districts had "
                         "complete annual values in both windows for every model used.")
        if result.facts.get("status") == "insufficient":
            finding = "Agreement needs at least two models and two districts with comparable data."
        elif not result.rows:
            finding = f"No comparable district had a qualifying change in the indicated direction at the reported precision."
        else:
            lead = result.rows[0]
            finding = (f"**{lead['district']} ({lead['state']})** appeared in {lead['models in shortlist']} of "
                       f"{supported} model shortlists. Across the ensemble, {result.facts['ever_selected']} distinct "
                       f"districts appeared at least once and {result.facts['always_selected']} appeared in every shortlist.")
        return "\n\n".join([heading, finding, coverage_text,
                            f"Each model selects up to {plan.limit} districts plus ties at the cutoff. "
                            "The results describe one heat indicator."])

    def _daily_answer(self, question: str, started: float) -> Optional[Answer]:
        if observed_climate_request(question):
            text = ("That question requires an observed climate record. Ask IRT uses "
                    "historical model simulations and future model projections.")
            groups = places_named_in(question, self.places)
            if len(groups) == 1 and len(groups[0]) == 1 and re.search(r"\b(?:rain\w*|precipitation)\b", question, re.I):
                place = groups[0][0]
                product = next((p for p in self.daily.products if p.variable == "pr" and p.scenario
                                and p.source_kind == "projection" and place.key in p.unit_keys), None)
                if product:
                    text += (f" I can compare year-to-year variability in the modeled rainfall for {place.district} "
                             f"from {min(product.years)} to {max(product.years)} as a separate analysis.")
            return Answer("unsupported", text,
                          plan=ResolvedPlan("unsupported", unsupported_category="observed_records"),
                          trace=[{"step": "check_data_capability", "reason": "observed_records", "seconds": 0.0}],
                          seconds=time.perf_counter() - started)
        if not self.daily.products:
            return None
        published_count = temperature_count_capability(question, self.catalogue)
        if published_count and published_count[3] and not re.search(
            r"\b(?:observ\w*|historical record|district[- ](?:area )?(?:mean|average)|area[- ](?:weighted|average)|"
            r"daily series|spells?|consecutive|monsoon)\b", question, re.IGNORECASE,
        ):
            return None
        try:
            resolved = resolve_daily_query(question, self.daily, self.places)
            if resolved is None:
                return None
            query, product, place = resolved
            trace = [{"step": "resolve_daily_climate", "seconds": round(time.perf_counter() - started, 2)}]
            t0 = time.perf_counter()
            result = execute_daily_query(self.daily, product, place, query)
        except DailyRequestError as exc:
            details = self._missing_data(question) if str(exc).startswith("The pilot has no daily modeled") else []
            text = "\n\n".join([f"{exc}.", *details])
            return Answer("unsupported", text, seconds=time.perf_counter() - started)
        except (OSError, ValueError) as exc:
            return Answer("error", f"The published daily climate series could not be analysed: {exc}",
                          seconds=time.perf_counter() - started)
        trace.append({"step": "execute", "operation": "daily_climate", "seconds": round(time.perf_counter() - t0, 2),
                      "rows": len(result.rows)})
        plan = ResolvedPlan("analysis", operation="daily_climate", places=[place], daily_query=query,
                            scenario=query.scenario, period=f"{query.first_year}-{query.last_year}",
                            analysis_method=result.method, analysis_source=result.facts["source_label"])
        text = "\n\n".join(part for part in (result.facts["key_finding"], result.facts["scope"],
                                              result.facts["conditions"], result.facts["coverage_text"]) if part)
        table = {"title": result.title, "columns": result.columns, "rows": result.rows}
        chart = {"title": f"Annual {query.statistic} ({result.facts['units']}) · {result.facts['source_label']}",
                 "source": result.facts["source_label"], "rows": result.facts["annual_rows"]}
        return self._audit(Answer("analysis", text, table=table, chart=chart, plan=plan, trace=trace,
                                  coverage=result.coverage, notes=[*result.notes, f"Method: {result.method}"],
                                  seconds=time.perf_counter() - started))

    # ----- public --------------------------------------------------------------------------
    def _bed_shortfall_answer(self, question: str, started: float) -> Optional[Answer]:
        try:
            request = resolve_bed_shortfall(question, self.places)
        except ValueError as exc:
            return Answer("error", str(exc), seconds=time.perf_counter() - started)
        if request is None:
            return None
        if not self.bed_forecast.is_file():
            return Answer("unsupported", "Ranking expected hospital bed shortfalls requires a published forecast "
                          "of daily occupied beds, staffed capacity and reporting catchments. The climate bundle "
                          "has hazard indicators for a separate hospital-preparedness screen.",
                          seconds=time.perf_counter() - started)
        places = [place for place in self.places if request.state is None or place.state == request.state]
        keys = {place.key for place in places}
        try:
            data = read_bed_shortfalls(self.bed_forecast, district_keys=keys, window=request.window)
            if request.scenario and alias(request.scenario).replace(" ", "") != alias(data.scenario).replace(" ", ""):
                raise ValueError(f"The published bed forecast uses {data.scenario}")
        except (ValueError, OSError, TypeError, KeyError) as exc:
            return Answer("error", f"The hospital forecast could not be used. {exc}",
                          seconds=time.perf_counter() - started)
        frame = pd.DataFrame([(p.key, p.state, p.district) for p in places],
                             columns=["district_key", "state", "district"])
        frame = frame.merge(data.indicators, on="district_key", how="left", validate="one_to_one")
        scope = request.state or "India"
        result = ops.rank(frame, "peak_beds", limit=request.limit, higher_is_worse=True,
                          label="projected peak bed shortfall", units="beds", scope_label=f"districts in {scope}",
                          details={"unmet_bed_days": "unmet bed-days"})
        coverage = result.coverage
        text = (f"**Projected hospital bed shortfall in {scope}**\n\nRanked by the highest daily shortfall "
                f"from {data.start} to {data.end} under {data.scenario}. "
                f"{coverage['units_with_values']} of {coverage['units_total']} districts had complete catchment coverage. "
                f"{coverage['units_missing']} districts were unevaluable.")
        table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
        if table:
            table["columns"] = ["peak unmet beds" if column == "value" else column for column in result.columns]
            for row in table["rows"]:
                row["peak unmet beds"] = row.pop("value")
        notes = [f"Source as of {data.as_of} — {data.source}.",
                 f"Upstream forecast method — {data.method}.",
                 "Daily district shortfall sums positive differences between expected occupied beds and staffed beds "
                 "across reported catchments. The rank uses the daily peak at one decimal place, with ties included. "
                 "The supporting total is in bed-days.",
                 *result.notes]
        return self._audit(Answer("analysis", text, table=table, notes=notes, coverage=coverage,
                                  seconds=time.perf_counter() - started))

    def ask(self, question: str, previous: Optional[ResolvedPlan] = None,
            pending: Optional[Pending] = None) -> Answer:
        """Answer one question.

        Args:
            question: The user's message.
            previous: The last analysis or resumable declined ranking, for follow-up questions.
            pending: The clarification this message answers, from ``Answer.pending``.
        """
        started = time.perf_counter()
        trace: list[dict[str, Any]] = []
        if pending is not None:
            new_question = fresh_question(question, pending.plan.operation, self.places)
            if new_question is None:
                question = self._chosen_option(question, pending)
            else:
                question, pending, previous = new_question, None, None
        original = pending.question if pending else question
        context = f"{pending.question}\n{question}" if pending else question
        base = pending.plan if pending else previous
        bed_shortfall = self._bed_shortfall_answer(question, started)
        if bed_shortfall is not None:
            return bed_shortfall
        daily = self._daily_answer(question, started)
        if daily is not None:
            return daily
        sourced = self._source_answer(question, started, base)
        if sourced is not None:
            return self._audit(sourced)
        if base and base.daily_query is not None:
            base = None
        if base and base.kind == "unsupported" and not is_rank_followup(question, base):
            base = None
        try:
            joint_plan = resolve_heat_drought(question, base, self.catalogue, self.drought_metric, self.places)
            if joint_plan is None and base and base.heat_drought:
                base, pending, original, context = None, None, question, question
            decision_plan = resolve_decision_shortlist(
                question, base, self._shortlist_catalogue, self.places,
                resuming=bool(pending and base.clarify_reason == "decision_shortlist"),
            ) if pending is None or base.clarify_reason == "decision_shortlist" else None
            outdoor_plan = None if base and base.shortlist_purpose else resolve_outdoor_rank(
                question, base, self.catalogue, self.places,
                pending_rank=bool(pending and pending.plan.operation == "rank"),
            )
            filter_plan = resolve_rank_filter(
                question, base, self.catalogue, resume=bool(pending and base.clarify_reason == "rank_filter"),
            )
            other_hazards = tuple(entry for family, entry in self.brief_metrics.items()
                                  if family != "Heat" and entry and entry.has_yearly_models)
            spatial_plan = resolve_spatial_agreement(question, self.catalogue, self.places,
                                                     other_hazards=other_hazards) if pending is None else None
            risk_plan = None
            if joint_plan is not None:
                plan, errors = joint_plan
                trace.append({"step": "resolve_heat_drought", "seconds": round(time.perf_counter() - started, 2)})
            elif spatial_plan is not None:
                plan, errors = spatial_plan
                trace.append({"step": "resolve_spatial_agreement", "seconds": round(time.perf_counter() - started, 2)})
            elif decision_plan is not None:
                plan, errors = decision_plan
                trace.append({"step": "resolve_decision_shortlist", "seconds": round(time.perf_counter() - started, 2)})
            elif outdoor_plan is not None:
                plan, errors = outdoor_plan
                trace.append({"step": "resolve_outdoor_rank", "seconds": round(time.perf_counter() - started, 2)})
            elif pending and pending.plan.operation == "screen_places":
                plan, errors = validate_plan(
                    {"kind": "analysis", "operation": "screen_places"}, self.catalogue, self.places,
                    question=context, base=base, pending_operation="screen_places", reply=question,
                )
            elif filter_plan is None:
                risk_plan = resolve_heat_risk(
                    question, base, self.catalogue, self.places,
                    resuming=bool(pending and base.clarify_reason in ("rank_purpose", "decision_shortlist")
                                  and base.admin_level == "district"),
                )
                if risk_plan is not None:
                    plan, errors = risk_plan
                    trace.append({"step": "resolve_heat_risk", "seconds": round(time.perf_counter() - started, 2)})
                else:
                    plan, errors = self._resolve(question, context, base, pending, trace)
            else:
                plan, errors = filter_plan
        except ModelError as exc:
            return Answer("error", f"The model could not be reached: {exc}", trace=trace,
                          seconds=time.perf_counter() - started)
        if plan is None:
            return Answer("error", self._readable("I could not turn this into a supported analysis: " + "; ".join(errors)),
                          trace=trace, seconds=time.perf_counter() - started)
        if plan.kind == "clarify":
            if plan.clarify_reason == "rank_filter":
                asked = ("What tropical-night condition should I apply to this ranking? For example, "
                         "“more than 90 nights a year above 25°C”. I’ll keep the ranking and climate selections.")
                options = []
            else:
                asked, options = self._clarify_text(plan, context)
            plan.clarify_question = asked
            plan.clarify_options = options
            text = asked + "".join(f"\n  {n}. {o}" for n, o in enumerate(options, 1))
            return self._audit(Answer("clarify", text, plan=plan, trace=trace, seconds=time.perf_counter() - started,
                                      pending=Pending(original, plan, text)))
        if plan.kind == "unsupported":
            return self._audit(self._decline(context, plan, trace, started))

        if (plan.operation == "profile" and (self.brief_metrics["Heavy rainfall"] or self.drought_metric)
                and DISTRICT_BRIEF_RE.search(context) and not HEAT_ONLY_RE.search(context)):
            plan.operation = "district_brief"
        lead = (self._unstated_selection_lines(plan) if plan.shortlist_purpose or
                plan.operation in ("screen_heat_drought", "spatial_agreement")
                else self._lead(context, plan))
        t0 = time.perf_counter()
        try:
            result = self._execute(plan, previous=base)
        except (KeyError, ValueError, FileNotFoundError) as exc:
            if plan.shortlist_purpose:
                return Answer("error", f"I could not build the decision shortlist: {exc}",
                              plan=plan, trace=trace, seconds=time.perf_counter() - started)
            if plan.operation == "screen_heat_drought":
                return Answer("error", f"I could not screen the districts for heat and drought: {exc}",
                              plan=plan, trace=trace, seconds=time.perf_counter() - started)
            if plan.operation == "spatial_agreement":
                return Answer("error", f"I could not compare the models' district shortlists: {exc}",
                              plan=plan, trace=trace, seconds=time.perf_counter() - started)
            if not plan.rank_filter and plan.operation != "screen_places" and outdoor_plan is None:
                raise
            action = ("apply the district filter" if plan.rank_filter else "screen the named districts"
                      if plan.operation == "screen_places" else "rank the districts by outdoor WBGT")
            return Answer("error", f"I could not {action}: {exc}", plan=plan, trace=trace,
                          seconds=time.perf_counter() - started)
        trace.append({"step": "execute", "operation": plan.operation, "seconds": round(time.perf_counter() - t0, 2),
                      "rows": len(result.rows)})
        plan.analysis_method = result.method
        if plan.shortlist_purpose:
            finding = self._shortlist_finding(plan, result)
            text = finding if plan.shortlist_purpose == DAYTIME_HEAT_SCREEN else "\n\n".join([finding, *lead])
            table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
            return self._audit(Answer("analysis", text, table=table, plan=plan, coverage=result.coverage,
                                      notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started))
        if plan.operation == "spatial_agreement":
            text = "\n\n".join([self._spatial_agreement_finding(plan, result), *lead])
            table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
            return self._audit(Answer("analysis", text, table=table, plan=plan, coverage=result.coverage,
                                      notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started))
        if plan.operation == "screen_heat_drought":
            finding = self._heat_drought_finding(plan, result)
            table = {"title": result.title, "columns": result.columns, "rows": result.rows}
            return self._audit(Answer("analysis", "\n\n".join([finding, *lead]), table=table, plan=plan,
                                      notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started, coverage=result.coverage))
        if outdoor_plan is not None:
            text = "\n\n".join([self._outdoor_rank_finding(plan, result, base), *lead])
            table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
            return self._audit(Answer("analysis", text, table=table, plan=plan, coverage=result.coverage,
                                      notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started))
        if risk_plan is not None:
            finding = self._analysis_headline(plan, result) if result.rows else "No published values matched this selection."
            parts = [finding, *lead]
            if plan.operation == "compare_places":
                parts.append("Investigating the difference in impacts would require comparing who is exposed, "
                             "their access to protection, and local heat-illness or mortality records. "
                             "If a published score is the basis for your question, share its source and component "
                             "values so I can explain the score difference.")
            table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
            return self._audit(Answer("analysis", "\n\n".join(parts), table=table, plan=plan, coverage=result.coverage,
                                      notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started))
        if plan.operation == "screen_places":
            text = "\n\n".join([self._code_summary(result), result.facts["coverage_text"],
                               SCREENING_EVIDENCE[plan.screening_audience]])
            table = {"title": result.title, "columns": result.columns, "rows": result.rows}
            return self._audit(Answer("analysis", text, table=table, plan=plan, coverage=result.coverage,
                                      notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started))
        if plan.rank_filter:
            table = {"title": result.title, "columns": result.columns, "rows": result.rows,
                     "coverage": result.coverage} if result.rows else None
            return self._audit(Answer("analysis", "\n\n".join([*lead, self._code_summary(result)]),
                                      table=table, plan=plan, notes=self._disclosures(plan, result, context),
                                      trace=trace, seconds=time.perf_counter() - started, coverage=result.coverage))
        if plan.operation in ("profile", "district_brief"):
            finding = (self._district_brief_finding(plan, result) if plan.operation == "district_brief"
                       else self._profile_finding(plan, result))
            parts = [*lead, finding] if TODAY_RE.search(context) or RISK_QUESTION_RE.search(context) else [finding, *lead]
            table = {"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None
            return self._audit(Answer("analysis", "\n\n".join(parts), table=table, plan=plan, trace=trace,
                                      notes=self._disclosures(plan, result, context), coverage=result.coverage,
                                      seconds=time.perf_counter() - started))
        if not result.rows:
            return self._audit(Answer("analysis", "\n\n".join([*lead, "No published values matched this selection."]),
                                      plan=plan, notes=self._disclosures(plan, result, context), trace=trace,
                                      seconds=time.perf_counter() - started, coverage=result.coverage))
        problems: list[str] = []
        try:
            text, bad, problems = self._explain(original, plan, result, trace)
        except ModelError as exc:
            text, bad = f"(Explanation unavailable: {exc}) {self._code_summary(result)}", []
        headline = self._analysis_headline(plan, result)
        ordered = [*lead, headline] if TODAY_RE.search(context) or RISK_QUESTION_RE.search(context) else [headline, *lead]
        text = "\n\n".join(part for part in (*ordered, text if text != headline else "") if part)
        if plan.operation in ("compare", "compare_places") and re.search(
            r"\b(?:why (?:is|are|do|does|did|would)|(?:explain|show) (?:why|what caused)|what (?:caused|causes))\b",
            context, re.IGNORECASE,
        ):
            text += ("\n\nThe published values show how the districts compare on this indicator. "
                     "Explaining its cause requires additional evidence.")
        notes = self._disclosures(plan, result, context)
        if problems:
            notes.insert(0, "Check: the written explanation did not pass the checks after a retry, so a summary "
                         "written by code is shown instead.")
        if bad:
            notes.insert(0, f"Check: these numbers in the model's text could not be matched to the result: {', '.join(bad)}.")
        return self._audit(Answer("analysis", text,
                                  table={"title": result.title, "columns": result.columns, "rows": result.rows},
                                  plan=plan, notes=notes, trace=trace, seconds=time.perf_counter() - started,
                                  unverified_numbers=bad, coverage=result.coverage))
