"""The bounded assistant loop (ARCHITECTURE.md 15.6): the model proposes, code decides.

resolve (model) -> validate (code, max 2 retries) -> clarify / unsupported exits ->
execute (code) -> check (code; one revise) -> explain (model) -> verify (code; one retry).
Disclosures (defaults, draft status, method, coverage, model-output rule) are appended by
code, so they cannot be dropped by the model.
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from india_resilience_tool.assistant import operations as ops
from india_resilience_tool.assistant.catalogue import (DEFAULTS, HEAT_METRICS, INTERPRETATIONS, SCENARIO_LABELS,
                                                       build_catalogue)
from india_resilience_tool.assistant.data import BundleReader
from india_resilience_tool.assistant.llm import ChatModel, ModelError, parse_json
from india_resilience_tool.assistant.plan import PLAN_SCHEMA, ResolvedPlan, scope_errors, validate_plan
from india_resilience_tool.assistant.rules import rules_for

MAX_PLAN_TRIES = 3
NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_])-?\d+(?:,\d{3})*(?:\.\d+)?")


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


class Assistant:
    """Prototype assistant over the heat metrics at district level."""

    def __init__(self, model: ChatModel, bundle_root: Optional[Path] = None,
                 slugs: tuple[str, ...] = HEAT_METRICS) -> None:
        if bundle_root is None:
            from india_resilience_tool.data.optimized_bundle import resolve_optimized_bundle_root
            bundle_root = resolve_optimized_bundle_root()
        self.model = model
        self.reader = BundleReader(Path(bundle_root))
        self.catalogue = build_catalogue(Path(bundle_root), slugs)
        self.places = self.reader.places(next(iter(self.catalogue)))

    # ----- prompts -------------------------------------------------------------------------
    def _resolver_prompt(self) -> str:
        metric_lines = []
        for entry in self.catalogue.values():
            periods = sorted({f"{s} {p}" for s, p in entry.scenario_periods})
            metric_lines.append(f"- {entry.slug}: {entry.label} [{entry.units}]. {entry.description[:180]} "
                                f"Published: {'; '.join(periods)}.")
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
            "- compare: one district, one metric, between two selections (scenario/period vs compare_scenario/compare_period; default compare = historical 1990-2010).",
            "- threshold_crossing: first year one district's yearly value reaches threshold (in the metric's units). places = [district].",
            "- model_agreement: share of climate models agreeing on the direction of change for one district.",
            "",
            f"DEFAULTS (leave the field null to use them): scenario {DEFAULTS['scenario']}, period {DEFAULTS['period']}, statistic {DEFAULTS['statistic']}.",
            "Mid-century = 2040-2060; near term = 2020-2040; late century = 2060-2080. High emissions = ssp585.",
            "",
            "RULES:", *rule_lines, "",
            "For a general question about one district ('main concerns', 'tell me about'), use profile with metric null; do not clarify.",
            "Never ask the user to confirm a plan you could run: run it and list your choices in assumptions.",
            "Use kind 'clarify' only when the question cannot be planned without the user's choice (offer 2-3 options).",
            "Use kind 'unsupported' for advice, observed records, non-heat hazards, blocks, or anything the metrics cannot answer; give unsupported_reason.",
            "Put state names you are sure of in 'state' when the user names a district and its state.",
            "Return only the JSON plan.",
        ])

    _EXPLAIN_PROMPT = (
        "You write the answer to a user's climate question for a district planner, using ONLY the JSON result given. "
        "Lead with the finding in one or two sentences, then the key supporting values. Copy numbers exactly as they "
        "appear in the result; do not calculate new numbers, percentages or averages. Do not give causes or advice. "
        "If the result notes a premise problem, missing data or ties, say so plainly. Keep it under 150 words. "
        "Name scenarios exactly as given in scenario_label (for example SSP2-4.5). "
        "Use plain words, never data field names such as first_single_year. For metrics measured in %, "
        "describe changes as percentage points. "
        "Do not repeat the method or caveats in detail; they are appended separately."
    )

    # ----- steps ---------------------------------------------------------------------------
    def _resolve(self, question: str, previous: Optional[ResolvedPlan], trace: list) -> tuple[Optional[ResolvedPlan], list[str]]:
        user = question if previous is None else (
            f"Previous plan (keep its fields unless the new message changes them): "
            f"{json.dumps(previous.summary())}\n\nNew message: {question}")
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
                plan, errors = validate_plan(raw, self.catalogue, self.places)
                if plan is not None:
                    errors = scope_errors(question, plan, self.places)
                    plan = None if errors else plan
            trace.append({"step": "resolve", "attempt": attempt, "seconds": round(reply.seconds, 2),
                          "raw": raw, "errors": errors})
            if plan is not None:
                return plan, []
            messages += [{"role": "assistant", "content": reply.text},
                         {"role": "user", "content": "The plan is invalid: " + "; ".join(errors) + ". Return a corrected plan."}]
        return None, errors

    def _execute(self, plan: ResolvedPlan) -> ops.OperationResult:
        entry = plan.metric
        if plan.operation == "rank":
            frame = self.reader.master(entry.slug, plan.state)
            scope = f"districts in {plan.state}" if plan.state else "all districts in India"
            return ops.rank(frame, entry.column(plan.scenario, plan.period, plan.statistic), limit=plan.limit,
                            higher_is_worse=entry.higher_is_worse, label=entry.label, units=entry.units,
                            scope_label=scope)
        if plan.operation == "compare_places":
            frames = [self.reader.master(entry.slug, s) for s in sorted({p.state for p in plan.places})]
            return ops.compare_places(pd.concat(frames, ignore_index=True),
                                      entry.column(plan.scenario, plan.period, plan.statistic),
                                      [p.key for p in plan.places], units=entry.units, metric_label=entry.label,
                                      selection_label=f"{plan.scenario} {plan.period}, ensemble {plan.statistic}")
        place = plan.places[0]
        if plan.operation == "profile":
            rows = {}
            for slug in self.catalogue:
                frame = self.reader.master(slug, place.state)
                match = frame[frame["district_key"] == place.key]
                rows[slug] = match.iloc[0] if not match.empty else None
            return ops.profile(rows, self.catalogue, scenario=plan.scenario, period=plan.period,
                               statistic=plan.statistic, baseline=(DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]),
                               place_label=place.label)
        if plan.operation == "compare":
            frame = self.reader.master(entry.slug, place.state)
            row = frame[frame["district_key"] == place.key].iloc[0]
            return ops.compare(row, entry.column(plan.compare_scenario, plan.compare_period, plan.statistic),
                               entry.column(plan.scenario, plan.period, plan.statistic),
                               label_a=f"{plan.compare_scenario} {plan.compare_period}",
                               label_b=f"{plan.scenario} {plan.period}", units=entry.units,
                               place_label=place.label, metric_label=entry.label)
        if plan.operation == "threshold_crossing":
            return ops.threshold_crossing(self.reader.yearly_ensemble(entry.slug, place),
                                          self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                          threshold=plan.threshold, units=entry.units, metric_label=entry.label,
                                          place_label=place.label)
        return ops.model_agreement(self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                   period=plan.period, baseline_period=DEFAULTS["baseline_period"], units=entry.units,
                                   metric_label=entry.label, place_label=place.label)

    def _disclosures(self, plan: ResolvedPlan, result: ops.OperationResult) -> list[str]:
        notes = list(result.notes)
        cov = result.coverage
        if cov.get("units_missing"):
            notes.append(f"{cov['units_missing']} of {cov['units_total']} districts have no value and are excluded.")
        selection = f"{SCENARIO_LABELS.get(plan.scenario, plan.scenario)}, {plan.period}, ensemble {plan.statistic}"
        if plan.operation == "profile":
            notes.append("This prototype covers heat indicators only; other hazards are not included.")
        if plan.operation in ("rank", "profile", "compare", "compare_places"):
            notes.append(f"Selection: {selection}.")
        if plan.defaults_used and plan.operation != "threshold_crossing":
            notes.append(f"Defaults used (draft, change them by asking): {', '.join(plan.defaults_used)}.")
        if plan.interpretation:
            interp = next(i for i in INTERPRETATIONS if i.id == plan.interpretation)
            notes.append(f"Your question was read as '{interp.id.replace('_', ' ')}' using {plan.metric.label}; "
                         f"this is a draft interpretation and does not measure {interp.not_measured}.")
        notes.append(f"Method: {result.method}")
        for rule in rules_for([plan.metric.slug] if plan.metric else []):
            if rule.enforcement == "disclose" and rule.disclosure:
                notes.append(rule.disclosure)
        for assumption in plan.assumptions:
            notes.append(f"Assumption: {assumption}")
        return notes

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

    def _explain(self, question: str, plan: ResolvedPlan, result: ops.OperationResult, trace: list) -> tuple[str, list[str]]:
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
        text = ""
        for attempt in (1, 2):
            reply = self.model.chat(messages)
            text = reply.text.strip()
            looks_like_data = text.startswith("{") or text.startswith("[")
            field_names = sorted(k for k in result.facts if "_" in k and k in text)
            bad = self._unverified(text, allowed)
            problems: list[str] = []
            if looks_like_data:
                problems.append("Write the answer as plain sentences for a planner, not JSON.")
            if bad:
                problems.append(f"These numbers are not in the result: {bad}. Use only numbers from the result.")
            if field_names:
                problems.append(f"Replace data field names {field_names} with plain words.")
            trace.append({"step": "explain", "attempt": attempt, "seconds": round(reply.seconds, 2), "unverified": bad,
                          "not_prose": looks_like_data, "field_names": field_names, "problems": problems})
            if not problems:
                break
            problem = " ".join(problems)
            messages += [{"role": "assistant", "content": text}, {"role": "user", "content": problem}]
        if text.startswith("{") or text.startswith("["):
            text = f"{result.title}: see the table below."
        return text, bad

    # ----- public --------------------------------------------------------------------------
    def ask(self, question: str, previous: Optional[ResolvedPlan] = None) -> Answer:
        """Answer one question; pass the previous answer's plan for follow-ups."""
        started = time.perf_counter()
        trace: list[dict[str, Any]] = []
        try:
            plan, errors = self._resolve(question, previous, trace)
        except ModelError as exc:
            return Answer("error", f"The model could not be reached: {exc}", trace=trace,
                          seconds=time.perf_counter() - started)
        if plan is None and any("needs exactly one district; got 0" in e for e in errors):
            return Answer("clarify", "Which district should I look at? This analysis works for one district at a time.",
                          trace=trace, seconds=time.perf_counter() - started)
        if plan is None:
            return Answer("error", "I could not turn this into a supported analysis: " + "; ".join(errors),
                          trace=trace, seconds=time.perf_counter() - started)
        if plan.kind == "clarify":
            options = "".join(f"\n  {n}. {o}" for n, o in enumerate(plan.clarify_options, 1))
            return Answer("clarify", plan.clarify_question + options, plan=plan, trace=trace,
                          seconds=time.perf_counter() - started)
        if plan.kind == "unsupported":
            text = (f"This is outside what I can answer from the published data: {plan.unsupported_reason.rstrip('. ')}. "
                    "I can rank districts, profile a district, compare periods or scenarios, find when a heat "
                    "threshold is reached, or check whether climate models agree, for heat indicators.")
            return Answer("unsupported", text, plan=plan, trace=trace, seconds=time.perf_counter() - started)

        t0 = time.perf_counter()
        result = self._execute(plan)
        trace.append({"step": "execute", "operation": plan.operation, "seconds": round(time.perf_counter() - t0, 2),
                      "rows": len(result.rows)})
        if not result.rows:
            return Answer("analysis", "No published values matched this selection.", plan=plan,
                          notes=self._disclosures(plan, result), trace=trace, seconds=time.perf_counter() - started)
        try:
            text, bad = self._explain(question, plan, result, trace)
        except ModelError as exc:
            text, bad = f"(Explanation unavailable: {exc}) See the table below.", []
        notes = self._disclosures(plan, result)
        if bad:
            notes.insert(0, f"Check: these numbers in the text could not be matched to the result: {', '.join(bad)}.")
        return Answer("analysis", text, table={"title": result.title, "columns": result.columns, "rows": result.rows},
                      plan=plan, notes=notes, trace=trace, seconds=time.perf_counter() - started,
                      unverified_numbers=bad)
