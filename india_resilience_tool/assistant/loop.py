"""Ask IRT: plan with the model, check and compute in code, explain from the result (CHG-1015).

``Planner`` (``planner.py``) is the only place a question is interpreted: the model proposes
the task and metrics, code checks them and never substitutes its own choice. This module
runs the checked plan with the deterministic operations, writes the code-owned parts of the
answer (finding, disclosures, declines), asks the model to explain analysis results, and
verifies the explanation against the computed numbers.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any, Callable, Optional

import numpy as np
import pandas as pd

from india_resilience_tool.assistant import evidence, stats
from india_resilience_tool.assistant import operations as ops
from india_resilience_tool.assistant.catalogue import (
    ALL_METRICS, DEFAULTS, FUTURE_ONLY_NOTES, PROFILE_BLANK_NOTES, PROFILE_HEADLINES, PROFILE_ROW_NOTES, SCENARIO_LABELS,
    MetricEntry, build_catalogue, selection_words,
)
from india_resilience_tool.assistant import briefing as brief
from india_resilience_tool.assistant.answer_brief import brief_for_prompt, build_brief, names_subject
from india_resilience_tool.assistant.checks import (analysis_claim_errors, hard_jargon, explain_scenarios,
                                                    explain_terms, strip_bracketed_codes, unit_wording_problems,
                                                    unsupported_claims)
from india_resilience_tool.assistant.conversation_log import ConversationLog
from india_resilience_tool.assistant.context import DEFAULT, REVIEWED_DEFAULTS, USER, Choice
from india_resilience_tool.assistant.daily_climate import execute_daily_query
from india_resilience_tool.assistant.data import BundleReader
from india_resilience_tool.assistant.sources import resolve_sources
from india_resilience_tool.assistant.llm import ChatModel, ModelError
from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
from india_resilience_tool.assistant import need_finding as nf
from india_resilience_tool.assistant import terms
from india_resilience_tool.assistant import fingerprint as fp
from india_resilience_tool.assistant import briefing_family as bf
from india_resilience_tool.assistant.sites import (BLOCK_NOTE, SiteLocator, same_block_groups, same_block_notes,
                                                   site_record)
from india_resilience_tool.assistant.model_policy import daily_excluded_models
from india_resilience_tool.assistant.data import Place
from india_resilience_tool.assistant.planner import (BLOCK_PLACE_TASKS, METRIC_TASKS, PLACE_QUESTIONS,
                                                     PUBLISHED_PERIODS, SCENARIOS, SINGLE_PLACE_TASKS,
                                                     YEARLY_MODEL_TASKS, Plan, Planner, Turn)
from india_resilience_tool.assistant.rules import rules_for
from india_resilience_tool.data.daily_climate import DailyClimateReader

_LOG = logging.getLogger(__name__)
NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_])-?\d+(?:,\d{3})*(?:\.\d+)?")
# Question wording about risk, which a hazard metric cannot measure (CHG-0864). Disclosure only.
RISK_QUESTION_RE = re.compile(r"\b(risks?|risky|vulnerab\w*|deaths?|mortality|dying)\b", re.IGNORECASE)
# Wording about the present, which model projections cannot describe (R2-P05). Disclosure only.
TODAY_RE = re.compile(r"\b(today|now|nowadays|currently|current|present(?:ly)?|these days|at the moment|recent(?:ly)?"
                      r"|this year)\b", re.IGNORECASE)
GENERIC_DECLINE = "This is outside what the published climate data can answer."
DECLINE_REASONS: dict[str, str] = {
    "advice": "Recommending actions or policies is outside what this assistant does: it reports climate hazard data.",
    "observed_records": "Observed weather records are not available for this question: the published values are "
                        "climate-model output.",
    "composite_risk": "There is no approved composite risk index, so I cannot rank, compare or explain overall risk.",
    "missing_metric": "No published indicator measures what you asked for.",
    # Wave 3 (C-07): every site the user gave falls outside the published blocks; the sites are listed above.
    "site_outside_coverage": "IRT holds values only for places inside published Indian districts and blocks, so "
                             "it cannot describe these points.",
    # Wave 2 decline categories (C-13 step 5, CHG-1145).
    "attribution": "Whether climate change caused a particular past event is a question for event-attribution "
                   "studies; IRT holds climate-model projections, which cannot answer it.",
    "policy": "Judging whether a policy or target is good enough is outside what IRT does: it reports climate "
              "hazard data, not policy assessments.",
    "general_science": "I do not have a reviewed explanation of the science behind this yet, so I will not "
                       "improvise one.",
}
#: Tasks whose answer the model writes from the answer brief (CHG-1082 phase 2 adds profile and screen); the
#: code-written finding is the fallback when the written text fails its checks. Daily answers keep code text.
WRITTEN_TASKS = frozenset({"rank", "compare_places", "compare_periods", "threshold_crossing", "model_agreement",
                           "profile", "screen"})


@dataclass
class Pending:
    """A clarification waiting for the user's reply."""

    question: str
    plan: Plan
    asked: str
    #: A guided (goal-only) conversation (C-13, CHG-1145): slots asked so far, what is settled, the purpose.
    guided: bool = False
    asked_slots: list[str] = field(default_factory=list)
    places: list[Place] = field(default_factory=list)
    state: Optional[str] = None
    group: Optional[str] = None
    need: Optional[str] = None
    options: list[dict[str, Any]] = field(default_factory=list)
    #: Earlier (question asked, reply) pairs of this clarification chain, oldest first (CHG-1175).
    replies: list[tuple[str, str]] = field(default_factory=list)


#: Earlier replies kept in a clarification chain; older ones drop off so the prompt stays bounded (CHG-1175).
MAX_CHAIN_REPLIES = 6
#: CHG-1347 (review B3, user 2027-01-01): the fewest models that must cover every ranked place before a ranking says how many
#: models agree with its list; with fewer the line could rest on two or three models.
AGREEMENT_MIN_MODELS = 10


@dataclass
class Answer:
    """What the assistant returns for one question."""

    kind: str
    text: str
    table: Optional[dict[str, Any]] = None
    plan: Optional[Plan] = None
    notes: list[str] = field(default_factory=list)
    trace: list[dict[str, Any]] = field(default_factory=list)
    seconds: float = 0.0
    unverified_numbers: list[str] = field(default_factory=list)
    pending: Optional[Pending] = None
    coverage: dict[str, Any] = field(default_factory=dict)
    chart: Optional[dict[str, Any]] = None
    #: CHG-1282: every agent chart of the reply (``ChartSpec.as_dict``), at most three; ``chart`` is the first.
    charts: list[dict[str, Any]] = field(default_factory=list)
    #: CHG-1282: charted results left out by the three-chart cap (said under the charts).
    charts_not_drawn: int = 0
    #: Response statistics for this answer (CHG-1023; see ``stats.answer_record``).
    stats: dict[str, Any] = field(default_factory=dict)
    #: For ``kind == "briefing"``: template, focus, sections, formats, labelled gaps and file paths (CHG-1111).
    briefing: Optional[dict[str, Any]] = None
    #: The answer brief the written answer came from (CHG-1082 phase 2); re-explaining reuses it.
    brief: Optional[dict[str, Any]] = None
    #: "standard", or "simple" for a re-explained answer (CHG-1130).
    register: Optional[str] = None
    #: C-13 behaviour of this turn (design_c13_need_finding.md §4): answer, answer_with_alternatives,
    #: guided_question, restate or decline; set for every answer by ``ask`` (CHG-1144).
    mode: Optional[str] = None
    #: Guided-question options, each ``{label, slot, maps_to, free_text}``; ``maps_to`` is a runnable plan.
    options: list[dict[str, Any]] = field(default_factory=list)
    #: The slot a guided question asks about (place, hazard, hazard_detail, horizon, ...).
    question_slot: Optional[str] = None
    #: Other readings offered after an answer or a decline, each ``{label, changes, maps_to}``.
    alternative_readings: list[dict[str, Any]] = field(default_factory=list)
    #: The understood need restated on the first answer of a goal-only conversation
    #: (``{text, places, metrics, period, scenario, purpose}``).
    restate: Optional[dict[str, Any]] = None
    #: For an IRT-term or method answer: ``{status, sections}`` from the technical guidance note (C-14a).
    explanation: Optional[dict[str, Any]] = None
    #: Wave 3 (C-07/C-08/C-09): each site with where it fell; groups of sites sharing a block; the note that
    #: values are for the whole block; the structured fingerprint; the limits named (closed vocabulary).
    sites: list[dict[str, Any]] = field(default_factory=list)
    same_block_groups: list[list[str]] = field(default_factory=list)
    resolution_note: Optional[str] = None
    fingerprint: Optional[dict[str, Any]] = None
    cannot_tell: list[str] = field(default_factory=list)
    #: Wave 3 (C-06): stability across models of a block shortlist, ties at the cut, blocks meeting a screen.
    stability: Optional[dict[str, Any]] = None
    ties: Optional[list[str]] = None
    count_meeting: Optional[int] = None
    #: Every table of the answer, in order; more than one when a ranking had several measures (CHG-1177).
    #: ``table`` stays the first, for callers that show one.
    tables: list[dict[str, Any]] = field(default_factory=list)

    def remember_plan(self, previous: Optional[Plan]) -> Optional[Plan]:
        """Keep the latest analysis or briefing for follow-up questions."""
        return self.plan if self.kind in ("analysis", "briefing") and self.plan is not None else previous


def give_up_text(trace: list[dict[str, Any]], errors: list[str]) -> str:
    """What the user is told when no plan passed the checks: what was understood and why it stopped (S1, CHG-1162).

    Built by code from the last task reading that passed its checks; the checks' own messages are written for
    the model and stay in the trace. Never asks the user to name what they already named.
    """
    understood = next((s.get("raw") for s in reversed(trace) if s.get("step") == "task" and not s.get("errors")
                       and isinstance(s.get("raw"), dict)), None) or {}
    places = [p for p in understood.get("places") or [] if isinstance(p, str) and p.strip()]
    hazards = [f for f in understood.get("families") or [] if isinstance(f, str)]
    period, scenario = understood.get("period"), understood.get("scenario")
    read = []
    if hazards:
        read.append(" and ".join(hazards))
    if places:
        read.append("in " + " and ".join(places))
    if period:
        read.append(selection_words(scenario or DEFAULTS["scenario"], period))
    unpublished = any(re.search(r"not published|has no |no published|snapshots? have no", e) for e in errors)
    comparison = unpublished and any(re.search(r"historical|compar", e) for e in errors)
    if comparison:
        reason, way_on = ("IRT does not publish that measure for the comparison this needs.",
                          "You could ask the same question without the comparison, or for another period.")
    elif unpublished:
        reason, way_on = ("IRT does not publish that measure for the period or scenario this needs.",
                          "You could ask for another period or scenario, or ask which measures IRT has for this hazard.")
    else:
        reason, way_on = ("I could not turn it into a calculation on the published data.",
                          "You could ask about one measure at a time, or ask which measures IRT has for this hazard.")
    if read:
        return f"I could not answer this. I read it as {', '.join(read)}. {reason} {way_on}"
    return (f"I could not answer this. {reason} Try naming the place and what you want to know, for example "
            "\"Which blocks of Nagpur district get the most extreme heat days?\"")


class _LiveTrace(list):
    """A trace list that reports each new step to a display hook as it is recorded (CHG-1099)."""

    def __init__(self, on_step: Callable[[dict[str, Any]], None]) -> None:
        super().__init__()
        self._on_step = on_step

    def append(self, step: dict[str, Any]) -> None:  # type: ignore[override]
        super().append(step)
        try:
            self._on_step(step)
        except Exception:  # noqa: BLE001 - a display hook must never change or stop an answer
            _LOG.warning("Ask IRT on_step hook failed for step %r", step.get("step"), exc_info=True)

    def extend(self, steps: Any) -> None:  # type: ignore[override]
        """Report merged steps too: the parallel clarity reading joins the trace by ``extend`` (CHG-1173)."""
        for step in steps:
            self.append(step)


def chain_replies(turn: Optional[Turn]) -> list[tuple[str, str]]:
    """The (asked, reply) pairs a new clarifying question carries: the earlier ones plus this turn's (CHG-1175)."""
    if turn is None or not turn.pending_question or not turn.pending_asked:
        return []
    return (list(turn.pending_replies) + [(turn.pending_asked, turn.question)])[-MAX_CHAIN_REPLIES:]


def named_site_records(places: list[Place]) -> list[dict[str, Any]]:
    """Candidates the user named by a published name, as site records beside coordinate sites (C-07)."""
    return [{"label": p.block or p.district, "input": "name", "lat": None, "lon": None, "state": p.state,
             "district": p.district, "block": p.block, "status": "placed"} for p in places]


def derive_mode(answer: "Answer") -> str:
    """The C-13 mode of an answer from its kind and fields (design §4)."""
    if answer.kind == "clarify":
        return "guided_question"
    if answer.kind == "unsupported":
        return "decline"
    if answer.restate and answer.restate.get("text") and answer.restate["text"] in (answer.text or ""):
        return "restate"
    if answer.alternative_readings:
        return "answer_with_alternatives"
    return "answer"


def _second_person(text: str) -> str:
    """Address the reader, not "the user", in a model-written reason shown to them (CHG-1082 phase 1)."""
    text = re.sub(r"\bthe user['\u2019]s\b", "your", text, flags=re.IGNORECASE)
    text = re.sub(r"\bthe user\b", "you", text, flags=re.IGNORECASE)
    # Plain wording (CHG-1129): "measure", not "metric"; a sentence starts with a capital.
    text = re.sub(r"\bmetrics\b", "measures", re.sub(r"\bmetric\b", "measure", text))
    return text[:1].upper() + text[1:]


def _units(entry: MetricEntry) -> str:
    return "days/year" if entry.units == "days" else entry.units


#: Hazard families whose values depend on ground conditions IRT cannot see (C-09 limits).
FLOOD_FAMILIES = frozenset({"extreme rainfall", "river flooding", "sea level"})
#: Plain lines for the closed list of limits (journey_wave3_v1 fields.expect_cannot_tell).
LIMIT_LINES = {
    "local_drainage": "Local drainage, ground level and flood defences at a site.",
    "within_block_variation": "Differences inside a block or district: IRT has one value for the whole area.",
    "site_design": "How a building or plant is designed, cooled or raised.",
    "design_values": "Design values such as a 1-in-100-year rainfall total; these are not published.",
    "social_criteria": "Who is affected, local capacity and programme reach; these need local knowledge.",
}
#: Limit that lists every place meeting a shortlist note's condition (user decision 2026-12-13).
SHORTLIST_ALL = 100_000


class Assistant:
    """District and block climate assistant over the published metrics."""

    _WRITE_PROMPT = (
        "You write the answer to a planner's climate question from the brief given (JSON). Start with the finding "
        "in one or two plain sentences that answer the question, naming the place and the measure by the names in "
        "the brief, and say in that sentence the period and scenario exactly as 'when' gives them; then give the key "
        "supporting values. Keep the meaning of every key point but say it in your own plain, everyday words: do "
        "not copy their template wording. Give every value and every change with its unit (days, nights, °C, mm, "
        "%). If you mention the climate models, a range, how settled a ranking is, wet-bulb temperature or WBGT, "
        "explain it in a few words using the glossary. A higher value of a hazard measure means more of that hazard: "
        "never call a place better, safer or better placed because its hazard value is higher, and never call "
        "fewer cold nights better or an improvement: say 'fewer than in 1990-2010'. "
        "Use only numbers listed in allowed_numbers, copied as they are (you may round them); "
        "never calculate new numbers. Values for 1990-2010 are model "
        "simulations and later values are projections. Respect every must_not line. Under 140 words, no headings, "
        "no lists unless comparing more than three places. Do not repeat the 'Based on' lines; they are shown "
        "separately. When register is 'simple', write for someone with no science background: short sentences, "
        "everyday words, the main point first, at most three numbers, and no new numbers."
    )

    def __init__(self, model: ChatModel, bundle_root: Optional[Path] = None,
                 slugs: tuple[str, ...] = ALL_METRICS, *, daily_root: Optional[Path] = None,
                 warm_up: bool = True, step_think: Optional[dict[str, Any]] = None,
                 read_clarity: bool = True, conversation_log: Optional[ConversationLog] = None,
                 interface: str = "python") -> None:
        """
        Args:
            model: Chat backend.
            bundle_root: Published bundle; resolved from the environment when omitted.
            slugs: Metrics to catalogue (all permitted metrics by default).
            daily_root: Optional daily series folder.
            warm_up: Load the model in the background now, if the backend supports it (CHG-1066).
            step_think: Reasoning per planning step, e.g. ``{"task": "medium"}`` (CHG-1084 D4).
            read_clarity: Read how clear each new question is in a parallel model call (C-13, CHG-1145);
                off for scripted tests, whose replies come in a fixed order.
            conversation_log: Where every ``ask`` is recorded (CHG-1172); from ``IRT_ASSISTANT_LOG_DIR`` and
                ``IRT_ASSISTANT_LOG`` when omitted, so every caller logs unless logging is switched off.
            interface: Caller recorded with each turn, e.g. ``cli``, ``tuning``, ``heldout``.
        """
        started = time.perf_counter()
        self.conversation_log = conversation_log if conversation_log is not None else ConversationLog.from_env()
        self.interface = interface
        #: One random id per Assistant: a CLI chat, a scoring run or a script is one logged session.
        self.log_session = uuid.uuid4().hex
        self._log_turns = 0
        self._log_lock = threading.Lock()
        # Every location the assistant reads is resolved here, once (CHG-1046; see sources.py).
        self.sources = resolve_sources(bundle_root, daily_root)
        self.model = model
        if warm_up and callable(getattr(model, "warm_up", None)):
            # Load a local model while the catalogue is built (CHG-1066); errors are logged only.
            threading.Thread(target=self._warm_up, name="irt-assistant-warm-up", daemon=True).start()
        self.reader = BundleReader(self.sources, check_columns=True)  # mapping checked on read (CHG-1064)
        self.catalogue = build_catalogue(self.sources, slugs)
        if not self.catalogue:
            raise FileNotFoundError(f"No published metrics under {self.sources.bundle_root}")
        self._block_catalogue: Optional[dict[str, MetricEntry]] = None
        self._fingerprint: Optional["fp.FingerprintBuilder"] = None
        self._site_locator: Optional["SiteLocator"] = None
        self._placements: list[Any] = []
        if warm_up and callable(getattr(model, "warm_up", None)):
            # Fingerprint band edges take about a minute for all blocks; compute them in the background (wave 3).
            threading.Thread(target=self.fingerprint.warm, name="irt-fingerprint-edges", daemon=True).start()
        self.places = self.reader.places(next(iter(self.catalogue)))  # published geometry first (CHG-1065)
        self.daily = DailyClimateReader(self.sources.daily_root, excluded_models=daily_excluded_models())
        self.planner = Planner(model, self.catalogue, self.places, self.daily, step_think=step_think,
                               read_clarity=read_clarity, locate=lambda sites: self.site_locator.locate(sites),
                               blocks=lambda: self.reader.blocks(next(iter(self.block_catalogue), None)))
        #: Seconds to build the catalogue and readers; reported once, with the first answer.
        self.startup_seconds: Optional[float] = time.perf_counter() - started

    def _warm_up(self) -> None:
        try:
            seconds = self.model.warm_up()
            _LOG.info("Ask IRT model %s loaded in %.1f s", getattr(self.model, "name", "?"), seconds)
        except ModelError as exc:
            _LOG.warning("Ask IRT model warm-up failed: %s", exc)

    #: Thinking level for one retry when planning fails at a lower level (CHG-1024).
    escalation_think = "medium"

    def _escalate(self) -> bool:
        """Whether a failed plan may be retried at ``escalation_think``."""
        return getattr(self.model, "think", None) in ("low", False, None) and hasattr(self.model, "think")

    @property
    def block_catalogue(self) -> dict[str, MetricEntry]:
        """Catalogue of block masters, built on first use."""
        if self._block_catalogue is None:
            self._block_catalogue = build_catalogue(self.sources, tuple(self.catalogue), level="block")
        return self._block_catalogue

    def sources_report(self) -> str:
        """Startup report: which bundle and daily series this assistant reads (CHG-1046)."""
        return self.sources.report(len(self.catalogue))

    # ----- runnable plans (C-13, CHG-1144) ------------------------------------------------------
    #: Tasks an option or alternative reading may map to: the analysis tasks that need no user number.
    OPTION_TASKS = frozenset({"profile", "rank", "compare_places", "compare_periods", "model_agreement"})

    def _spec_places(self, spec: dict[str, Any]) -> Optional[list[Place]]:
        """The published places a ``maps_to`` names, or None when any does not resolve exactly."""
        found: list[Place] = []
        for item in spec.get("places") or []:
            if not isinstance(item, dict):
                return None
            pool = self.planner.blocks() if item.get("block") else self.places
            match = [p for p in pool if p.state == item.get("state") and p.district == item.get("district")
                     and (p.block or None) == (item.get("block") or None)]
            if len(match) != 1:
                return None
            found.append(match[0])
        return found

    def plan_from_spec(self, spec: dict[str, Any], user_slots: tuple[str, ...] = (),
                       extra_tasks: frozenset[str] = frozenset()) -> tuple[Optional[Plan], list[str]]:
        """A checked plan for a ``maps_to`` (an option, an alternative reading or a show-me plan).

        The same structural checks the planner applies: a task an option may use, permitted and published
        metrics, places that resolve, a published period and scenario, the place count each task needs.
        Selections not named in ``user_slots`` are disclosed as IRT's standard choice. ``extra_tasks`` lets a caller
        that validates its own arguments run tasks options may not use (the N2 agent: screen, spatial_agreement;
        CHG-1223); a screen's ``conditions`` are ``{metric, comparator, value}``.
        """
        task = spec.get("task")
        if task not in self.OPTION_TASKS | extra_tasks:
            return None, [f"task {task!r} cannot be offered"]
        slugs = list(spec.get("metrics") or [])
        if any(slug not in self.catalogue for slug in slugs):
            return None, ["a metric is not in the permitted catalogue"]
        if task in METRIC_TASKS and not slugs:
            return None, [f"task {task} needs a metric"]
        places = self._spec_places(spec)
        if places is None:
            return None, ["a place does not resolve"]
        state, level = spec.get("state"), spec.get("level") or "district"
        period, scenario = spec.get("period") or DEFAULTS["period"], spec.get("scenario") or DEFAULTS["scenario"]
        statistic = spec.get("statistic") or DEFAULTS["statistic"]  # CHG-1275: the N2 agent's statistic argument
        if statistic not in ("mean", "median"):
            return None, ["the statistic must be mean or median"]
        if period not in PUBLISHED_PERIODS or scenario not in SCENARIOS or (
                scenario == "historical") != (period == DEFAULTS["baseline_period"]):
            return None, ["the period or scenario is not published"]
        if task in SINGLE_PLACE_TASKS and len(places) != 1:
            return None, [f"task {task} needs one place"]
        if task == "compare_places" and not (2 <= len(places) <= 10 and 1 <= len(slugs) <= 4):
            return None, ["compare_places needs two to ten places and one to four metrics"]
        if task == "rank" and level == "block" and not (state or places or spec.get("rank_areas")):
            return None, ["a block ranking needs a state or a district"]
        if state and state not in {p.state for p in self.places}:
            return None, ["the state is not published"]
        if level == "block" and task not in ("rank", "screen") and task not in BLOCK_PLACE_TASKS:
            return None, [f"task {task} works on districts"]
        if places and level != places[0].level and task not in ("rank", "screen"):
            return None, ["the level does not match the places"]
        origins = {name: Choice(value, USER if slot in user_slots else DEFAULT)
                   for name, value, slot in (("scenario", scenario, "scenario"), ("period", period, "horizon"),
                                             ("statistic", statistic, "statistic"))}
        plan = Plan("analysis", task=task, metrics=[self.catalogue[s] for s in slugs], places=places, state=state,
                    level=level, scenario=scenario, period=period, statistic=statistic, origins=origins,
                    families=[CARDS_BY_SLUG[s].family for s in slugs if s in CARDS_BY_SLUG][:1])
        if task in ("rank", "screen") and level == "block" and len(places) == 1:
            plan.scope_district, plan.state = places[0].district, places[0].state
        if task == "screen":
            try:
                plan.conditions = [(self.catalogue[c["metric"]], ops.Condition(c["comparator"], float(c["value"])))
                                   for c in spec.get("conditions") or []]
            except (KeyError, TypeError, ValueError):
                return None, ["a condition is not valid"]
            if len(plan.conditions) < 2:
                return None, ["a screen needs at least two conditions"]
        if task == "compare_periods":
            plan.compare_scenario, plan.compare_period = DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]
            plan.origins["compare_period"] = Choice(plan.compare_period, DEFAULT)
        if task in YEARLY_MODEL_TASKS:
            # CHG-1260: the planner's own rule, which this path skipped; spatial agreement ran on the SPI
            # longest-spell measures after CHG-1253 had cleared their per-model flag (live check 2026-12-26, A1/A3).
            missing = [m.slug for m in plan.metrics if not m.has_yearly_models]
            if missing:
                return None, [f"{', '.join(missing)}: no per-model values describe the published value, so task "
                              f"{task} cannot run for it"]
        errors = self.planner._selection_errors(plan, plan.metrics) if plan.metrics else []
        return (None, errors) if errors else (plan, [])

    def plan_is_runnable(self, spec: dict[str, Any]) -> bool:
        """True when a ``maps_to`` passes the planner's structural checks (the wave 2 'answerable' check)."""
        try:
            return self.plan_from_spec(spec)[0] is not None
        except (KeyError, TypeError, ValueError):
            return False

    def run_reading(self, reading: dict[str, Any]) -> Answer:
        """Answer a tapped alternative reading or decline offer (``{label, changes, maps_to}``) at once.

        The reading's ``maps_to`` is checked like any option; its changed slots count as the user's choice.
        """
        started, trace = time.perf_counter(), []
        slots = tuple(reading.get("changes") or [])
        plan, errors = self.plan_from_spec(reading.get("maps_to") or {}, slots)
        if plan is None:
            trace.append({"step": "reading", "errors": errors})
            return Answer("error", "That option cannot be run on the published data.", trace=trace, mode="answer",
                          seconds=time.perf_counter() - started)
        trace.append({"step": "reading", "task": plan.task, "label": reading.get("label")})
        result = self._execute(plan)
        plan.analysis_method = result.method
        label = str(reading.get("label") or "")
        answer = self._audit(self._answer(label, label, plan, result, trace, started))
        answer.mode = derive_mode(answer)
        return answer

    # ----- public --------------------------------------------------------------------------
    def ask(self, question: str, previous: Optional[Plan] = None, pending: Optional[Pending] = None,
            on_step: Optional[Callable[[dict[str, Any]], None]] = None) -> Answer:
        """Answer one message and attach its response statistics (CHG-1023).

        Args:
            question: The user's message.
            previous: The last analysis plan, for follow-up questions.
            pending: The clarification this message answers, from ``Answer.pending``.
            on_step: Optional display hook called with each trace entry as it is recorded, on the
                thread running ``ask`` (CHG-1099). Errors it raises are logged and ignored.

        When ``IRT_ASSISTANT_STATS_LOG`` names a file, the statistics are appended to it; a
        write failure is logged and never affects the answer. Every call, answered or failed, is
        recorded in ``conversation_log`` (CHG-1172).
        """
        try:
            answer = self._respond(question, previous, pending, on_step)
        except Exception as exc:
            self._log_turn(question, previous, pending, error=repr(exc))
            raise
        self._log_turn(question, previous, pending, answer=answer)
        return answer

    def _log_turn(self, question: str, previous: Optional[Plan], pending: Optional[Pending], *,
                  answer: Optional[Answer] = None, error: Optional[str] = None) -> None:
        """Append this turn to the conversation log; never raises (CHG-1172)."""
        try:
            with self._log_lock:
                self._log_turns += 1
                turn = self._log_turns
            self.conversation_log.record(
                session=self.log_session, turn=turn, source="clarify" if pending is not None else "typed",
                question=question, answer=answer, error=error, previous=previous, pending=pending,
                model=self.model, interface=self.interface)
        except Exception as exc:  # the answer must go out whatever the log does
            _LOG.warning("Ask IRT conversation log not written: %s", exc)

    def _respond(self, question: str, previous: Optional[Plan], pending: Optional[Pending],
                 on_step: Optional[Callable[[dict[str, Any]], None]]) -> Answer:
        """The body of ``ask``: plan, compute, write and attach statistics."""
        reads_before = self.reader.read_seconds
        self._placements = []
        answer = self._ask(question, previous, pending, on_step)
        if answer.plan is not None and not answer.plan.site_placements and self._placements:
            answer.plan.site_placements = list(self._placements)  # kept when a later step rebuilt the plan
        answer.mode = answer.mode or derive_mode(answer)
        if answer.plan is not None and answer.plan.site_placements:
            # Every answer about sites says where each one fell and that values are for the whole block (C-07).
            placements = answer.plan.site_placements
            lines = [p.sentence() + "." for p in placements]
            lines += same_block_notes(placements) + [BLOCK_NOTE]
            answer.text = "**Your sites**\n" + "\n".join(f"- {line}" for line in lines) + "\n\n" + answer.text
            placed_blocks = {p.place.label for p in placements if p.place is not None}
            answer.sites = [site_record(p) for p in placements] + named_site_records(
                [p for p in answer.plan.places if p.label not in placed_blocks])
            answer.same_block_groups = same_block_groups(placements)
            answer.resolution_note = BLOCK_NOTE
            if "within_block_variation" not in answer.cannot_tell:
                answer.cannot_tell.append("within_block_variation")
        self._name_limits(answer)
        answer.trace = list(answer.trace)  # a plain list again, for asdict and JSON (CHG-1099)
        answer.stats = stats.answer_record(
            answer, question=question, model_name=getattr(self.model, "name", "unknown"),
            think=getattr(self.model, "think", None), read_seconds=self.reader.read_seconds - reads_before,
            startup_seconds=self.startup_seconds, include_question=stats.include_questions())
        answer.stats["sources"] = self.sources.describe()  # what was read, for every answer (CHG-1046)
        self.startup_seconds = None
        path = stats.log_path()
        if path is not None:
            try:
                stats.append_record(answer.stats, path)
            except OSError as exc:
                _LOG.warning("Could not write the Ask IRT statistics log %s: %s", path, exc)
        return answer

    def _ask(self, question: str, previous: Optional[Plan], pending: Optional[Pending],
             on_step: Optional[Callable[[dict[str, Any]], None]] = None) -> Answer:
        started = time.perf_counter()
        trace: list[dict[str, Any]] = _LiveTrace(on_step) if on_step is not None else []
        if pending is not None:
            question = self._chosen_option(question, pending)
            turn = Turn(question, pending_question=pending.question, pending_asked=pending.asked,
                        pending_replies=tuple(pending.replies))
        else:
            turn = Turn(question, previous=previous)
        guided = pending is not None and pending.guided
        chosen = next((o for o in pending.options if o["label"] == question), None) if guided else None
        if chosen is not None and chosen["slot"] == "show_me":
            # 'Just show me' tapped: the standard plan runs at once, no model call (decision Q1).
            plan, _ = self.plan_from_spec(chosen["maps_to"])
            if plan is not None:
                trace.append({"step": "show_me", "task": plan.task})
                return self._guided_answer(question, turn, plan, pending, trace, started)
        try:
            plan, errors = self.planner.plan(turn, trace)
            if plan is None and self._escalate():
                # Low reasoning could not produce a valid plan: try once more at medium (CHG-1024).
                trace.append({"step": "escalate", "think": self.escalation_think, "errors": errors})
                previous_think = self.model.think
                self.model.think = self.escalation_think
                try:
                    plan, errors = self.planner.plan(turn, trace)
                finally:
                    self.model.think = previous_think
        except ModelError as exc:
            return Answer("error", f"The model could not be reached: {exc}", trace=trace,
                          seconds=time.perf_counter() - started)
        if plan is None:
            # The planner's reasons are for the model, not the reader; they stay in the trace (CHG-1082 phase 1).
            trace.append({"step": "unanswered", "errors": list(errors)})
            return Answer("error", give_up_text(trace, errors), trace=trace, seconds=time.perf_counter() - started)
        plan = self._route_term(plan, previous, trace)
        self._placements = list(plan.site_placements)
        if plan.site_placements:
            plan = self._refuse_unplaced_sites(plan, trace)
        original = turn.pending_question or question
        # A goal-only opener is guided; a question the task step reads as a method or term question is answered.
        goal_opener = (pending is None and previous is None and plan.clarity == "goal_only"
                       and plan.task != "method")
        goal_advice = (goal_opener or guided) and plan.unsupported_category == "advice"
        if plan.kind == "unsupported" and not goal_advice:
            # A goal stated as a request for help ("our heat plan: can IRT help?"), or a reply inside a guided
            # conversation, can read as advice; with the goal-only reading it is guided instead (C-13). A question
            # asking which actions to take is read as clear by the clarity call, so it is declined (T43).
            return self._audit(self._decline(turn.words, plan, trace, started, previous))
        if guided or goal_opener:
            return self._guide(question, turn, plan, pending, trace, started)
        if (plan.kind == "clarify" and plan.clarity == "partly_clear" and pending is None and plan.task != "briefing"
                and plan.clarify_question not in PLACE_QUESTIONS and plan.clarify_slot is None
                and (plan.places or plan.state)):
            # (A briefing's own focus question is kept: journey J3-20, 2026-12-12; so is a code-built site question:
            # answering without the unpublished candidate would drop it, W3-01.)
            # Partly clear: answer the most likely reading with the standard choices, then offer others (design §1).
            spec = nf.standard_spec(list(plan.places), plan.state, nf.group_of(plan.families))
            standard, _ = self.plan_from_spec(spec) if spec else (None, [])
            if standard is not None:
                trace.append({"step": "standard_plan", "task": standard.task, "clarity": "partly_clear"})
                standard.clarity = "partly_clear"
                plan = standard
        if plan.kind == "clarify":
            return self._clarify(original, plan, trace, started, turn)
        if plan.task == "briefing":
            return self._audit(self._briefing(turn.words, plan, trace, started))
        if plan.reexplain and plan.last_brief:
            return self._audit(self._reexplain(original, plan, trace, started))
        if plan.task == "rank" and len(plan.metrics) > 1 and not plan.conditions:
            # Several measures chosen for one ranking: one ranking each, none dropped (CHG-1177).
            return self._rank_each(original, turn.words, plan, trace, started)
        t0 = time.perf_counter()
        try:
            result = self._execute(plan)
        except (KeyError, ValueError, FileNotFoundError, OSError) as exc:
            return Answer("error", f"The analysis could not be completed: {exc}", plan=plan, trace=trace,
                          seconds=time.perf_counter() - started)
        trace.append({"step": "execute", "task": plan.task, "rows": len(result.rows),
                      "seconds": round(time.perf_counter() - t0, 2)})
        plan.analysis_method = result.method
        answer = self._answer(original, turn.words, plan, result, trace, started)
        if plan.clarity == "partly_clear" and pending is None and previous is None and answer.kind == "analysis":
            self._offer_readings(answer, plan)
        if plan.held_metrics and answer.kind == "analysis":
            self._offer_held_part(answer, plan)
        if plan.flood_substituted and answer.kind == "analysis":
            self._offer_flood_map(answer, plan)
        return self._audit(answer)

    def _rank_each(self, original: str, words: str, plan: Plan, trace: list, started: float) -> Answer:
        """One ranking per chosen measure, shown one after another (CHG-1177).

        A ranking orders places by one measure. When the measure step chose several (the user asked for "warm
        nights and peak humid heat"), the first used to be ranked and the rest silently dropped while "Based on"
        still named them. Each measure now gets its own ranking, run and written exactly as a one-measure
        ranking; the measures are never combined into one score (no overall ranking, ruling R-3).
        """
        parts: list[tuple[Any, Answer]] = []
        failed: list[str] = []
        for metric in plan.metrics:
            single = replace(plan, metrics=[metric])
            t0 = time.perf_counter()
            try:
                result = self._execute(single)
            except (KeyError, ValueError, FileNotFoundError, OSError) as exc:
                failed.append(f"{metric.name} could not be ranked: {exc}")
                continue
            trace.append({"step": "execute", "task": "rank", "metric": metric.slug, "rows": len(result.rows),
                          "seconds": round(time.perf_counter() - t0, 2)})
            single.analysis_method = result.method
            parts.append((metric, self._answer(original, words, single, result, trace, started)))
        if not parts:
            return Answer("error", "The analysis could not be completed: " + "; ".join(failed), plan=plan,
                          trace=trace, seconds=time.perf_counter() - started)
        first = parts[0][1]
        plan.computed_statistic = first.plan.computed_statistic if first.plan else plan.computed_statistic
        plan.analysis_method = first.plan.analysis_method if first.plan else None
        if len(parts) == 1:
            answer = first
            answer.plan = plan
        else:
            intro = (f"You asked about {len(parts)} measures, so here is a separate ranking for each. IRT does not "
                     "combine them into one score.")
            sections = [f"### {n}. {metric.name}\n\n{part.text}" for n, (metric, part) in enumerate(parts, 1)]
            # A note every ranking shares is shown once; a note of one ranking names its measure ("same 19 models").
            shared = set.intersection(*(set(part.notes) for _, part in parts))
            notes = list(dict.fromkeys(note if note in shared else f"{metric.name}: {note}"
                                       for metric, part in parts for note in part.notes))
            answer = replace(first, text="\n\n".join([intro, *sections]), plan=plan, notes=notes,
                             unverified_numbers=list(dict.fromkeys(n for _, part in parts
                                                                   for n in part.unverified_numbers)))
        answer.notes = answer.notes + failed
        answer.tables = [part.table for _, part in parts if part.table]
        answer.table = answer.tables[0] if answer.tables else None
        answer.trace = trace
        answer.seconds = time.perf_counter() - started
        answer = self._audit(answer)
        for table in answer.tables[1:]:
            table["source"] = answer.table.get("source") if answer.table else None
        return answer

    @property
    def site_locator(self) -> "SiteLocator":
        """Point-in-block placement on the published block geometry, built on first use (C-07)."""
        if self._site_locator is None:
            self._site_locator = SiteLocator(self.sources.block_geometry_files(), self.planner.blocks())
        return self._site_locator

    def _refuse_unplaced_sites(self, plan: Plan, trace: list) -> Plan:
        """When no site the user gave falls inside a published block, decline honestly (C-07, wave 3)."""
        trace.append({"step": "sites", "placed": [p.sentence() for p in plan.site_placements]})
        if any(p.place is not None for p in plan.site_placements) or plan.places:
            return plan
        refusal = Plan("unsupported", task="unsupported", unsupported_category="site_outside_coverage",
                       unsupported_reason="; ".join(p.sentence() for p in plan.site_placements))
        refusal.site_placements = plan.site_placements
        return refusal

    def _route_term(self, plan: Plan, previous: Optional[Plan], trace: list) -> Plan:
        """A question about what an IRT term or a measure means goes to its reviewed explanation (C-14a, CHG-1147).

        The model's term reading (from the clarity call) decides; code only routes: a known term to the
        technical-note explanation, a measure definition to the method record of the measure in the plan or,
        for a follow-up, of the previous answer's measure.
        """
        term = None if plan.reexplain else plan.term_reading
        if plan.kind == "analysis" and set(plan.follow_up_changes) & {"scenario", "period", "comparison", "place"}:
            term = None  # the task step read a change of scenario, period or place: a request for results (J3-03)
        if (plan.kind == "analysis" and plan.task != "method"
                and (plan.places or plan.state or plan.scope_district or plan.site_placements)):
            # The task step planned results for a place or area: a term in the question ("average across all climate
            # models", "moderate emissions") is wording, not a question about the term (CHG-1168). Measured
            # 2026-12-18: Qwen 3.8 27B's clarity reading flagged such terms and 16 regression questions got the
            # term's explanation instead of the data. The scenario and statistic are still explained under Based on.
            term = None
        if term in terms.TERMS and not (plan.task == "method" and plan.method_subject == "irt_term"):
            trace.append({"step": "term", "term": term, "replaces": plan.task})
            return Plan("analysis", task="method", method_subject="irt_term", method_term=term, term_reading=term)
        if term == "measure_definition" and not (plan.task == "method" and plan.method_subject == "published_metric"
                                                 and plan.metrics):
            metrics = list(plan.metrics) or (list(previous.metrics) if previous is not None else [])
            if metrics:
                trace.append({"step": "term", "term": term, "replaces": plan.task,
                              "metrics": [m.slug for m in metrics]})
                return Plan("analysis", task="method", method_subject="published_metric", metrics=metrics[:4],
                            term_reading=term)
        return plan

    # ----- C-13 need-finding (CHG-1145) ---------------------------------------------------------
    def _coastal(self, places: list[Place]) -> bool:
        """True when sea-level rise is published for every place given (coastal places)."""
        slug = "relative_sea_level_change_mm"
        if not places or slug not in self.catalogue:
            return False
        column = self.catalogue[slug].column(DEFAULTS["scenario"], DEFAULTS["period"], DEFAULTS["statistic"])
        for place in places:
            try:
                frame = self.reader.master(slug, place.state, level=place.level)
            except (FileNotFoundError, KeyError):
                return False
            row = frame[frame[place.key_column] == place.key]
            if row.empty or column not in row or pd.isna(row.iloc[0][column]):
                return False
        return True

    def _offer_readings(self, answer: Answer, plan: Plan) -> None:
        """Partly clear question: offer two or three other runnable readings after the answer (design §3)."""
        readings = [r for r in nf.alternative_readings(plan) if self.plan_is_runnable(r["maps_to"])]
        if not readings:
            return
        answer.alternative_readings = readings
        answer.text += "\n\n**Other ways to read your question**\n" + "\n".join(f"- {r['label']}" for r in readings)

    @staticmethod
    def _name_limits(answer: Answer) -> None:
        """Name what IRT cannot tell for the kind of answer (C-09 limits, product_direction.md 4.3 and 4.5).

        One rule for every answer, by what it is about: sites and place answers on rain, river flooding or sea
        level cannot see local drainage or differences inside a block; sites also not their design; a ranking or
        screen chosen for a programme cannot weigh who is affected or local capacity; a site memo also has no
        design values. Limits the answer names already are kept; new ones get a short visible line.
        """
        plan = answer.plan
        if plan is None or answer.kind not in ("analysis", "briefing"):
            return
        wanted: list[str] = []
        families = {CARDS_BY_SLUG[m.slug].family for m in plan.metrics if m.slug in CARDS_BY_SLUG}
        if plan.site_placements:
            wanted += ["local_drainage", "within_block_variation", "site_design"]
        if plan.places and (families & FLOOD_FAMILIES or plan.all_hazards or plan.task == "profile"):
            wanted += ["local_drainage", "within_block_variation"]
        template = (answer.briefing or {}).get("template")
        if plan.task in ("rank", "screen") or template == "shortlist_note":
            wanted.append("social_criteria")
        if template == "site_memo":
            wanted += ["local_drainage", "within_block_variation", "site_design", "design_values"]
        new = [w for w in dict.fromkeys(wanted) if w not in answer.cannot_tell]
        if not new:
            return
        answer.cannot_tell += new
        if answer.kind == "analysis":
            answer.text += "\n\n**What IRT cannot tell**\n" + "\n".join(f"- {LIMIT_LINES[w]}" for w in new)

    def _offer_flood_map(self, answer: Answer, plan: Plan) -> None:
        """Offer the present-day river-flood map after a rainfall answer stood in for river flooding (D2, S3).

        The map has no single-place view, so the offer ranks the districts of the place's state by the share of
        area flooded in a 1-in-100-year river flood, which shows where the place stands today.
        """
        state = plan.places[0].state if plan.places else plan.state
        slug = "jrc_flood_extent_rp100"
        if not state or slug not in self.catalogue:
            return
        spec = {"task": "rank", "metrics": [slug], "places": [], "state": state, "level": "district",
                "period": None, "scenario": None}
        if not self.plan_is_runnable(spec):
            return
        reading = {"label": f"Show today's river-flood map for {state}", "changes": ["hazard_detail"], "maps_to": spec}
        answer.alternative_readings = [reading, *answer.alternative_readings][:3]

    def _offer_held_part(self, answer: Answer, plan: Plan) -> None:
        """Offer the other part of a request mixing a flood snapshot with a projection (user decision 2026-12-13)."""
        reading = nf.held_part_reading(plan)
        if reading is None or not self.plan_is_runnable(reading["maps_to"]):
            return
        answer.alternative_readings = [reading, *[r for r in answer.alternative_readings
                                                  if r["maps_to"] != reading["maps_to"]]][:3]
        answer.text += ("\n\nThe river-flood map is a present-day snapshot and cannot be shown in the same table "
                        f"as projected measures, so this answer covers one part. **{reading['label']}** answers the other.")

    def _guide(self, question: str, turn: Turn, plan: Plan, pending: Optional[Pending], trace: list,
               started: float) -> Answer:
        """A goal-only conversation: one guided question per turn, at most three, then the answer (design §1, §3).

        The model reads clarity and the purpose; code decides the slot from what is settled, builds the options
        from published choices and answers with the standard choices once nothing is left to ask, the limit is
        reached, or the user asks to be shown something.
        """
        guided = pending is not None and pending.guided
        places = list(plan.places) or (list(pending.places) if guided else [])
        state = plan.state or (pending.state if guided else None)
        group = (nf.group_of(plan.families) or (nf.group_of_metric(plan.metrics[0].slug) if plan.metrics else None)
                 or (nf.GROUPS_BY_KEY.get(pending.group) if guided and pending.group else None))
        asked = list(pending.asked_slots) if guided else []
        # The opener's purpose wins: on a reply the reading can echo the planner's own instruction text (grade
        # 2026-12-12: "Your aim: return the plan").
        need = (pending.need if guided and pending.need else None) or plan.need
        period_choice = plan.origins.get("period") if plan.kind == "analysis" else None
        horizon_set = period_choice is not None and period_choice.origin != DEFAULT
        known = bool(places or state)
        slot = nf.next_slot(places, state, group, horizon_set, asked)
        first_turn = not guided
        wants_question = first_turn or plan.kind == "clarify" or plan.clarity == "goal_only"
        if plan.clarity == "show_me" and known:
            wants_question = False
        if not known:
            slot, wants_question = "place", True
        trace.append({"step": "guide", "slot": slot, "asked": asked, "wants_question": wants_question,
                      "clarity": plan.clarity})
        if wants_question and slot and (len(asked) < nf.MAX_QUESTIONS or not known):
            return self._guided_question(question, turn, plan, pending, slot, places, state, group, need, trace,
                                         started)
        answer_plan = plan if plan.kind == "analysis" and plan.task != "briefing" and plan.clarity != "show_me" else None
        if answer_plan is None:
            spec = nf.standard_spec(places, state, group, plan.period if horizon_set else None)
            answer_plan, _ = self.plan_from_spec(spec, ("horizon",) if horizon_set else ()) if spec else (None, [])
            if answer_plan is None:
                return self._clarify(turn.pending_question or question, plan, trace, started, turn)
            trace.append({"step": "standard_plan", "task": answer_plan.task})
        answer_plan.need = need
        return self._guided_answer(question, turn, answer_plan, pending, trace, started)

    def _guided_question(self, question: str, turn: Turn, plan: Plan, pending: Optional[Pending], slot: str,
                         places: list[Place], state: Optional[str], group: Optional["nf.HazardGroup"],
                         need: Optional[str], trace: list, started: float) -> Answer:
        """One guided question with code-built, runnable options; 'just show me' once a place is known."""
        period = plan.period if plan.kind == "analysis" else None
        options = [o for o in nf.build_options(slot, places, state, group, self._coastal(places), period)
                   if o["free_text"] or self.plan_is_runnable(o["maps_to"])]
        show_me = nf.show_me_option(places, state, group, period) if (places or state) else None
        if show_me is not None and self.plan_is_runnable(show_me["maps_to"]):
            options.append(show_me)
        asked = nf.question_text(slot, group)
        text = asked + "".join(f"\n  {n}. {o['label']}" for n, o in enumerate(options, 1))
        clarify_plan = Plan("clarify", places=places, state=state, families=list(plan.families), clarity="goal_only",
                            need=need, clarify_question=asked, clarify_options=[o["label"] for o in options])
        guided = pending is not None and pending.guided
        conversation = f"{pending.question}\n{question}" if guided else (turn.pending_question or question)
        follow = Pending(conversation, clarify_plan, text, guided=True,
                         asked_slots=(list(pending.asked_slots) if guided else []) + [slot], places=places,
                         state=state, group=group.key if group else None, need=need, options=options)
        return Answer("clarify", text, plan=clarify_plan, trace=trace, seconds=time.perf_counter() - started,
                      pending=follow, options=options, question_slot=slot, mode="guided_question")

    def _guided_answer(self, question: str, turn: Turn, plan: Plan, pending: Optional[Pending], trace: list,
                       started: float) -> Answer:
        """The first answer of a goal-only conversation, opening with the understood need (design §3)."""
        t0 = time.perf_counter()
        try:
            result = self._execute(plan)
        except (KeyError, ValueError, FileNotFoundError, OSError) as exc:
            return Answer("error", f"The analysis could not be completed: {exc}", plan=plan, trace=trace,
                          seconds=time.perf_counter() - started)
        trace.append({"step": "execute", "task": plan.task, "rows": len(result.rows),
                      "seconds": round(time.perf_counter() - t0, 2)})
        plan.analysis_method = result.method
        original = (pending.question if pending is not None else None) or turn.pending_question or question
        answer = self._answer(original, turn.words, plan, result, trace, started)
        if answer.kind == "analysis":
            need = plan.need or (pending.need if pending is not None else None)
            answer.restate = nf.restatement(plan, need if need and not unsupported_claims(need) else None)
            answer.text = f"{answer.restate['text']}\n\n{answer.text}"
        return self._audit(answer)

    # ----- clarifications and declines --------------------------------------------------------
    def _clarify(self, original: str, plan: Plan, trace: list, started: float, turn: Optional[Turn] = None) -> Answer:
        """Ask the user; a reply to an earlier question keeps that question and reply for the next turn (CHG-1175)."""
        asked = plan.clarify_question or "Could you say a little more about what you need?"
        if unsupported_claims(asked):
            asked = "Which aspect matters most for your decision?"
        plan.clarify_question = self._readable(asked)
        plan.clarify_options = [self._readable(option) for option in plan.clarify_options]
        text = plan.clarify_question + "".join(f"\n  {n}. {o}" for n, o in enumerate(plan.clarify_options, 1))
        answer = Answer("clarify", text, plan=plan, trace=trace, seconds=time.perf_counter() - started,
                        pending=Pending(original, plan, text, replies=chain_replies(turn)))
        if plan.clarify_slot == "site":
            # A location for a name that is not published: typed by the user, never picked from guessed blocks.
            answer.question_slot = "site"
            answer.options = [{"label": "Type the location (coordinates or block)", "slot": "site", "maps_to": {},
                               "free_text": True}]
            answer.sites = named_site_records(plan.places) + [
                {"label": name, "input": "name", "lat": None, "lon": None, "state": None, "district": None,
                 "block": None, "status": "needs_location"} for name in plan.unplaced_names]
        return answer

    def _decline(self, words: str, plan: Plan, trace: list, started: float, previous: Optional[Plan] = None) -> Answer:
        """Decline with a code-written reason and what IRT can show instead (C-13 step 5).

        Advice about one place attaches its headline profile; otherwise one-tap readings built from the
        question's places and hazard (or the previous answer's) are offered as ``alternative_readings``.
        """
        answer = self._decline_text(words, plan, trace, started)
        if answer.table is None:
            offers = [o for o in nf.decline_offers(plan, previous) if self.plan_is_runnable(o["maps_to"])]
            if offers:
                answer.alternative_readings = offers
                answer.text += "\n\n**What I can show instead**\n" + "\n".join(f"- {o['label']}" for o in offers)
        return answer

    def _decline_text(self, words: str, plan: Plan, trace: list, started: float) -> Answer:
        """The decline itself: a code-written reason; advice about one place attaches its headline profile."""
        category = plan.unsupported_category or "other"
        reason = DECLINE_REASONS.get(category)
        if reason is None or category == "missing_metric" and plan.unsupported_reason:
            detail = self._readable(plan.unsupported_reason or "").strip().rstrip(".")
            reason = (f"{detail}." if detail and not unsupported_claims(detail) and category == "missing_metric"
                      else f"This is outside what I can answer from the published data: {detail}." if detail
                      and not unsupported_claims(detail) else GENERIC_DECLINE)
        text = reason
        if category == "advice":
            if len(plan.places) == 1:
                profile_plan = Plan("analysis", task="profile", places=plan.places, scenario=plan.scenario,
                                    period=plan.period, statistic=plan.statistic, origins=dict(plan.origins))
                t0 = time.perf_counter()
                result = self._execute(profile_plan)
                trace.append({"step": "execute", "task": "profile (advice decline)", "rows": len(result.rows),
                              "seconds": round(time.perf_counter() - t0, 2)})
                if result.rows:
                    text += (f"\n\nThe table below shows the published hazard data for {plan.places[0].label}. It "
                             "describes climate hazards only: projections cannot show how many people may be harmed "
                             "or which interventions would work.\n\n" + evidence.ADVICE_POINTERS)
                    return Answer("unsupported", text, plan=plan, trace=trace,
                                  table={"title": result.title, "columns": result.columns, "rows": result.rows},
                                  notes=self._disclosures(profile_plan, result, words),
                                  seconds=time.perf_counter() - started)
            text += "\n\n" + evidence.ADVICE_POINTERS
        else:
            text += ("\n\nI can profile a place's climate hazards, rank or compare places on a published indicator, "
                     "compare periods or scenarios, screen districts on conditions you set, and check whether "
                     "climate models agree.")
        return Answer("unsupported", text, plan=plan, trace=trace, seconds=time.perf_counter() - started)

    @staticmethod
    def _chosen_option(reply: str, pending: Pending) -> str:
        """Turn a numbered reply ("2", "option 2") into the option it chose."""
        match = re.fullmatch(r"\s*(?:option\s*)?(\d+)\s*\.?\s*", reply, re.IGNORECASE)
        options = pending.plan.clarify_options
        if match and 1 <= int(match.group(1)) <= len(options):
            return options[int(match.group(1)) - 1]
        return reply

    # ----- briefing (CHG-1111, C-05) -----------------------------------------------------------
    _HEAT_FAMILIES = frozenset({"daytime heat", "night-time heat", "humid heat", "workplace heat stress", "heatwaves",
                                "average temperature"})

    def _briefing_focus(self, plan: Plan) -> tuple[str, list[tuple[str, MetricEntry]]]:
        """``("heat" | "all", headline hazards)``: any heat family gives the heat rows (template §2)."""
        headlines = [(hazard, self.catalogue[slugs[0]]) for hazard, slugs in PROFILE_HEADLINES
                     if slugs[0] in self.catalogue]
        families = set(plan.families)
        if families and families <= self._HEAT_FAMILIES:  # heat only; "all hazards" lists every family
            heat = [(h, e) for h, e in headlines if CARDS_BY_SLUG.get(e.slug) and
                    CARDS_BY_SLUG[e.slug].family in self._HEAT_FAMILIES]
            return "heat", heat
        named = [(h, e) for h, e in headlines if CARDS_BY_SLUG.get(e.slug) and CARDS_BY_SLUG[e.slug].family in families]
        return ("all", headlines) if not named or len(named) == len(headlines) else ("selected", named)

    def _period_range(self, entry: MetricEntry, place: Any, scenario: str, period: str) -> tuple[Optional[float], Optional[float]]:
        """Lowest and highest model average over a period for one place, where per-model series exist."""
        if not entry.has_yearly_models or entry.is_snapshot:
            return None, None
        try:
            means = ops.period_model_means(self.reader.yearly_models(entry.slug, place), "district_key", scenario, period)
        except (KeyError, ValueError, OSError):
            return None, None
        spread = ops.model_spread(means)
        if spread is None:
            return None, None
        return round(spread.low, ops.DISPLAY_DECIMALS), round(spread.high, ops.DISPLAY_DECIMALS)

    def _briefing(self, words: str, plan: Plan, trace: list, started: float) -> Answer:
        """Route a briefing to its template (wave 3), else gather the district briefing (template §2)."""
        source = plan.briefing_from
        if source is not None and source.task in ("rank", "screen"):
            return self._shortlist_note(words, plan, source, trace, started)
        if len(plan.places) >= 2:
            return self._site_memo(words, plan, trace, started)
        if plan.audience == "personal" and plan.places:
            return self._citizen_card(words, plan, trace, started)
        if plan.places and plan.places[0].level == "block":
            # A block has no district briefing: the card is its one-place write-up.
            return self._citizen_card(words, plan, trace, started)
        return self._district_briefing(words, plan, trace, started)

    def _briefing_root(self) -> Path:
        return Path(os.environ.get("IRT_ASSISTANT_BRIEFING_DIR") or Path.cwd() / "outputs" / "briefings")

    def _family_answer(self, doc: "bf.FamilyDoc", focus: str, intro: str, plan: Plan, trace: list,
                       started: float, words: str) -> Answer:
        """Save a wave 3 document and answer with its summary and files (C-05)."""
        try:
            paths = bf.save(doc, self._briefing_root())
        except OSError as exc:
            return Answer("error", f"The document could not be saved: {exc}", plan=plan, trace=trace,
                          seconds=time.perf_counter() - started)
        kinds = "a web page (HTML) and a spreadsheet (CSV)" if "csv" in paths else "a web page (HTML)"
        text = intro + "\n\n" + "\n".join(f"- {s}" for s in doc.summary) + f"\n\nIt is saved as {kinds} in your briefings folder."
        lead = self._lead(words, plan)
        if lead:
            text += "\n\n**Based on**\n" + "\n".join(f"- {line}" for line in lead)
        return Answer("briefing", text, plan=plan, trace=trace, seconds=time.perf_counter() - started,
                      briefing=doc.info(paths, focus), resolution_note=BLOCK_NOTE if plan.level == "block" else None)

    def _site_memo(self, words: str, plan: Plan, trace: list, started: float) -> Answer:
        """Two to five places or sites written up as a site comparison memo (wave 3, C-05 with C-08/C-09)."""
        places = plan.places[:5]
        builder = self.fingerprint
        table = builder.build(places, scenario=plan.scenario, period=plan.period, statistic=plan.statistic)
        lines = fp.comparison_lines(table, builder.order_agreement(table))
        placements = plan.site_placements
        doc = bf.site_memo(table=table, comparison=lines, sites=[p.site.name for p in placements],
                           placements=[p.sentence() + "." for p in placements] or [p.label for p in places],
                           same_block=same_block_notes(placements), when=selection_words(plan.scenario, plan.period),
                           data_version=f"processed_optimised schema {self.sources.bundle_version or 'unknown'}",
                           cannot_tell=fp.CANNOT_TELL, notes=list(table.notes))
        trace.append({"step": "execute", "task": "site_memo", "places": len(places)})
        focus = "all_hazards"
        return self._family_answer(doc, focus, f"Your site comparison memo for {len(places)} places is ready.", plan,
                                   trace, started, words)

    def _shortlist_note(self, words: str, plan: Plan, source: Plan, trace: list, started: float) -> Answer:
        """The earlier ranking or screen written up as a shortlist note (wave 3, C-05 with C-06)."""
        rerun = replace(source, scenario=plan.scenario, period=plan.period, statistic=plan.statistic,
                        origins=dict(plan.origins))
        if rerun.task == "rank" and rerun.conditions:
            # Every block that meets the user's condition, with the count: no top N the user did not ask for
            # (user decision 2026-12-13; ruling 2). Stability is then model-by-model on the condition.
            rerun = replace(rerun, limit=SHORTLIST_ALL)
        result = self._execute(rerun)
        if rerun.task == "rank" and rerun.conditions:
            self._condition_stability(rerun, result)
        stability = result.coverage.get("shortlist_stability") or {}
        models = stability.get("models")
        stab_lines = ([f"{stability.get('shortlisted_in_every_model', 0)} of {stability.get('shortlisted_comparable', 0)} "
                       f"listed places are on the list in all {models} climate models; the table counts how many models "
                       "select each place."] if models else
                      ["Stability across models could not be computed for this list (the measure has no per-model values)."])
        metric = rerun.metric
        criteria = [f"Measure: {metric.name}." if metric else "Measures: as in the screen.",
                    f"Period and scenario: {selection_words(rerun.scenario, rerun.period)}.",
                    *[f"Condition: {m.name} {c.describe()}." for m, c in rerun.conditions]]
        value_key = next((k for k in (result.columns or []) if k not in ("rank", "block", "district", "state")), None)
        justification = [f"{r.get('block') or r.get('district')}: {value_key} {r.get(value_key)}" for r in result.rows
                         if value_key]
        qualifying = result.coverage.get("units_qualifying")
        if rerun.conditions and qualifying is not None:
            justification.insert(0, f"{qualifying} {rerun.level}s meet the condition; all {qualifying} are listed, "
                                    "highest first.")
        scope = (f"blocks of {rerun.scope_district} district" if rerun.scope_district else
                 f"{rerun.level}s in {rerun.state or 'India'}")
        doc = bf.shortlist_note(rows=result.rows, criteria=criteria, stability=stab_lines, justification=justification,
                                scope=scope, when=selection_words(rerun.scenario, rerun.period),
                                data_version=f"processed_optimised schema {self.sources.bundle_version or 'unknown'}",
                                notes=[result.method, *result.notes])
        trace.append({"step": "execute", "task": "shortlist_note", "rows": len(result.rows)})
        focus = metric.slug if metric else "screen"
        answer = self._family_answer(doc, focus, f"Your shortlist note on {scope} is ready.", plan, trace, started, words)
        answer.stability = stability or None
        answer.count_meeting = result.coverage.get("units_qualifying")
        return answer

    def _citizen_card(self, words: str, plan: Plan, trace: list, started: float) -> Answer:
        """One place for the public: three plain sentences, one chart, where to find official advice (wave 3)."""
        place = plan.places[0]
        group = nf.group_of(plan.families) or nf.GROUPS_BY_KEY["rain"]
        entry = self.catalogue[plan.metrics[0].slug] if plan.metrics and not plan.metrics[0].is_snapshot else \
            self.catalogue[group.headline]
        frame = self.reader.master(entry.slug, place.state, level=place.level)
        row = frame[frame[place.key_column] == place.key]

        def value(scenario: str, period: str) -> Optional[float]:
            column = entry.column(scenario, period, plan.statistic)
            if row.empty or column not in row:
                return None
            number = pd.to_numeric(row.iloc[0][column], errors="coerce")
            return round(float(number), ops.DISPLAY_DECIMALS) if np.isfinite(number) else None

        base, future = value(DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]), value(plan.scenario, plan.period)
        name, units = nf.lower_first(entry.name), _units(entry)
        when = selection_words(plan.scenario, plan.period)
        where = place.block + " block" if place.block else place.district
        sentences = []
        if base is not None and future is not None:
            direction = fp.direction_words(future, base, units).replace("the same as", "about the same as")
            sentences.append(f"In {where}, the {name} is projected at about {future:g} {units} a year in {when}, "
                             f"{direction} about {base:g} {units} in 1990-2010.")
        else:
            sentences.append(f"IRT has no published value of the {name} for {where}.")
        increase = total = None
        if entry.has_yearly_models:
            try:
                agreement = ops.model_agreement(self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                                period=plan.period, baseline_period=DEFAULTS["baseline_period"],
                                                units=units, metric_label=entry.name, place_label=place.label)
                increase, total = agreement.facts.get("models_increase"), agreement.facts.get("models_total")
            except (KeyError, ValueError, OSError):
                pass
        sentences.append(f"{increase} of {total} climate models show an increase." if total else
                         "How many climate models agree could not be worked out here.")
        sentences.append("These are climate-model projections for the whole area, not a forecast for your street.")
        points = [brief.TrendPoint("1990-2010", base, None, None)] + [
            brief.TrendPoint(period, value(plan.scenario, period), None, None) for period in ("2020-2040", "2040-2060", "2060-2080")]
        trend = brief.Trend(group.label, entry.name, units, points, increase, total)
        resolution = (BLOCK_NOTE if place.level == "block" else
                      "Values are for the whole district, not for your street or neighbourhood.")
        doc = bf.citizen_card(place=place, sentences=sentences, trend=trend, when=when, resolution=resolution)
        trace.append({"step": "execute", "task": "citizen_card", "metric": entry.slug})
        answer = self._family_answer(doc, group.key if group.key != "rain" else "flooding",
                                     f"Your card for {where} is ready to share.", plan, trace, started, words)
        answer.resolution_note = resolution
        return answer

    def _district_briefing(self, words: str, plan: Plan, trace: list, started: float) -> Answer:
        """Gather the district briefing from computed results, write the files and answer (template §2)."""
        t0 = time.perf_counter()
        place = plan.places[0]
        focus, headlines = self._briefing_focus(plan)
        frames: dict[str, Any] = {}
        profile: list[brief.ProfileRow] = []
        for hazard, entry in headlines:
            try:
                frame = frames.setdefault(entry.slug, self.reader.master(entry.slug, place.state))
            except FileNotFoundError:
                continue
            match = frame[frame["district_key"] == place.key]
            row = match.iloc[0] if not match.empty else None

            def value(scenario: str, period: str) -> Optional[float]:
                column = entry.column(scenario, period, plan.statistic) if not entry.is_snapshot else None
                if row is None or column is None or column not in row.index:
                    return None
                number = pd.to_numeric(pd.Series([row[column]]), errors="coerce").iloc[0]
                return round(float(number), ops.DISPLAY_DECIMALS) if np.isfinite(number) else None

            reference = value(DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"])
            near, future = value(plan.scenario, "2020-2040"), value(plan.scenario, plan.period)
            change = round(future - reference, ops.DISPLAY_DECIMALS) if None not in (future, reference) else None
            relative = (round(100.0 * change / reference, ops.DISPLAY_DECIMALS)
                        if change is not None and abs(reference) >= 1 and ops.relative_change_allowed(entry.units)
                        else None)
            low, high = self._period_range(entry, place, plan.scenario, plan.period)
            note = PROFILE_ROW_NOTES.get(entry.slug, "")
            if future is None and entry.slug in PROFILE_BLANK_NOTES:
                note = PROFILE_BLANK_NOTES[entry.slug]
            profile.append(brief.ProfileRow(hazard, entry.name, _units(entry), reference, near, future, change,
                                            relative, low, high, note))
        # Hotspot blocks: every heat measure, or the three hazards that change most (decision 2026-12-09).
        candidates = [r for r in profile if r.future is not None]
        if focus in ("all", "selected"):
            candidates = sorted((r for r in candidates if r.relative is not None), key=lambda r: -abs(r.relative))[:3]
        entries = {e.name: (h, e) for h, e in headlines}
        blocks: list[brief.BlockTable] = []
        for row in candidates:
            hazard, entry = entries[row.measure]
            if entry.slug not in self.block_catalogue or entry.is_snapshot:
                continue
            block_plan = Plan("analysis", task="rank", places=[place], state=place.state, level="block",
                              metrics=[entry], scenario=plan.scenario, period=plan.period, statistic=plan.statistic,
                              limit=500)  # every block of the district
            block_plan.scope_district = place.district
            try:
                ranked = self._rank(block_plan)
            except (KeyError, ValueError, FileNotFoundError, OSError):
                continue
            blocks.append(brief.BlockTable(hazard, entry.name, _units(entry), [
                (r["block"], r["value"], r.get("Model minimum"), r.get("Model maximum")) for r in ranked.rows]))
        # Trends: the one or two measures that change most, with model agreement.
        trends: list[brief.Trend] = []
        leading = sorted((r for r in profile if r.relative is not None), key=lambda r: -abs(r.relative))[:2]
        for row in leading:
            hazard, entry = entries[row.measure]
            frame = frames[entry.slug]
            match = frame[frame["district_key"] == place.key]
            ref_low, ref_high = self._period_range(entry, place, DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"])
            points = [brief.TrendPoint("1990-2010", row.reference, ref_low, ref_high)]
            for period in ("2020-2040", "2040-2060", "2060-2080"):
                column = entry.column(plan.scenario, period, plan.statistic)
                number = (pd.to_numeric(pd.Series([match.iloc[0][column]]), errors="coerce").iloc[0]
                          if not match.empty and column in match.columns else np.nan)
                low, high = self._period_range(entry, place, plan.scenario, period)
                points.append(brief.TrendPoint(period, round(float(number), ops.DISPLAY_DECIMALS)
                                               if np.isfinite(number) else None, low, high))
            increase = total = None
            if entry.has_yearly_models:
                try:
                    agreement = ops.model_agreement(
                        self.reader.yearly_models(entry.slug, place), scenario=plan.scenario, period=plan.period,
                        baseline_period=DEFAULTS["baseline_period"], units=_units(entry), metric_label=entry.name,
                        place_label=place.label)
                    increase, total = agreement.facts.get("models_increase"), agreement.facts.get("models_total")
                except (KeyError, ValueError, OSError):
                    pass
            trends.append(brief.Trend(hazard, entry.name, _units(entry), points, increase, total))
        data = brief.BriefingData(
            place_label=place.label, district=place.district, state=place.state, focus=focus,
            focus_label={"heat": "heat", "all": "all headline hazards"}.get(focus, ", ".join(h.lower() for h, _ in headlines)),
            scenario_words=SCENARIO_LABELS.get(plan.scenario, plan.scenario), period=plan.period,
            statistic=plan.statistic, selection_notes=self._lead(words, plan),
            data_version=f"processed_optimised schema {self.sources.bundle_version or 'unknown'}",
            produced=date.today(), profile=profile, blocks=blocks, trends=trends,
            sections=brief.SECTIONS_HEAT if focus == "heat" else brief.SECTIONS_ALL)
        root = Path(os.environ.get("IRT_ASSISTANT_BRIEFING_DIR") or Path.cwd() / "outputs" / "briefings")
        try:
            paths = brief.save(data, root)
        except OSError as exc:
            return Answer("error", f"The briefing could not be saved: {exc}", plan=plan, trace=trace,
                          seconds=time.perf_counter() - started)
        trace.append({"step": "execute", "task": "briefing", "rows": len(profile),
                      "seconds": round(time.perf_counter() - t0, 2)})
        summary = brief.summary_sentences(data)
        text = (f"Your briefing on {data.focus_label} for {data.district} district, {data.state} is ready.\n\n"
                + "\n".join(f"- {s}" for s in summary)
                + "\n\nThe briefing is saved as a web page (HTML) and a spreadsheet (CSV) in your briefings folder. "
                  "It says plainly that official guidance "
                  "is not included yet and that observed seasons are not shown.")
        lead = self._lead(words, plan)
        if lead:
            text += "\n\n**Based on**\n" + "\n".join(f"- {line}" for line in lead)
        table = {"title": f"{'Heat' if focus == 'heat' else 'Hazard'} profile for {place.label}",
                 "columns": ["hazard", "measure", "units", "1990-2010", "2020-2040", plan.period, "change"],
                 "rows": [{"hazard": r.hazard, "measure": r.measure, "units": r.units, "1990-2010": r.reference,
                           "2020-2040": r.near, plan.period: r.future, "change": r.change} for r in profile]}
        info = {"template": "district", "focus": {"heat": "heat", "all": "all_headline_hazards"}.get(focus, "selected_hazards"),
                "sections": list(data.sections), "formats": list(brief.FORMATS), "gaps_labelled": list(brief.GAPS),
                "files": {kind: str(path) for kind, path in paths.items()}}
        return Answer("briefing", text, table=table, plan=plan, notes=self._disclosures(plan, ops.OperationResult(
            "briefing", data.title, [], [], ""), words), trace=trace, seconds=time.perf_counter() - started,
            briefing=info)

    # ----- execution ---------------------------------------------------------------------------
    def _execute(self, plan: Plan) -> ops.OperationResult:
        task = plan.task
        if task == "profile":
            result = self._profile(plan)
            if plan.places and plan.places[0].level == "block":
                # One block or site: the fixed-order fingerprint sentences (ruling R-3, wave 3 C-08).
                try:
                    table = self.fingerprint.build(plan.places[:1], scenario=plan.scenario, period=plan.period,
                                                   statistic=plan.statistic)
                    result.facts["fingerprint"] = table.structured("sentences")
                    result.facts["fingerprint_sentences"] = fp.single_place_sentences(table)
                except (KeyError, ValueError, FileNotFoundError, OSError):
                    pass
            return result
        if task == "method":
            if plan.method_subject == "irt_term":
                # C-14a: the reviewed explanation of an IRT term, or an honest 'none yet' (CHG-1146).
                text, explanation = terms.term_explanation(plan.method_term)
                sections = explanation["sections"]
                notes = ([f"Source: IRT Technical Guidance Note, §{', §'.join(sections)}."] if sections else [])
                return ops.OperationResult("method", "IRT term", [], [], "Reviewed explanations of IRT terms.",
                                           notes=notes, facts={"key_finding": text, "explanation": explanation})
            slugs = [m.slug for m in plan.metrics]
            text, citations = evidence.indicator_method(
                slugs, self.catalogue, subject=plan.method_subject or "published_metric",
                bundle_manifest=self.sources.manifest_path())
            explanation = None
            if (plan.method_subject or "published_metric") == "published_metric" and slugs:
                sections = [sec for slug in slugs for sec in terms.metric_sections(slug)]
                covered = all(terms.metric_sections(slug) for slug in slugs)
                explanation = ({"status": "reviewed", "sections": list(dict.fromkeys(sections))} if covered
                               else {"status": "no_reviewed_explanation", "sections": []})
                if not covered:
                    text = ("IRT has no reviewed explanation of how this measure is worked out yet, so I will not "
                            "improvise one. What is recorded about it:\n\n" + text)
            return ops.OperationResult("method", "Indicator method", [], [], "Reviewed calculation records.",
                                       notes=citations, facts={"key_finding": text, "explanation": explanation})
        if task == "daily":
            return execute_daily_query(self.daily, plan.daily_product, plan.places[0], plan.daily_query)
        if task == "rank":
            return self._rank(plan)
        if task == "screen":
            criteria = []
            for metric, condition in plan.conditions:
                frame = self._scoped_master(metric.slug, plan)
                heading = f"{metric.name} ({_units(metric)})"
                criteria.append((frame, metric.column(plan.scenario, plan.period, plan.statistic), heading, condition))
            result = ops.screen_metrics(criteria, level=plan.level)
            self._screen_stability(plan, result)
            return result
        if task == "compare_places" and plan.all_hazards:
            return self._all_hazards(plan)
        if task == "compare_places":
            return self._compare_places(plan)
        if task == "spatial_agreement":
            entry, baseline = plan.metric, DEFAULTS["baseline_period"]
            annual = self.reader.model_windows(entry.slug, state=plan.state, scenario=plan.scenario,
                                               period=plan.period, baseline_period=baseline)
            places = [p for p in self.places if plan.state is None or p.state == plan.state]
            units = "percentage points" if entry.units == "%" else _units(entry)
            return ops.spatial_agreement(annual, places, scenario=plan.scenario, period=plan.period,
                                         baseline_period=baseline, limit=plan.limit, metric_label=entry.name,
                                         units=units, higher_is_worse=entry.higher_is_worse,
                                         scope=plan.state or "India")
        entry, place = plan.metric, plan.places[0]
        if task == "compare_periods":
            frame = self.reader.master(entry.slug, place.state, level=place.level)
            matches = frame[frame[place.key_column] == place.key]
            if matches.empty:
                return ops.OperationResult("compare", f"{entry.label} for {place.label}", [], [], "",
                                           notes=[f"No published row for {place.label}."])
            if not plan.compare_period:
                # A future-only measure with its unrequested comparison dropped (S1, CHG-1162): one value.
                return ops.single_value(matches.iloc[0], entry.column(plan.scenario, plan.period, plan.statistic),
                                        label=selection_words(plan.scenario, plan.period), units=entry.units,
                                        place_label=place.label, metric_label=entry.name,
                                        blank_note=PROFILE_BLANK_NOTES.get(entry.slug))
            return ops.compare(matches.iloc[0], entry.column(plan.compare_scenario, plan.compare_period, plan.statistic),
                               entry.column(plan.scenario, plan.period, plan.statistic),
                               label_a=selection_words(plan.compare_scenario, plan.compare_period),
                               label_b=selection_words(plan.scenario, plan.period), units=entry.units,
                               place_label=place.label, metric_label=entry.name)
        if task == "threshold_crossing":
            return ops.threshold_crossing(self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                          threshold=plan.threshold.value, units=entry.units, metric_label=entry.name,
                                          place_label=place.label, comparator=plan.threshold.comparator)
        return ops.model_agreement(self.reader.yearly_models(entry.slug, place), scenario=plan.scenario,
                                   period=plan.period, baseline_period=DEFAULTS["baseline_period"], units=entry.units,
                                   metric_label=entry.name, place_label=place.label)

    def _profile(self, plan: Plan) -> ops.OperationResult:
        place = plan.places[0]
        baseline = (DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"])
        headlines, rows = [], {}
        for hazard, slugs in PROFILE_HEADLINES:
            for slug in slugs:
                entry = self.catalogue.get(slug)
                if entry is None:
                    continue
                headlines.append((hazard, entry))
                try:
                    frame = self.reader.master(slug, place.state, level=place.level)
                except FileNotFoundError:
                    rows[slug] = None
                    continue
                match = frame[frame[place.key_column] == place.key]  # a block place reads block masters
                rows[slug] = match.iloc[0] if not match.empty else None
        return ops.headline_profile(rows, headlines, scenario=plan.scenario, period=plan.period,
                                    statistic=plan.statistic, baseline=baseline, place_label=place.label,
                                    row_notes=PROFILE_ROW_NOTES, blank_notes=PROFILE_BLANK_NOTES,
                                    future_only_notes=FUTURE_ONLY_NOTES)

    def _rank(self, plan: Plan) -> ops.OperationResult:
        """Rank one metric on its published value; each place's model range from its own models (CHG-1347)."""
        metric, level, state = plan.metric, plan.level, plan.state
        if level == "block":
            metric = self.block_catalogue.get(metric.slug)
            if metric is None:
                raise ValueError(f"{plan.metric.name} has no block values")
        key = f"{level}_key"
        selection = (plan.scenario, plan.period, plan.statistic)
        column = metric.column(*selection)
        scope = f"{level}s in {state or 'India'}"
        areas = plan.rank_areas
        if areas:
            # CHG-1230: several states or districts pooled into one ranking (persona run 4: PD-04 western Odisha,
            # PD-08 coastal states took 8-21 calls and the model ordered the pieces itself).
            states = list(dict.fromkeys(a[0] for a in areas))
            parts = []
            for area_state in states:
                part = self.reader.master(metric.slug, area_state, level=level)
                named = [d for s_, d in areas if s_ == area_state and d]
                whole = any(s_ == area_state and not d for s_, d in areas)
                if named and not whole:
                    # A district ranks its blocks; at district level it is ranked itself (CHG-1347, review B43).
                    part = part[part[key].astype(str).isin(named) if level == "district"
                                else part[key].astype(str).str.startswith(tuple(f"{d}|" for d in named))]
                parts.append(part)
            frame = pd.concat(parts, ignore_index=True)
            frame = frame.drop_duplicates(subset=[key])
            scope = ("the named districts" if level == "district" and all(d for _, d in areas)
                     else f"{level}s in " + ", ".join(self._area_label(a) for a in areas))
            if frame.empty:
                raise ValueError("No published places in these areas")
        else:
            frame = self.reader.master(metric.slug, state, level=level).copy()
        if not areas and level == "block" and plan.scope_district and plan.places:
            # Blocks of one district: block keys are "state|district|block" (gap fix 2, C-06).
            district = plan.places[0]
            frame = frame[frame[key].astype(str).str.startswith(f"{district.key}|")]
            scope = f"blocks of {district.district} district, {district.state}"
            if frame.empty:
                raise ValueError(f"No published blocks for {district.label}")
        elif not areas and plan.places:
            frame = frame[frame[key].isin({p.key for p in plan.places})]
            scope = "the named districts"
        if frame[key].isna().any() or frame[key].duplicated().any():
            raise ValueError(f"Each {level} needs a unique administrative key")
        units = _units(metric)
        if plan.conditions:
            criterion, condition = plan.conditions[0]
            filter_frame = self._scoped_master(criterion.slug, plan)
            result = ops.rank_with_filter(
                frame, column, filter_frame, criterion.column(*selection), limit=plan.limit,
                higher_is_worse=metric.higher_is_worse, label=metric.name, units=units, scope_label=scope,
                filter_label=criterion.name, comparator=condition.comparator, threshold=condition.value,
                level=level, filter_units=_units(criterion))
            plan.computed_statistic = plan.statistic
            return result
        panel = pd.DataFrame()
        if metric.has_yearly_models and not plan.snapshot:
            try:
                annual = (pd.concat([self.reader.model_windows(metric.slug, state=s_, scenario=plan.scenario,
                                                               period=plan.period, level=level)
                                     for s_ in dict.fromkeys(a[0] for a in areas)], ignore_index=True) if areas
                          else self.reader.model_windows(metric.slug, state=state, scenario=plan.scenario,
                                                         period=plan.period, level=level))
                panel = ops.shortlist_model_levels(annual, candidates=pd.Index(frame[key]), level=level,
                                                   scenario=plan.scenario, period=plan.period)
            except (KeyError, ValueError, OSError):
                pass
        # CHG-1347 (review B3, rulings 2026-12-29 and 2027-01-01): places are ordered by their published value, which every
        # other tool shows. Before, a median over the models complete in every ranked place was ranked: it could rest on 2
        # models and differed from the published value in 181 of 1,529 rankings of a state's districts (31 December).
        published = frame.loc[np.isfinite(pd.to_numeric(frame[column], errors="coerce")), key]
        own = panel.reindex(published)  # each place's own models; a model missing a place is blank there
        counts = own.notna().sum(axis=1)
        details: dict[str, str] = {}
        if len(own.columns) and int(counts.max()) >= 2:
            ranged = own[counts >= 2]
            for name, values in (("_model_low", ranged.min(axis=1)), ("_model_high", ranged.max(axis=1))):
                frame[name] = frame[key].map(values.round(ops.decimals(units)))
            details = {"_model_low": "Model minimum", "_model_high": "Model maximum"}
        result = ops.rank(frame, column, limit=plan.limit, higher_is_worse=metric.higher_is_worse,
                          label=metric.name, units=units, scope_label=scope, details=details, level=level,
                          include_keys=True)
        plan.computed_statistic = plan.statistic
        if details and (plan.scope_district or (areas and level == "block")):
            # Ranking honesty (approved in the district briefing template, 2026-12-08): compare how far apart the
            # blocks the question is about are (the top N shown, at least two) with how far the models disagree
            # about a single block. All blocks would let one outlier hide a close race at the top (Cuttack).
            values = pd.to_numeric(frame[column], errors="coerce").dropna()
            top = values.sort_values(ascending=not metric.higher_is_worse).head(max(plan.limit, 2))
            widths = (frame["_model_high"] - frame["_model_low"]).dropna()
            if len(top) >= 2 and len(widths):
                result.facts["block_spread"] = round(float(top.max() - top.min()), ops.decimals(units))
                result.facts["block_spread_count"] = int(len(top))
                result.facts["typical_model_range"] = round(float(widths.median()), ops.decimals(units))
        result.notes.append(f"Ranking uses the published ensemble {plan.statistic}.")
        if details:
            shown = counts.reindex(result.facts["selected_keys"]).dropna().astype(int)
            low, high = (int(shown.min()), int(shown.max())) if len(shown) else (0, 0)
            result.method += (" Model minimum and maximum: each place's own climate models with every year of the "
                              "period.")
            result.notes.append(f"Each place's model range comes from its own {high} climate models." if low == high else
                                f"Each place's model range comes from its own climate models, {low} to {high} of them.")
            common = own.dropna(axis=1)  # models with a value in every ranked place
            if result.coverage["units_with_values"] > plan.limit and len(common.columns) >= AGREEMENT_MIN_MODELS:
                stability = ops.model_cutoff_membership(
                    common, selected=result.facts["selected_keys"], candidates=len(common),
                    limit=plan.limit, highest_first=metric.higher_is_worse, units=units)
                result.coverage["shortlist_stability"] = stability
                result.coverage["models_in_rank"] = len(common.columns)
                if stability.get("variable_membership"):
                    result.columns.append("Models selecting this place")
                    for row, unit in zip(result.rows, result.facts["selected_keys"]):
                        row["Models selecting this place"] = stability["selected_model_counts"].get(unit)
        return result

    def _area_label(self, area: tuple[str, Optional[str]]) -> str:
        """A ranking area in words: the state, or "<district> district (<state>)" (CHG-1230)."""
        state, district_key = area
        if not district_key:
            return state
        place = next((p for p in self.places if p.level == "district" and p.key == district_key), None)
        return f"{place.district} district ({state})" if place else district_key

    def _condition_stability(self, plan: Plan, result: ops.OperationResult) -> None:
        """Count how many models put each listed place through a filtered ranking's condition (shortlist note)."""
        keys = [str(k) for k in result.facts.get("selected_keys") or []]
        metric, condition = plan.conditions[0]
        if not keys or not metric.has_yearly_models:
            return
        key = f"{plan.level}_key"
        try:
            annual = self.reader.model_windows(metric.slug, state=plan.state, scenario=plan.scenario,
                                               period=plan.period, level=plan.level)
        except (KeyError, ValueError, OSError):
            return
        means = annual.groupby([key, "model"])["value"].mean().unstack("model")
        means.index = means.index.astype(str)
        stability = ops.screen_model_membership([(means, condition)], keys)
        if not stability:
            return
        result.coverage["shortlist_stability"] = stability
        result.columns.append("Models meeting the condition")
        for row, unit in zip(result.rows, keys):
            row["Models meeting the condition"] = stability["selected_model_counts"].get(unit)

    def _screen_stability(self, plan: Plan, result: ops.OperationResult) -> None:
        """Repeat the screen model by model and count how many models pass each qualifying place (wave 3 C-06)."""
        if not all(metric.has_yearly_models for metric, _ in plan.conditions):
            return
        key = f"{plan.level}_key"
        # CHG-1313: by state, district and block, not by name alone: the five district names two states share lost
        # their match ("244 of 469" beside 474 matches).
        place = ["state", "district", *(["block"] if plan.level == "block" else [])]
        met = {tuple(r[c] for c in place) for r in result.rows
               if str(r.get("Criteria met", "")).startswith(f"{len(plan.conditions)} of")}
        frame = self._scoped_master(plan.conditions[0][0].slug, plan)
        qualifying = [str(k) for k, *own in zip(frame[key], *(frame[c] for c in place)) if tuple(own) in met]
        per_metric = []
        try:
            for metric, condition in plan.conditions:
                annual = self.reader.model_windows(metric.slug, state=plan.state, scenario=plan.scenario,
                                                   period=plan.period, level=plan.level)
                means = annual.groupby([key, "model"])["value"].mean().unstack("model")
                per_metric.append((means, condition))
        except (KeyError, ValueError, OSError):
            return
        stability = ops.screen_model_membership(per_metric, qualifying)
        if stability:
            result.coverage["shortlist_stability"] = stability
            result.notes.append(f"Repeated model by model, {stability['shortlisted_in_every_model']} of "
                                f"{stability['shortlisted_comparable']} qualifying {plan.level}s pass in all "
                                f"{stability['models']} climate models.")

    def _scoped_master(self, slug: str, plan: Plan) -> pd.DataFrame:
        """A master at the plan's level for its state, narrowed to one district's blocks when the plan is scoped."""
        frame = self.reader.master(slug, plan.state, level=plan.level)
        if plan.level == "block" and plan.scope_district and plan.places:
            frame = frame[frame["block_key"].astype(str).str.startswith(f"{plan.places[0].key}|")]
        return frame

    def _all_hazards(self, plan: Plan) -> ops.OperationResult:
        """Two to five places on the hazard fingerprint: per hazard what differs and how sure (C-08/C-09, wave 3)."""
        builder = self.fingerprint
        table = builder.build(plan.places, scenario=plan.scenario, period=plan.period, statistic=plan.statistic,
                              extra_families=tuple(plan.families), groups=set(plan.fingerprint_groups) or None)
        lines = fp.comparison_lines(table, builder.order_agreement(table))
        when = selection_words(plan.scenario, plan.period)
        finding = (f"Hazard by hazard for {when} (each hazard on its own; they are never added together):\n"
                   + "\n".join(f"- {line}" for line in lines) + f"\n\n{fp.CANNOT_TELL}")
        if len({p.key for p in plan.places}) < len(plan.places):
            finding += " Some of these sites are in the same block, so they share every value."
        columns = ["place", *(hazard for hazard, _, _ in table.columns)]
        return ops.OperationResult("compare_places", "Hazard fingerprint", columns, table.rows(),
                                   "Fingerprint (ruling R-3): " + " ".join(table.notes),
                                   coverage={"places": len(plan.places), "hazards": len(table.columns)},
                                   notes=list(table.notes),
                                   facts={"key_finding": finding, "fingerprint": table.structured("table"),
                                          "cannot_tell": list(fp.CANNOT_TELL_IDS)})

    @property
    def fingerprint(self) -> "fp.FingerprintBuilder":
        """The fingerprint builder, created on first use (band edges are cached in it)."""
        if self._fingerprint is None:
            self._fingerprint = fp.FingerprintBuilder(self.reader, self.catalogue)
        return self._fingerprint

    def _compare_places(self, plan: Plan) -> ops.OperationResult:
        """Each chosen metric for each named place, with matched-model differences for two places."""
        if plan.with_reference:
            return self._compare_places_with_reference(plan)
        places, selection = plan.places, (plan.scenario, plan.period, plan.statistic)
        columns = ["indicator", "units", *(place.label for place in places)]
        rows, paired_counts = [], 0
        # CHG-1351 (review B8): the model counts are named by block or district; two blocks of Nagpur were both "models
        # higher in Nagpur", and the second count replaced the first. Full labels when the short names are the same.
        short = [place.block or place.district for place in places]
        short = short if len(set(short)) == len(short) else [place.label for place in places]
        for metric in plan.metrics:
            column, places_shown = metric.column(*selection), ops.decimals(metric.units)
            values = []
            for place in places:
                frame = self.reader.master(metric.slug, place.state, level=place.level)
                series = (frame.loc[frame[place.key_column].eq(place.key), column] if column in frame
                          else pd.Series([]))
                value = pd.to_numeric(series, errors="coerce").iloc[0] if len(series) == 1 else np.nan
                values.append(round(float(value), places_shown) if np.isfinite(value) else None)
            row = dict(zip(columns, (metric.name, _units(metric), *values)))
            if len(places) == 2 and metric.has_yearly_models and not plan.snapshot:
                try:
                    annual = pd.concat([self.reader.model_windows(metric.slug, state=state, scenario=plan.scenario,
                                                                  period=plan.period, level=places[0].level)
                                        for state in dict.fromkeys(p.state for p in places)], ignore_index=True)
                    levels = ops.paired_place_levels(annual, places=places, scenario=plan.scenario, period=plan.period)
                except (KeyError, ValueError, OSError):
                    levels = pd.DataFrame()
                if len(levels.columns) >= 2:
                    differences = levels.iloc[0] - levels.iloc[1]
                    spread = ops.model_spread(differences)
                    higher = int(differences.round(places_shown).gt(0).sum())
                    lower = int(differences.round(places_shown).lt(0).sum())
                    row.update({"median paired difference": round(spread.median, places_shown),
                                "model difference range": f"{spread.low:.{places_shown}f} to {spread.high:.{places_shown}f}",
                                "matched models": spread.count, f"models higher in {short[0]}": higher,
                                f"models higher in {short[1]}": lower})
                    paired_counts += 1
            rows.append(row)
        all_columns = list(dict.fromkeys(name for row in rows for name in row))
        rows = [{name: row.get(name) for name in all_columns} for row in rows]
        complete = [row for row in rows if all(row[p.label] is not None for p in places)]
        findings = []
        for row in complete:
            values = {p.label: row[p.label] for p in places}
            top = max(values.values())
            # CHG-1351 (review B8): every place with the highest value; "Ernakulam is highest at 0 days/year" was written
            # when Ernakulam and Chennai both had 0. Equal means equal at the shown decimals, as in rankings.
            leaders = [label for label, value in values.items() if value == top]
            if len(leaders) == len(values):
                findings.append(f"{row['indicator']}: " + (" and ".join(leaders) if len(leaders) == 2
                                                            else f"all {len(leaders)} places")
                                + f" are equal at {top:g} {row['units']}")
            elif len(leaders) > 1:
                findings.append(f"{row['indicator']}: {' and '.join(leaders)} tie for highest at {top:g} {row['units']}")
            else:
                findings.append(f"{row['indicator']}: {leaders[0]} is highest at {top:g} {row['units']}")
        finding = (f"{len(complete)} of {len(rows)} indicators have values for every place. " + "; ".join(findings) + "."
                   if complete else "No chosen indicator had published values for every named place.")
        # CHG-1214: say which cells are missing, so a blank is not read as zero or as an oversight.
        missing = [f"{row['indicator']} for {p.label}" for row in rows for p in places if row[p.label] is None]
        return ops.OperationResult(
            "compare_places", "Published indicators by place", all_columns, rows,
            f"Same scenario, period and {plan.statistic} of the climate models for each place. For two places, paired "
            "differences subtract the second place from the first within each model.",
            coverage={"indicators_compared": len(complete), "indicators_requested": len(rows),
                      "indicators_with_paired_models": paired_counts},
            notes=[f"No published value: {'; '.join(missing)}."] if missing else [],
            facts={"key_finding": finding})

    def _compare_places_with_reference(self, plan: Plan) -> ops.OperationResult:
        """Each named place on each chosen metric: its 1990-2010 value, the selected future value and the change.

        CHG-1229 (persona run 4, PD-01 "all five plants against 1990-2010" took 10-15 change_over_time calls). One
        row per metric and place. A future-only metric (sea level, already a change from its own reference) and a
        present-day snapshot have no 1990-2010 value, so no change; the note says why. Matched-model differences
        are not computed here (compare_places without the reference gives them for two places).
        """
        baseline = (DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"])
        reference_label, future_label = baseline[1], plan.period
        columns = ["indicator", "units", "place", reference_label, future_label, "change"]
        rows, missing, notes, findings = [], [], [], []
        expected: dict[str, list[str]] = {}  # an expected blank (sea level inland) gets its reviewed reason

        def read(frame: pd.DataFrame, place: Place, column: str, units: str) -> Optional[float]:
            if column not in frame:
                return None
            series = frame.loc[frame[place.key_column].eq(place.key), column]
            value = pd.to_numeric(series, errors="coerce").iloc[0] if len(series) == 1 else np.nan
            return round(float(value), ops.decimals(units)) if np.isfinite(value) else None

        for metric in plan.metrics:
            future_column = metric.column(plan.scenario, plan.period, plan.statistic)
            no_reference = metric.is_snapshot or metric.slug in FUTURE_ONLY_NOTES
            parts = []
            for place in plan.places:
                frame = self.reader.master(metric.slug, place.state, level=place.level)
                future = read(frame, place, future_column, metric.units)
                reference = None if no_reference else read(frame, place, metric.column(*baseline, plan.statistic),
                                                                 metric.units)
                change = (round(future - reference, ops.decimals(metric.units))
                          if future is not None and reference is not None else None)
                rows.append(dict(zip(columns, (metric.name, _units(metric), place.label, reference, future, change))))
                if future is None and metric.slug in PROFILE_BLANK_NOTES:
                    expected.setdefault(metric.slug, []).append(place.label)
                elif future is None:
                    missing.append(f"{metric.name} {future_label} for {place.label}")
                elif reference is None and not no_reference:
                    missing.append(f"{metric.name} {reference_label} for {place.label}")
                if future is not None and reference is not None:
                    parts.append(f"{place.label} {reference:g} to {future:g} {_units(metric)}")
            if metric.slug in FUTURE_ONLY_NOTES:
                notes.append(FUTURE_ONLY_NOTES[metric.slug])
            elif metric.is_snapshot:
                notes.append(f"{metric.name} is a present-day snapshot: it has no {reference_label} value or change.")
            if parts:
                findings.append(f"{metric.name}, {reference_label} to {future_label}: " + "; ".join(parts))
        notes += [f"{self.catalogue[slug].name}, {'; '.join(labels)}: {PROFILE_BLANK_NOTES[slug]}."
                  for slug, labels in expected.items()]
        if missing:
            notes.append(f"No published value: {'; '.join(missing)}.")
        finding = (". ".join(findings) + "." if findings
                   else f"No chosen indicator had both {reference_label} and {future_label} values for these places.")
        return ops.OperationResult(
            "compare_places", f"Published indicators by place, {reference_label} and {future_label}", columns, rows,
            f"Same scenario, period and {plan.statistic} of the climate models for each place; change = the "
            f"{future_label} value minus the {reference_label} value (historical model runs).",
            coverage={"rows": len(rows), "rows_with_change": sum(r["change"] is not None for r in rows)},
            notes=notes, facts={"key_finding": finding})

    # ----- the written answer --------------------------------------------------------------------
    @staticmethod
    def _rank_finding(plan: Plan, result: ops.OperationResult) -> str:
        """Lead with the computed leader, coverage and shortlist stability (code-written)."""
        rows, coverage = result.rows, result.coverage
        if not rows:
            return "No published values matched this selection."
        name_field = "block" if plan.level == "block" else "district"
        leaders = [row for row in rows if row["rank"] == 1]
        units = _units(plan.metric)
        # Blocks of one district are named without the state; the district is stated once (gap fix 2, C-06).
        names = ", ".join(row[name_field] if plan.scope_district else f"{row[name_field]} ({row['state']})"
                          for row in leaders)
        spread, model_range = result.facts.get("block_spread"), result.facts.get("typical_model_range")
        uncertain = spread is not None and model_range is not None and spread < model_range
        verb = "tie for first at" if len(leaders) > 1 else ("is highest at" if uncertain else "leads at")
        text = f"**{names}** {verb} {leaders[0]['value']:g} {units}"
        count = result.facts.get("block_spread_count", 2)
        text += (f", but the top {count} blocks are within {spread:g} {units} of each other, less than "
                 f"the climate models disagree about a single block (typically {model_range:{'.2f' if ops.decimals(units) > 1 else '.0f'}} {units}), so their "
                 "order is uncertain." if uncertain else ".")
        if "units_total" in coverage and "units_with_values" in coverage:
            where = f" of {plan.scope_district} district" if plan.scope_district else ""
            text += (f" {coverage['units_with_values']} of {coverage['units_total']} published {plan.level}s{where} "
                     "had values.")
        stability = coverage.get("shortlist_stability") or {}
        if stability.get("variable_membership"):
            text += (f" {stability['variable_membership']} {plan.level}s enter or leave the top {plan.limit} across "
                     f"{coverage.get('models_in_rank', 'the')} models.")
        return text

    def _answer(self, original: str, words: str, plan: Plan, result: ops.OperationResult, trace: list,
                started: float) -> Answer:
        finding = str(result.facts.get("key_finding") or (self._rank_finding(plan, result) if plan.task == "rank"
                                                           else self._code_summary(result)))
        lead = self._lead(words, plan)
        problems: list[str] = []
        bad: list[str] = []
        text = finding
        answer_brief = None
        if plan.task in WRITTEN_TASKS and result.rows and not plan.all_hazards:
            allowed = (self._allowed_numbers(plan, result) + [float(x) for x in NUMBER_RE.findall(finding.replace(",", ""))]
                       # S6 (CHG-1167): numbers the user wrote, the 20-year period length, and numbers in the plan's
                       # notes and the chosen measures' cards (the 1995-2014 sea-level reference) are not invented.
                       + [float(x) for x in NUMBER_RE.findall(f"{original} {words}".replace(",", ""))] + [20.0]
                       + [float(x) for x in NUMBER_RE.findall(" ".join(plan.selection_notes).replace(",", ""))]
                       + [float(x) for m in plan.metrics if m.slug in CARDS_BY_SLUG
                          for x in NUMBER_RE.findall(CARDS_BY_SLUG[m.slug].measures.replace(",", ""))])
            answer_brief = build_brief(original, plan, result, [finding], lead, allowed)
            plan.last_brief = answer_brief
            try:
                prose, bad, problems = self._write(answer_brief, plan, result, trace)
                if prose:
                    text = prose  # the written finding replaces the code finding (design §9 phase 2)
            except ModelError as exc:
                trace.append({"step": "explain", "error": str(exc)})
        if plan.task == "daily":
            text = "\n\n".join(part for part in (finding, result.facts.get("scope"), result.facts.get("conditions"),
                                                 result.facts.get("coverage_text")) if part)
            plan.analysis_source = result.facts.get("source_label")
        if result.facts.get("fingerprint_sentences"):
            text += "\n\n**Hazard by hazard**\n" + "\n".join(f"- {line}" for line in result.facts["fingerprint_sentences"])
        if lead:
            # The finding comes first; what it is based on follows (CHG-1082 phase 1, decision D1).
            text = f"{text}\n\n**Based on**\n" + "\n".join(f"- {line}" for line in lead)
        notes = self._disclosures(plan, result, words)
        if problems:
            notes.insert(0, "Check: the written explanation did not pass the checks, so only the finding written by "
                            "code is shown.")
        table = ({"title": result.title, "columns": result.columns, "rows": result.rows} if result.rows else None)
        chart = None
        if plan.task == "daily" and result.facts.get("annual_rows"):
            chart = {"title": f"Annual {plan.daily_query.statistic} ({result.facts['units']}) · "
                              f"{result.facts['source_label']}",
                     "source": result.facts["source_label"], "rows": result.facts["annual_rows"]}
        return Answer("analysis", text, table=table, plan=plan, notes=notes, trace=trace, chart=chart,
                      seconds=time.perf_counter() - started, unverified_numbers=bad, coverage=result.coverage,
                      brief=answer_brief, register="standard" if answer_brief else None,
                      explanation=result.facts.get("explanation"), fingerprint=result.facts.get("fingerprint"),
                      cannot_tell=list(result.facts.get("cannot_tell") or []),
                      resolution_note=BLOCK_NOTE if result.facts.get("fingerprint") else None,
                      stability=result.coverage.get("shortlist_stability"),
                      ties=list(result.facts.get("tied_at_cut") or []) or None,
                      count_meeting=result.coverage.get("units_qualifying"))

    def _reexplain(self, question: str, plan: Plan, trace: list, started: float) -> Answer:
        """The previous result in simpler words: the same brief, register 'simple', the same number checks."""
        simple = dict(plan.last_brief or {}, register="simple", question=question)
        result = ops.OperationResult(operation=plan.task or "", title=simple.get("title", ""),
                                     columns=simple.get("columns", []), rows=simple.get("rows", []),
                                     method=plan.analysis_method or "")
        try:
            prose, bad, _problems = self._write(simple, plan, result, trace)
        except ModelError as exc:
            trace.append({"step": "explain", "error": str(exc)})
            prose, bad, _problems = "", [], ["model error"]
        if not prose:
            prose = "I could not rewrite the previous answer more simply; here it is again.\n\n" + " ".join(
                simple.get("key_points", []))
        return Answer("analysis", prose, plan=plan, trace=trace, seconds=time.perf_counter() - started,
                      unverified_numbers=bad, brief=simple, register="simple")

    def _lead(self, words: str, plan: Plan, *, about_call: bool = False) -> list[str]:
        """Opening lines written by code: what was measured and what the user did not state.

        ``about_call`` (N2 agent, CHG-1209): a default is described as what the tool call left out, not as what the
        question said, because in the agent code does not check the question for a time or scenario (PD-03:
        "2030s aur 2040s", PD-06: "2100" were followed by "your question gave no time period"). A default period
        with the user's time words (``Choice.quote``) names them.
        """
        lines: list[str] = []
        if plan.metrics and plan.task not in ("method",):
            labels = ", ".join(m.name for m in plan.metrics)
            lines.append(f"{labels}."
                         + (f" {_second_person(self._readable(plan.reason))}"
                            if plan.reason and not unsupported_claims(plan.reason) and not hard_jargon(plan.reason)
                            else ""))
        if plan.alternatives and plan.task not in ("method", "daily"):
            # Choose and disclose (CHG-1069b): the user can ask for another published measure instead.
            lines.append("Other measures you can ask for: " + ", ".join(plan.alternatives) + ".")
        if plan.task != "method" and RISK_QUESTION_RE.search(words):
            lines.append("This measures a climate hazard, not overall risk: risk also depends on who is exposed and "
                         "how well they can cope.")
        if plan.task != "method" and TODAY_RE.search(words):
            lines.append("Current observed conditions are not shown: every value is a climate-model estimate.")
        if plan.snapshot:
            lines.append("Flood values are a present-day snapshot from the JRC flood model, with no future scenario.")
        elif plan.task not in ("method", "daily"):
            # Selection honesty (user ruling 2026-11-29, CHG-1044): "your question gave no X" only for a real
            # default; a value the assistant read from the wording is called its reading, never a default.
            readings = []
            for name, field, value in (("time period", "period", plan.period),
                                       ("emissions scenario", "scenario", SCENARIO_LABELS.get(plan.scenario,
                                                                                               plan.scenario))):
                choice = plan.origins.get(field)
                if choice is not None and not choice.inherited and choice.origin != USER:
                    readings.append((name, value, choice.origin == DEFAULT, choice.quote))
            statistic_choice = plan.origins.get("statistic")
            if statistic_choice is not None and statistic_choice.origin not in (USER, DEFAULT):
                # CHG-1275: a statistic the model passed without the user naming it is its reading (default medians
                # are disclosed with the selection; a statistic the user named needs no line).
                readings.append(("ensemble statistic", f"the {plan.statistic} of the climate models", False, None))
            defaults = [(n, v) for n, v, is_default, _ in readings if is_default]
            quoted = [(n, v, q) for n, v, is_default, q in readings if not is_default and q]
            interpreted = [(n, v) for n, v, is_default, q in readings if not is_default and not q]
            if defaults and plan.scenario != "historical" and about_call:
                for name, value, is_default, quote in readings:
                    if not is_default:
                        continue
                    if quote:
                        lines.append(f"You asked about \u201c{quote}\u201d; this result uses IRT's standard {name}, "
                                     f"{value}.")
                    else:
                        lines.append(f"No {name} was chosen for this result, so it uses IRT's standard choice: {value}.")
            elif defaults and plan.scenario != "historical":
                lines.append(f"Your question gave no {' or '.join(n for n, _ in defaults)}, so this uses IRT's "
                             f"standard choice: {' under '.join(v for _, v in defaults)}.")
            if quoted:
                # CHG-1084: name the user's words behind each reading (ruling 7 wording).
                lines.append("The assistant read " + " and ".join(f"\u201c{q}\u201d as {v} for the {n}" for n, v, q in quoted)
                             + "; this is its interpretation, so check it matches what you meant.")
            if interpreted:
                lines.append("The assistant read your question as "
                             + " and ".join(f"{v} for the {n}" for n, v in interpreted)
                             + "; this is its interpretation, not a default, so check it matches what you meant.")
        if plan.task not in ("method", "daily"):
            lines += plan.selection_notes  # time after 2080, short horizons, unpublished low-emission path (CHG-1079)
        return lines

    def _disclosures(self, plan: Plan, result: ops.OperationResult, words: str) -> list[str]:
        notes = list(result.notes)
        coverage = result.coverage
        if coverage.get("units_missing") and plan.task == "rank" and not plan.conditions:
            notes.append(f"{coverage['units_missing']} of {coverage['units_total']} {plan.level}s have no value and "
                         "are excluded.")
        if plan.origins and plan.task not in ("method", "daily"):
            words_for = {"scenario": lambda: SCENARIO_LABELS.get(plan.scenario, plan.scenario),
                         "compare_period": lambda: "compared with " + selection_words(plan.compare_scenario,
                                                                                     plan.compare_period)}
            parts = [(words_for[name]() if name in words_for else str(getattr(plan, name)))
                     + f" — {choice.describe(draft=name not in REVIEWED_DEFAULTS)}"
                     for name, choice in plan.origins.items()]
            notes.append("Selection: " + "; ".join(parts) + ".")
        if plan.statistic_note:
            notes.append(plan.statistic_note)
        if result.method:
            notes.append(f"Method: {result.method}")
        climate_model = [m for m in plan.metrics if not m.is_snapshot and m.slug != "relative_sea_level_change_mm"]
        families = ("heat", "climate-model") if climate_model or plan.task == "profile" else ("heat",)
        for rule in rules_for([m.slug for m in plan.metrics], families):
            if rule.enforcement == "disclose" and rule.disclosure:
                notes.append(rule.disclosure)
        return notes

    def _readable(self, text: str) -> str:
        """Replace metric ids with their labels and list syntax with plain text."""
        for slug in sorted(self.catalogue, key=len, reverse=True):
            text = text.replace(slug, self.catalogue[slug].name)
        return re.sub(r"\[([^\[\]]*)\]", lambda m: re.sub(r"['\"]", "", m.group(1)), text)

    # ----- explanation and its checks ------------------------------------------------------------
    def _allowed_numbers(self, plan: Plan, result: ops.OperationResult) -> list[float]:
        allowed = result.numbers() + [float(plan.limit)]
        if plan.threshold is not None:
            allowed.append(plan.threshold.value)
        allowed += [condition.value for _, condition in plan.conditions]
        for period in (plan.period, plan.compare_period or "", DEFAULTS["baseline_period"]):
            allowed += [float(x) for x in re.findall(r"\d{4}", period)]
        allowed += [2.0, 4.5, 5.0, 8.5, 245.0, 585.0, 10.0, ops.HISTORICAL_LAST_YEAR]
        for metric in plan.metrics:
            allowed += [float(x) for x in re.findall(r"\d+(?:\.\d+)?", f"{metric.label} {metric.name}")]
        return allowed

    @staticmethod
    def _unverified(text: str, allowed: list[float]) -> list[str]:
        bad: list[str] = []
        for token in NUMBER_RE.findall(text):
            value = float(token.replace(",", ""))
            if abs(value) <= 3 and value == int(value):
                continue
            if not any(abs(abs(value) - abs(a)) <= 0.051 or round(abs(a)) == abs(value) for a in allowed):
                bad.append(token)
        return bad

    @staticmethod
    def _wording_problems(text: str) -> list[str]:
        problems: list[str] = []
        if unsupported_claims(text):
            problems.append("Do not describe the values as risk or vulnerability: the data measures a hazard.")
        if re.search(r"\b(?:was|were|have been|has been)\s+(?:observed|measured|recorded)\b|"
                     r"\b(?:observations?|station records?) (?:show|report|indicate)\b", text, re.I):
            problems.append("The values come from climate models; do not describe them as observations.")
        return problems

    @staticmethod
    def _code_summary(result: ops.OperationResult) -> str:
        items = []
        for row in result.rows[:10]:
            items.append(", ".join(f"{c} {row[c]}" for c in result.columns if row.get(c) is not None))
        return f"{result.title}: " + "; ".join(items) + "." if items else result.title

    def _write(self, answer_brief: dict[str, Any], plan: Plan, result: ops.OperationResult,
               trace: list) -> tuple[str, list[str], list[str]]:
        """The model writes the answer from the brief; code checks it (one revision, then the code finding)."""
        user = (f"Question: {answer_brief['question']}\n\nBrief:\n{json.dumps(brief_for_prompt(answer_brief), default=str)}"
                "\n\nWrite the answer.")
        messages = [{"role": "system", "content": self._WRITE_PROMPT}, {"role": "user", "content": user}]
        allowed = list(answer_brief["allowed_numbers"])
        text, bad, problems = "", [], []
        for attempt in (1, 2):
            reply = self.model.chat(messages)
            text = reply.text.strip()
            bad = self._unverified(text, allowed)
            problems = (["Write plain sentences, not JSON."] if text.startswith(("{", "[")) else [])
            if bad:
                problems.append(f"These numbers are not in allowed_numbers: {bad}. Use only those numbers.")
            problems += self._wording_problems(text) + analysis_claim_errors(text, result)
            if hard_jargon(text, self.catalogue):
                problems.append("Write scenarios and periods in words, for example \"SSP5-8.5 (very high emissions), "
                                "2040-2060\"; never codes, data column names or field names.")
            # S6 (CHG-1167): metric codes in brackets are removed by code (was a send-back). The check that the answer
            # names the place and the measure stays: it tests our output against the brief, and an answer that fails
            # it falls back to the code finding.
            text = strip_bracketed_codes(text)
            if not names_subject(text, answer_brief):
                problems.append("Start with the finding and name the place and the measure from the brief.")
            problems += unit_wording_problems(text, [m.units for m in plan.metrics])
            trace.append({"step": "explain", "attempt": attempt, **reply.trace_metrics(), "unverified": bad,
                          "problems": problems})
            if not problems:
                return explain_terms(explain_scenarios(text)), [], []
            messages += [{"role": "assistant", "content": text}, {"role": "user", "content": " ".join(problems)}]
        return "", bad, problems

    @staticmethod
    def _modeled_source(plan: Plan) -> str:
        if plan.snapshot:
            return "JRC present-day river flood model"
        scenarios = [plan.scenario] + ([plan.compare_scenario] if plan.task == "change_over_time"
                                       and plan.compare_scenario else [])
        projection = ("future climate-model projections under "
                      + " and ".join(SCENARIO_LABELS.get(s, s) for s in scenarios))
        if plan.scenario == "historical":
            return "Historical climate-model simulations"
        if plan.compare_scenario == "historical" or plan.task in ("profile", "model_agreement", "spatial_agreement",
                                                                   "threshold_crossing", "change_over_time"):
            return f"Historical climate-model simulations and {projection}"
        return projection[0].upper() + projection[1:]

    def _audit(self, answer: Answer) -> Answer:
        """Last check over every public field: no risk or vulnerability claims survive."""
        removed = [n for n in answer.notes if unsupported_claims(n)]
        answer.notes = [n for n in answer.notes if n not in removed]
        claims = unsupported_claims(answer.text)
        if claims:
            answer.text = GENERIC_DECLINE if answer.kind == "unsupported" else (
                "The written answer did not pass the checks; see the table below.")
        if removed or claims:
            answer.trace.append({"step": "audit", "removed_notes": removed, "text_claims": claims, "seconds": 0.0})
        if answer.kind == "analysis" and answer.plan and answer.table and answer.plan.task != "method":
            source = answer.plan.analysis_source or self._modeled_source(answer.plan)
            answer.plan.analysis_source = source
            answer.table["source"] = source
            if answer.plan.task != "daily":
                answer.notes.append(f"Data: {source}.")
        return answer
