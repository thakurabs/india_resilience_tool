"""Model-led planning: the model proposes, code checks and never substitutes (CHG-1015).

Two short model steps suit a small model (ARCHITECTURE.md "Direction", rulings 1-4 and 9):

1. **Task.** Classify the request and extract places, geography, selections and any daily
   fields. Output follows ``TASK_SCHEMA``.
2. **Metrics.** For tasks that need metrics, code passes a shortlist of metric cards and the
   model picks the metric(s), states a one-line reason and any user-stated cutoffs, or asks
   a clarifying question. Output follows ``METRIC_SCHEMA``.

Code validates each step against the catalogue, the published selections and the user's
words. A failed check returns its reason to the model (at most ``MAX_REVISIONS`` times);
code never replaces the model's operation or metric with its own choice. Cutoffs must come
from the user: a number in a proposed cutoff that does not appear in the conversation is
sent back. Place names that match several districts always become a clarification.
"""

from __future__ import annotations

import json
import re
import threading
import time
from dataclasses import asdict, dataclass, field, replace
from datetime import date
from typing import Any, Callable, Optional

from india_resilience_tool.assistant.catalogue import DEFAULTS, FUTURE_ONLY_METRICS, FUTURE_ONLY_NOTES, SNAPSHOT, MetricEntry
from india_resilience_tool.assistant.context import (
    BASELINE, DEFAULT, MODEL, USER, Choice, StatedSelections, literal_value, named_periods, named_scenarios,
    stated_selections, stated_statistic,
)
from india_resilience_tool.assistant.daily_climate import (
    DAILY_OPERATIONS, DAILY_STATISTICS, DailyQuery, DailyRequest, DailyRequestError, build_daily_query,
)
from india_resilience_tool.assistant.briefing import FOCUS_OPTIONS, FOCUS_QUESTION
from india_resilience_tool.assistant.data import Place, close_names, resolve_block, resolve_place
from india_resilience_tool.assistant.sites import Site, numbers_in_words
from india_resilience_tool.assistant.terms import TERM_IDS
from india_resilience_tool.assistant.llm import ChatModel, ModelError, parse_json
from india_resilience_tool.assistant.metric_cards import CARDS, CARDS_BY_SLUG, MetricCard
from india_resilience_tool.assistant.operations import Condition
from india_resilience_tool.data.daily_climate import DailyClimateReader, DailyProduct

TASKS = ("profile", "rank", "compare_places", "compare_periods", "threshold_crossing", "model_agreement",
         "spatial_agreement", "screen", "daily", "method", "advice", "unsupported", "clarify", "briefing")
#: Tasks whose metrics the model chooses in step 2.
METRIC_TASKS = frozenset({"rank", "compare_places", "compare_periods", "threshold_crossing", "model_agreement",
                          "spatial_agreement", "screen", "method"})
SINGLE_PLACE_TASKS = frozenset({"profile", "compare_periods", "threshold_crossing", "model_agreement", "daily",
                                "briefing"})
SINGLE_METRIC_TASKS = frozenset({"compare_periods", "threshold_crossing", "model_agreement", "spatial_agreement"})
YEARLY_MODEL_TASKS = frozenset({"threshold_crossing", "model_agreement", "spatial_agreement"})
#: Tasks whose scope is one state, or all of India when no state is given.
STATE_SCOPED_TASKS = frozenset({"rank", "spatial_agreement", "screen"})
#: Tasks that work on named blocks as places (gap fix 3): a block profile, blocks compared, a block's change.
BLOCK_PLACE_TASKS = frozenset({"profile", "compare_places", "compare_periods"})
_SAYS_BLOCK = re.compile(r"\bblocks?\b", re.IGNORECASE)
UNSUPPORTED_CATEGORIES = ("observed_records", "missing_metric", "composite_risk", "attribution", "policy",
                          "general_science", "other")
CLARITY = ("clear", "partly_clear", "goal_only", "show_me")
#: The planner's own questions about which place is meant (never answered with a guess).
PLACE_QUESTIONS = ("Which place do you mean?", "Which district do you mean?")
FAMILIES = tuple(sorted({card.family for card in CARDS}))
COMPARATORS = ("≥", ">", "≤", "<")
MAX_REVISIONS = 2
MAX_LIMIT = 50
#: Places one comparison takes (user decision 2026-12-13: two to five, C-09).
MAX_COMPARE_PLACES = 5
CARD_SHORTLIST = 10
SCENARIOS = ("historical", "ssp245", "ssp585")

_NULLABLE_STRING = {"type": ["string", "null"]}
#: The published periods as a schema choice (S2, CHG-1163): an unpublished period cannot be returned.
_PERIOD_CHOICE = {"type": ["string", "null"], "enum": ["1990-2010", "2020-2040", "2040-2060", "2060-2080", None]}
#: Quoted evidence per selection (CHG-1084): no words, no value; code checks the words are the user's.
EVIDENCE_FIELDS: dict[str, str] = {
    "scenario": "words about emissions, policy or climate action that set scenario",
    "period": "words about time that set period",
    "statistic": "words about averaging or choosing among the models that set statistic",
    "comparison": "words naming what a change is measured from (a past reference or an earlier period)",
}
_NULLABLE_NUMBER = {"type": ["number", "null"]}


def _described(spec: dict[str, Any], text: str) -> dict[str, Any]:
    """A schema property with its meaning; the meaning is also written into the prompt (CHG-1067)."""
    return {**spec, "description": text}


#: Parts of a question a follow-up can change (CHG-1084 phase 3). The model lists them; code keeps the rest.
FOLLOW_UP_PARTS = ("place", "level", "hazard", "task", "scenario", "period", "statistic", "comparison", "limit",
                   "wording")
#: A follow-up changing only these keeps the earlier metrics without a metric call. Place and level are left out:
#: measured 2026-12-08, GPT-OSS 20B at low reasoning never listed "hazard" when the hazard changed, so a list of
#: ["place"] cannot rule out a new hazard; those follow-ups go through the metric step, which keeps the earlier
#: measure unless the new message names another hazard.
_METRIC_KEEPING_PARTS = frozenset({"scenario", "period", "statistic", "comparison", "limit"})

TASK_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "task": _described({"type": "string", "enum": list(TASKS)}, "one task from the list above"),
        "places": _described({"type": "array", "items": {"type": "string"}, "maxItems": 10},
                             "every place the user names, spelled as written"),
        "state": _described(_NULLABLE_STRING, "the state the user names, else null"),
        "level": _described({"type": "string", "enum": ["district", "block"]},
                            "district, or block only for a ranking of blocks within one named state or one named "
                            "district (put that district in places)"),
        # Block places (gap fix 3) are reached through a send-back naming the block; adding them to this description
        # made the model drop the district from block rankings (measured 2026-12-09, journey J3-05/J3-06/J3-24).
        "limit": _described({"type": ["integer", "null"]}, "how many places the user wants in a ranking, else null"),
        "scenario": _described({"type": ["string", "null"], "enum": [*SCENARIOS, None]},
                               "emissions scenario the user's words set (see Reading the user's words), else null"),
        "period": _described(_PERIOD_CHOICE, "the later 20-year period the user's words set (2020-2040, 2040-2060, "
                                               "2060-2080, or 1990-2010 with historical), else null"),
        "statistic": _described({"type": ["string", "null"], "enum": ["mean", "median", None]},
                                "the ensemble statistic the user's words set, else null"),
        "compare_scenario": _described({"type": ["string", "null"], "enum": [*SCENARIOS, None]},
                                       "for a change: the scenario it is measured from, else null"),
        "compare_period": _described(_PERIOD_CHOICE, "for a change: the earlier period it is measured from "
                                                       "(usually 1990-2010), else null"),
        "evidence": _described({"type": "object", "properties": {
            name: _described(_NULLABLE_STRING, text) for name, text in EVIDENCE_FIELDS.items()},
            "required": list(EVIDENCE_FIELDS)},
            "the user's exact words behind each selection, copied character for character from the question; null "
            "when the question says nothing about it. A selection without words behind it must be null"),
        "families": _described({"type": "array", "items": {"type": "string", "enum": list(FAMILIES)}, "maxItems": 4},
                               "hazard groups the question is about; [] for profile, advice and unsupported"),
        "daily": _described({"type": ["object", "null"], "properties": {
            "variable": _described({"type": "string", "enum": ["pr", "tasmax", "tasmin", "tas"]},
                                   "pr rainfall, tasmax daily maximum, tasmin daily minimum, tas daily mean temperature"),
            "first_year": _described({"type": ["integer", "null"]}, "first year the user states, else null"),
            "last_year": _described({"type": ["integer", "null"]}, "last year the user states, else null"),
            "months": _described({"type": "array", "items": {"type": "integer"}, "maxItems": 12},
                                 "month numbers of a season (1-12); [] for the whole year"),
            "statistic": _described({"type": "string", "enum": list(DAILY_STATISTICS)},
                                    "count of days meeting the daily condition, longest spell of such days, total, or "
                                    "mean, per year"),
            "operation": _described({"type": "string", "enum": list(DAILY_OPERATIONS)},
                                    "series (yearly values and their average), trend, variability (change in "
                                    "year-to-year spread), or crossing (when the yearly value first reaches a level)"),
            "daily_comparator": _described({"type": ["string", "null"], "enum": [*COMPARATORS, None]},
                                           "comparison for the user's daily threshold, else null"),
            "daily_value": _described(_NULLABLE_NUMBER, "the user's daily threshold (for example 41 for days above "
                                                        "41°C), else null"),
            "annual_comparator": _described({"type": ["string", "null"], "enum": [*COMPARATORS, None]},
                                            "comparison for the user's yearly level in a crossing, else null"),
            "annual_value": _described(_NULLABLE_NUMBER, "the user's yearly level in a crossing, else null"),
            "windows": _described({"type": "array", "items": {"type": "array", "items": {"type": "integer"},
                                                              "maxItems": 2}, "maxItems": 2},
                                  "for variability: two [first year, last year] windows to compare, else []"),
        }, "required": ["variable", "statistic", "operation", "first_year", "last_year", "months",
                        "daily_comparator", "daily_value", "annual_comparator", "annual_value"]},
            "only for task daily: the custom calculation on daily series, else null"),
        "clarify_question": _described(_NULLABLE_STRING, "for task clarify: one short question, else null"),
        "clarify_options": _described({"type": "array", "items": {"type": "string"}, "maxItems": 4},
                                      "for task clarify: two to four answers to choose from, else []"),
        "unsupported_category": _described({"type": ["string", "null"], "enum": [*UNSUPPORTED_CATEGORIES, None]},
                                           "for task unsupported: why it cannot be answered, else null"),
        "unsupported_reason": _described(_NULLABLE_STRING, "for task unsupported: one plain sentence, else null"),
        "follow_up_changes": _described({"type": "array", "items": {"type": "string", "enum": list(FOLLOW_UP_PARTS)},
                                         "maxItems": 4},
                                        "only when a previous plan is shown: only the parts the new message changes, "
                                        "usually one or two, each once; ['wording'] alone when the user asks to explain "
                                        "the previous answer again in simpler or other words; [] when there is no "
                                        "previous plan"),
        "low_emission_request": _described({"type": "boolean"},
                                           "true when the user asks about meeting the Paris targets, strong climate "
                                           "action or sharp emission cuts (that scenario is not published), else false"),
    },
}
# Every field is required, so the model decides each one (value or null) instead of omitting it: with only
# some fields required the model dropped state, level and limit (CHG-1068, regression from CHG-1067).
TASK_SCHEMA["required"] = list(TASK_SCHEMA["properties"])


def _only_coordinates(name: str, coords: set[float]) -> bool:
    """True when a place name is nothing but some of the site coordinates ("12.97, 79.95")."""
    numbers = [round(float(n), 6) for n in re.findall(r"-?\d+(?:\.\d+)?", name)]
    return bool(numbers) and set(numbers) <= coords and not re.sub(r"[-\d.,\s°NSEW]", "", name)


def _only_coordinates_any(names: list[str]) -> bool:
    """True when any name is written as numbers, such as coordinates the site step did not take."""
    return any(re.search(r"\d", name) for name in names)


def hazard_groups(families: list[str]) -> set[str]:
    """The user-level hazard groups (heat, rain, drought, cold, sea level) a list of card families covers."""
    from india_resilience_tool.assistant.need_finding import HAZARD_GROUPS
    return {group.key for group in HAZARD_GROUPS for family in families if family in group.families}


def field_guide(schema: dict[str, Any], indent: str = "") -> str:
    """One line per schema field with its allowed values and meaning, for the prompt (CHG-1067).

    Generated from the schema sent to the backend, so the prompt and the schema cannot drift.
    Backends that do not enforce the schema still see every field and what it means.
    """
    lines = []
    for name, spec in schema.get("properties", {}).items():
        values = [value for value in spec.get("enum", []) if value is not None]
        allowed = f" [{', '.join(map(str, values))}]" if values and len(values) <= 6 else ""
        lines.append(f"{indent}- {name}{allowed}: {spec.get('description', '')}")
        if spec.get("properties"):
            lines.append(field_guide(spec, indent + "  "))
    return "\n".join(lines)
METRIC_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "kind": {"type": "string", "enum": ["choose", "clarify"]},
        "metrics": {"type": "array", "items": {"type": "string"}, "maxItems": 4},
        "reason": _NULLABLE_STRING,
        "conditions": {"type": "array", "items": {"type": "object", "properties": {
            "metric": {"type": "string"}, "comparator": {"type": "string", "enum": list(COMPARATORS)},
            "value": {"type": "number"}}, "required": ["metric", "comparator", "value"]}, "maxItems": 4},
        "threshold": {"type": ["object", "null"], "properties": {
            "comparator": {"type": "string", "enum": list(COMPARATORS)}, "value": {"type": "number"}}},
        "clarify_question": _NULLABLE_STRING,
        "clarify_options": {"type": "array", "items": {"type": "string"}, "maxItems": 4},
    },
    "required": ["kind", "metrics", "reason", "clarify_question", "clarify_options"],
}

METHOD_SUBJECTS = ("published_metric", "irt_term", "composite_index", "external_source")


def metric_schema(task: str, slugs: list[str], *, kinds: tuple[str, ...] = ("choose", "clarify")) -> dict[str, Any]:
    """The metric-step schema for one call (CHG-1024; S4, CHG-1165: offer only valid answers).

    Metric ids are restricted to the shortlisted cards, so an unknown id cannot be produced.
    A method question must say what it is about (``subject``) and cannot clarify. ``kinds`` limits
    choose/clarify for this call (one named hazard: choose; a risk question: clarify); conditions are
    offered only to rank and screen, and a one-measure task takes one measure. The matching checks
    stay as safety nets.
    """
    ids = {"type": "string", "enum": list(slugs)}
    properties = dict(METRIC_SCHEMA["properties"])
    properties["kind"] = {"type": "string", "enum": list(kinds)}
    properties["metrics"] = {"type": "array", "items": ids, "maxItems": 1 if task in SINGLE_METRIC_TASKS else 4}
    condition = dict(properties["conditions"]["items"])
    condition["properties"] = {**condition["properties"], "metric": ids}
    properties["conditions"] = {"type": "array", "items": condition,
                                "maxItems": 4 if task in ("rank", "screen") else 0}
    if task in ("screen", "rank"):
        properties["task"] = {"type": "string", "enum": ["screen", "rank"]}
    required = list(METRIC_SCHEMA["required"])
    if task == "method":
        properties["kind"] = {"type": "string", "enum": ["choose"]}
        properties["subject"] = {"type": "string", "enum": list(METHOD_SUBJECTS)}
        properties["term"] = {"type": ["string", "null"], "enum": [*TERM_IDS, None]}
        required += ["subject", "term"]
    return {**METRIC_SCHEMA, "properties": properties, "required": required}


#: The user's rulings on reading everyday wording, written as ideas with examples (CHG-1084 §4.5). One
#: source: rendered into the task prompt by ``rulings_text``. Examples must not appear in any dev or probe
#: question (tests/test_assistant_loop.py). Rulings O1-O5, P1-P3 and 9 (2026-12-02/03).
RULINGS: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("scenario", "emissions keep growing with little or no action, or the highest pathway the projections offer",
     "ssp585", ("emissions left unchecked", "the high-end pathway")),
    ("scenario", "the climate policies already in place, or a middle emissions pathway", "ssp245",
     ("as currently legislated",)),
    ("scenario", "deep or rapid emission cuts, or meeting a warming target: that scenario is not published, so use "
     "ssp245 and set low_emission_request true", "ssp245", ("net zero reached early",)),
    ("scenario", "words about how fast emissions grow today describe the scenario, not the time",
     "set the scenario only; period stays null without time words", ()),
    ("period", "a span or an age counted from today's date", "the period containing its end year",
     ("thirty years on", "when today's students retire")),
    ("period", "the next few years or the coming decade (code adds a note that projections are 20-year averages)",
     "2020-2040", ("shortly",)),
    ("period", "around the middle of the century", "2040-2060", ("halfway through the century",)),
    ("period", "far ahead, late in the century, or after 2080 (the latest published period)", "2060-2080",
     ("generations from now",)),
    ("period", "no horizon at all", "null", ("someday",)),
    ("statistic", "an average over the models", "mean", ("pooling all the models",)),
    ("statistic", "the central or middle model", "median", ("the midpoint model",)),
    ("statistic", "a range or spread across the models is not a statistic", "null", ()),
    ("comparison", "a past reference set against a later time", "compare_scenario historical, compare_period "
     "1990-2010", ("than our grandparents knew",)),
    ("comparison", "two later periods: the earlier one is the comparison, under the same scenario",
     "compare_period = the earlier period", ()),
    ("any", "words that describe the measure (longest, most, heaviest, hottest) or the place are not selections",
     "null", ()),
)


def rulings_text() -> str:
    """The rulings table as prompt lines (CHG-1084 §4.5)."""
    lines = ["Reading the user's words (user rulings). For each selection, copy the user's words into evidence, then",
             "set the value; with no words behind it, leave both null. Your reading is shown to the user with the words:"]
    for field_name, idea, value, examples in RULINGS:
        example = f" (e.g. {', '.join(repr(e) for e in examples)})" if examples else ""
        lines.append(f"- {field_name}: {idea}{example} -> {value}")
    return "\n".join(lines)


_TASK_GUIDE = """You read a user's question about climate in Indian districts and blocks and return a JSON task.
You never compute numbers. Code runs the analysis on published climate-model data.
Today's date is {today}.

JSON fields (allowed values in brackets):
{fields}

Tasks:
- profile: overview of one place's climate hazards in general, when no single hazard is named ("main concerns",
  "what should it prepare for"). places = [one place].
- rank: top or bottom places by one metric. Use state (or places as a list of candidates) for scope, [] and no state for all India. Use limit.
- compare_places: two to ten named places side by side, on one or more metrics. Use for "how or why does A differ from B"; the answer reports values only.
- compare_periods: one place and one named hazard: how much or how many, how it will change, "show" or "tell me
  about" it, whether it will rise. The answer gives the value and its change from 1990-2010, so use it even when no
  period, scenario or threshold is given (defaults apply). Also for a change between two periods or scenarios.
- threshold_crossing: when one place's yearly value of a published metric first reaches a user-stated level.
- model_agreement: do climate models agree on the direction of change for one place and one metric ("do the models
  agree", "what do most models say").
- spatial_agreement: do models agree on which districts change most (within a state or India).
- screen: districts meeting two or more conditions on different metrics (for example hot AND dry).
- daily: a custom calculation on daily series (user-chosen daily threshold, spells, seasonal totals, trends, variability, onset of an annual count) for one district. Fill "daily". Not for published hazards such as hot days,
  extreme heat days, hot nights or cold nights without a threshold the user states: those are compare_periods or rank.
- method: how a published indicator is calculated, what an IRT term means (a scenario, the periods, the 1990-2010
  reference, the median of models), or questions about a composite index.
- advice: what someone should do (actions, policies, interventions, preventing deaths or illness).
- unsupported: outside what the data can answer; give unsupported_category and unsupported_reason.
- clarify: the request is too ambiguous to classify; give clarify_question and two to four clarify_options.
- briefing: a briefing, report or document about one district to keep, share or attach ("make a briefing", "prepare
  a report for our plan"). places = [one district]; families = the hazards it should focus on, [] for all hazards
  or when none is named.

Decision rules (apply in order):
1. A question asking which actions, policies or interventions someone should take is advice. "What should
   <place> worry about" or "prepare for" asks about hazards: that is profile. "Should I worry about <hazard>" or
   "where is it most dangerous" asks about a hazard, not advice.
2. A question about one place's hazards in general is profile; about one named hazard in one place it is
   compare_periods, even with no period, scenario or threshold given.
3. Never use unsupported or clarify because a period, scenario, statistic or threshold is missing: defaults apply,
   and the next step chooses among the published metrics. Never ask what threshold or definition a hazard uses.
4. "Most", "highest", "longest", "coldest", "worst", "top" across places is rank, even without a number.
5. Use screen only when the user joins two or more conditions on different hazards (both ... and ...).
6. A change between two periods or scenarios for one place is compare_periods; set period to the later
   period and compare_period to the earlier one (default 1990-2010).
7. "When will ... reach N" on a published metric is threshold_crossing; on a temperature no metric uses, daily.
8. Questions about observed weather or weather records are unsupported with unsupported_category
   observed_records: only climate-model values are published. Whether climate change caused a past event is
   unsupported with attribution; whether a policy or target is good enough is policy; why the climate behaves
   as it does in general is general_science.

Rules:
- families: hazard groups the question is about: {families}. Leave [] for profile, advice and unsupported.
- Put every place the user names in places, spelled as written. Use state only if the user names it.
{rulings}
- "historical" with 1990-2010 is a model simulation of past years, not observations or today's climate.
- Never invent a number. Thresholds and cutoffs come only from the user's words.
- Published temperature thresholds: daily maximum 30 and 35°C, nights above 25 and 28°C, nights at or below 10 and 5°C,
  days at or below 15°C. A different threshold (for example days above 40°C) needs task daily.
- Published hazards, which never need a threshold from the user: hot days, extreme heat days, hottest day of the year,
  hot or tropical nights, warm spells, heatwaves, cold nights, cold days, wet-bulb or humid heat, outdoor heat stress,
  heavy or very heavy rain days, wettest day or five days, dry spells, drought months, river flood depth and extent,
  sea level.
- Return only the JSON task.

Examples (fields not shown are null or []):
Q: Which three districts in Madhya Pradesh will have the most nights above 25°C?
A: {{"task": "rank", "places": [], "state": "Madhya Pradesh", "limit": 3, "families": ["night-time heat"]}}
Q: How many days above 41°C will Nagpur have each year in 2041-2060?
A: {{"task": "daily", "places": ["Nagpur"], "families": ["daytime heat"], "daily": {{"variable": "tasmax",
   "first_year": 2041, "last_year": 2060, "months": [], "statistic": "count",
   "operation": "series", "daily_comparator": ">", "daily_value": 41, "annual_comparator": null, "annual_value": null}}}}
Q: Is the observed monsoon rainfall in Pune trending up?
A: {{"task": "unsupported", "places": ["Pune"], "unsupported_category": "observed_records",
   "unsupported_reason": "Observed weather records are not available; only climate-model values are published."}}
Q: Which Bihar districts have more than 100 hot days and more than 2 drought months?
A: {{"task": "screen", "places": [], "state": "Bihar", "families": ["daytime heat", "drought"]}}
Q: Which districts of Assam have the longest wet spells?
A: {{"task": "rank", "places": [], "state": "Assam", "families": ["extreme rainfall"]}}
   ("longest" describes the measure: every evidence field is null, so scenario, period and statistic are null)
Q: Will Sambalpur get more nights at or below 10°C?
A: {{"task": "compare_periods", "places": ["Sambalpur"], "compare_scenario": "historical", "compare_period": "1990-2010",
   "families": ["cold"]}}
Q: How many warm nights will Gaya have by 2050?
A: {{"task": "compare_periods", "places": ["Gaya"], "period": "2040-2060", "compare_scenario": "historical",
   "compare_period": "1990-2010", "families": ["night-time heat"], "evidence": {{"scenario": null, "period": "by 2050",
   "statistic": null, "comparison": null}}}}
Q: If the world carries on as it is, how will peak wet-bulb heat in Kolkata change by the 2060s?
A: {{"task": "compare_periods", "places": ["Kolkata"], "scenario": "ssp585", "period": "2060-2080",
   "compare_scenario": "historical", "compare_period": "1990-2010", "families": ["humid heat"], "evidence": {{"scenario":
   "If the world carries on as it is", "period": "by the 2060s", "statistic": null, "comparison": null}}}}
Q: How will warm nights in Indore change by late century under SSP2-4.5?
A: {{"task": "compare_periods", "places": ["Indore"], "scenario": "ssp245", "period": "2060-2080",
   "compare_scenario": "historical", "compare_period": "1990-2010", "families": ["night-time heat"], "evidence":
   {{"scenario": "under SSP2-4.5", "period": "by late century", "statistic": null, "comparison": null}}}}
Q: Pooling all the models, how many cold nights will Shimla have in 2060-2080?
A: {{"task": "compare_periods", "places": ["Shimla"], "period": "2060-2080", "statistic": "mean", "families": ["cold"],
   "evidence": {{"scenario": null, "period": "in 2060-2080", "statistic": "Pooling all the models", "comparison": null}}}}"""

_METRIC_GUIDE = """You choose which published metric(s) answer the user's question, from the cards below.
Each card says what the metric measures, what it is for and what it cannot show.

Decision rules (apply in order):
0. For a follow-up, keep the previous metric(s) unless the new message asks about a different hazard or measure.
   "Mean" or "median" means the ensemble statistic, not a metric.
1. If the user names a metric, a quantity or a threshold that a card measures (for example "days at or above
   35°C", "five-day rainfall", "tropical nights", "dry spells"), choose that card. Never clarify then.
2. If one card clearly fits the concern, choose it and say why in one sentence.
3. If the question names one hazard or measure and several cards measure it (for example several rainfall or
   humid-heat cards), choose the card that fits best and say why; the answer lists the other cards. Never clarify then.
4. Clarify only when the question names no single hazard (a broad concern across hazards) and the cards would rank
   or compare places differently.
5. Numbers in conditions and threshold come only from the user's words.

Rules:
- Choose the metric that clearly fits best and give a one-sentence reason a planner would understand.
- If a broad concern has plausible readings that would give materially different answers (for example "heat
  risk" could mean daytime extremes, hot nights, humid heat or outdoor work), return kind "clarify" with a short
  question and two to four options taken from the cards. Do not use the word "risk" in the question.
- Never invent a cutoff, weight or composite score. conditions and threshold may only use numbers the user
  stated. If a screen or threshold needs a number the user did not give, return kind "clarify" and ask for it.
- Task "{task}": {task_rule}
- Use metric ids exactly as written on the cards.
- Return only the JSON.

Examples (fields not shown are null or []):
Question "Which three districts in Madhya Pradesh will have the most nights above 25°C?", task rank:
{{"kind": "choose", "metrics": ["tasmin_tropical_nights_gt25"], "reason": "It counts nights above 25°C, the threshold asked."}}
Question "Which Bihar districts have more than 100 hot days and more than 2 drought months?", task screen:
{{"kind": "choose", "metrics": ["txge35_extreme_heat_days", "spi3_count_months_lt_minus1"],
 "reason": "Hot days and drought months as stated.", "conditions": [{{"metric": "txge35_extreme_heat_days",
 "comparator": ">", "value": 100}}, {{"metric": "spi3_count_months_lt_minus1", "comparator": ">", "value": 2}}]}}
Question "Where is heat worst in Kerala?", task rank:
{{"kind": "clarify", "metrics": [], "clarify_question": "Which kind of heat matters for your decision?",
 "clarify_options": ["Very hot days", "Hot nights", "Humid heat", "Heat stress for outdoor work"]}}"""

_TASK_RULES = {
    "rank": ("choose one metric; add at most one condition the user stated as a filter. If the user joins "
             "conditions on two hazards with cutoffs, set task to screen."),
    "compare_places": "choose one to four metrics that answer the comparison.",
    "compare_periods": "choose one metric.",
    "threshold_crossing": "choose one metric and give the user's threshold in that metric's units.",
    "model_agreement": "choose one metric.",
    "spatial_agreement": "choose one metric.",
    "screen": ("choose two or more metrics and give one user-stated condition for each. If the user asks for the "
               "most/longest/highest on one measure and gives no cutoffs, set task to rank instead."),
    "method": ("set subject: published_metric when the user asks how one IRT indicator is calculated (list it in "
               "metrics); composite_index when the user asks about an overall score, index or rating that combines "
               "indicators (its weights, inputs or how it is combined) - IRT publishes no such score, so metrics is [] "
               "and individual indicators are not listed in its place; external_source for an index from another "
               "organisation or tool (metrics []); irt_term when the user asks what an IRT term or choice means "
               "(set term: scenarios, periods, baseline, ensemble for the mean or median of models, downscaling, or "
               "other; metrics [])."),
}
_NUMBER = re.compile(r"[−-]?\d+(?:\.\d+)?")


@dataclass
class Plan:
    """A checked plan: an analysis to run, a clarification to ask, or a decline."""

    kind: str  # "analysis", "clarify" or "unsupported"
    task: Optional[str] = None
    #: Hazard groups the task step found in the question (its ``families``): one group means a named hazard.
    families: list[str] = field(default_factory=list)
    #: Other published measures of the chosen hazard, listed in the answer (choose and disclose, CHG-1069b).
    alternatives: list[str] = field(default_factory=list)
    metrics: list[MetricEntry] = field(default_factory=list)
    reason: Optional[str] = None
    places: list[Place] = field(default_factory=list)
    state: Optional[str] = None
    level: str = "district"
    limit: int = 5
    scenario: str = DEFAULTS["scenario"]
    period: str = DEFAULTS["period"]
    statistic: str = DEFAULTS["statistic"]
    compare_scenario: Optional[str] = None
    compare_period: Optional[str] = None
    origins: dict[str, Choice] = field(default_factory=dict)
    conditions: list[tuple[MetricEntry, Condition]] = field(default_factory=list)
    threshold: Optional[Condition] = None
    daily_query: Optional[DailyQuery] = None
    daily_product: Optional[DailyProduct] = None
    clarify_question: Optional[str] = None
    clarify_options: list[str] = field(default_factory=list)
    unsupported_category: Optional[str] = None
    unsupported_reason: Optional[str] = None
    snapshot: bool = False
    #: CHG-1229: compare_places also gives each place's 1990-2010 value and the change (set by the model's
    #: ``with_reference`` argument, never inferred from wording).
    with_reference: bool = False
    #: CHG-1230: a ranking over several areas the model listed, pooled and ranked by code: (state, district key or
    #: None) pairs; a district key ranks the blocks of that district.
    rank_areas: list[tuple[str, Optional[str]]] = field(default_factory=list)
    #: Metrics the user also asked for that cannot run in the same analysis (a present-day flood snapshot mixed
    #: with projected measures): answered one part, the other offered as a follow-up (user decision 2026-12-13).
    held_metrics: list[str] = field(default_factory=list)
    #: River flooding asked as a change over time, answered with heavy rainfall (user decision D2, S3); the
    #: answer offers the present-day flood map.
    flood_substituted: bool = False
    method_subject: Optional[str] = None
    #: For an ``irt_term`` method question: the reviewed term it asks about (C-14a, ``terms.TERM_IDS``).
    method_term: Optional[str] = None
    computed_statistic: Optional[str] = None
    analysis_method: Optional[str] = None
    analysis_source: Optional[str] = None
    #: Disclosure when an unstated statistic falls back to the only one published (CHG-1038).
    statistic_note: Optional[str] = None
    #: The slot a code-built clarification asks about ("site": the location of a name that is not published).
    clarify_slot: Optional[str] = None
    #: Names in a site question that are not published places and need a location (wave 3, C-07).
    unplaced_names: list[str] = field(default_factory=list)
    #: Disclosures the selections need: time after 2080, a horizon under ten years, an unpublished
    #: low-emission scenario (user rulings O1, O3 and P1; CHG-1079).
    selection_notes: list[str] = field(default_factory=list)
    #: The district whose blocks a block ranking covers (gap fix 2, C-06); None for a whole state.
    scope_district: Optional[str] = None
    #: Parts the model says a follow-up changes (CHG-1084 phase 3); [] without a previous plan.
    follow_up_changes: list[str] = field(default_factory=list)
    #: The brief of the answer this plan produced (CHG-1082 phase 3); a later "say it more simply" rewrites it.
    last_brief: Optional[dict[str, Any]] = None
    #: True when the follow-up changes only the wording: no new analysis runs (CHG-1130).
    reexplain: bool = False
    #: The model's reading of how clear the question is (C-13, CHG-1145): clear, partly_clear, goal_only, show_me.
    clarity: Optional[str] = None
    #: The user's purpose in a few of their words, for the restatement (goal-only conversations).
    need: Optional[str] = None
    #: The clarity reading's term (C-14a): an IRT term id, "measure_definition", "other" or None.
    term_reading: Optional[str] = None
    #: A comparison of places with no single hazard named: the all-hazard fingerprint, no metric step (C-09).
    all_hazards: bool = False
    #: Hazard groups a fingerprint follow-up narrowed to (heat, rain, drought, cold, sea); [] for every column (CHG-1185).
    fingerprint_groups: list[str] = field(default_factory=list)
    #: Where each site the user gave with coordinates fell (``sites.Placement``; C-07, wave 3).
    site_placements: list[Any] = field(default_factory=list)
    #: Every placed site given so far in the conversation, carried from plan to plan, so a later turn can name a site
    #: from two turns back ("Plot A") and a write-up covers all the sites (wave 3, C-07/C-05).
    known_sites: list[Any] = field(default_factory=list)
    #: Who a briefing is for, by the clarity reading: personal (citizen card) or professional (wave 3, C-05).
    audience: Optional[str] = None
    #: For a briefing written up from an earlier answer (site memo, shortlist note): that answer's plan.
    briefing_from: Optional["Plan"] = None

    @property
    def metric(self) -> Optional[MetricEntry]:
        """The first chosen metric, if any."""
        return self.metrics[0] if self.metrics else None

    @property
    def operation(self) -> Optional[str]:
        """Alias of ``task`` for presentation code."""
        return self.task

    def summary(self) -> dict[str, Any]:
        """Compact, JSON-safe view for traces, follow-ups and the explanation prompt."""
        fields: dict[str, Any] = {
            "kind": self.kind, "task": self.task, "metrics": [m.slug for m in self.metrics], "reason": self.reason,
            "places": [p.label for p in self.places], "state": self.state, "level": self.level, "limit": self.limit,
            "scenario": self.scenario, "period": self.period, "statistic": self.statistic,
            "origins": {k: {"origin": c.origin, "inherited": c.inherited, **({"quote": c.quote} if c.quote else {})}
                        for k, c in self.origins.items()},
        }
        if self.compare_period:
            fields["compare"] = [self.compare_scenario, self.compare_period]
        if self.task == "briefing":
            fields["families"] = list(self.families)  # a follow-up briefing keeps its focus (CHG-1111)
        if self.conditions:
            fields["conditions"] = [{"metric": m.slug, "comparator": c.comparator, "value": c.value}
                                    for m, c in self.conditions]
        if self.threshold:
            fields["threshold"] = {"comparator": self.threshold.comparator, "value": self.threshold.value}
        if self.daily_query is not None:
            fields["daily_query"] = asdict(self.daily_query)
        if self.unsupported_category:
            fields["unsupported_category"] = self.unsupported_category
        if self.computed_statistic:
            fields["computed_statistic"] = self.computed_statistic
        return fields


def _merge_sites(*groups: list[Any]) -> list[Any]:
    """Placements in order of first mention, a site given again under the same name replacing the earlier one."""
    merged: dict[str, Any] = {}
    for group in groups:
        for placement in group or []:
            merged[placement.site.name.strip().lower()] = placement
    return list(merged.values())


@dataclass(frozen=True)
class Turn:
    """What the planner needs from the conversation."""

    question: str
    previous: Optional[Plan] = None
    pending_question: Optional[str] = None
    pending_asked: Optional[str] = None
    #: Earlier (question asked, user's reply) pairs of the same clarification chain, oldest first (CHG-1175).
    pending_replies: tuple[tuple[str, str], ...] = ()

    @property
    def words(self) -> str:
        """Every user-written text the plan may rely on, earlier replies of a clarification chain included."""
        replies = [reply for _, reply in self.pending_replies]
        return "\n".join(part for part in (self.pending_question, *replies, self.question) if part)

    def prompt(self) -> str:
        """The user message for the model.

        A reply to a second or later clarifying question carries every earlier question and reply in order
        (CHG-1175): before, only the original question and the latest reply reached the model, so an earlier
        answer ("top 5") was lost and the same questions came back in a loop. A first reply is worded as before.
        """
        if self.pending_question and self.pending_replies:
            earlier = "".join(f"You asked: {asked}\nThe user replied: {reply}\n" for asked, reply in self.pending_replies)
            return (f"Original question: {self.pending_question}\n{earlier}You asked: {self.pending_asked}\n"
                    f"The user replied: {self.question}\nReturn the plan for the original question using every "
                    "reply; where replies differ, the later one wins.")
        if self.pending_question:
            return (f"Original question: {self.pending_question}\nYou asked: {self.pending_asked}\n"
                    f"The user replied: {self.question}\nReturn the plan for the original question using the reply.")
        if self.previous is not None:
            return (f"Previous plan (keep its fields unless the new message changes them): "
                    f"{json.dumps(self.previous.summary(), ensure_ascii=False)}\n\nNew message: {self.question}\n"
                    "follow_up_changes lists only the parts the new message changes. evidence quotes only words in the "
                    "new message; a value kept from the previous plan needs no evidence.")
        return self.question


def shortlist_cards(question: str, families: list[str], catalogue: dict[str, MetricEntry],
                    limit: int = CARD_SHORTLIST, *, keep: tuple[str, ...] | list[str] = (),
                    allow_snapshots: bool = True) -> list[MetricCard]:
    """Cards most relevant to the question: named families first, then word overlap.

    This narrows what the model reads; it does not choose. The model may name any metric
    on the shortlist; a metric named in the question, and the previous answer's metrics in a
    follow-up (``keep``, CHG-1081), are always included first.
    """
    words = _stems(question)
    def overlap(card: MetricCard) -> int:
        text = " ".join((card.slug.replace("_", " "), card.family, card.measures, *card.use_for,
                         catalogue[card.slug].label))
        return len(words & _stems(text))
    published = [card for card in CARDS if card.slug in catalogue]
    eligible = published
    if not allow_snapshots:
        # Present-day snapshots cannot run for this task (CHG-1160, needed by D2 in S3): not offered unless named.
        eligible = [card for card in eligible if not catalogue[card.slug].is_snapshot]
    numbers = set(re.findall(r"\d+(?:\.\d+)?", question))
    def names_it(card: MetricCard) -> bool:
        label = catalogue[card.slug].label.lower()
        threshold = set(re.findall(r"\d+(?:\.\d+)?", label))
        return card.slug in question or label in question.lower() or bool(threshold and threshold <= numbers
                                                                            and overlap(card) >= 2)
    named = [CARDS_BY_SLUG[slug] for slug in keep if slug in CARDS_BY_SLUG and slug in catalogue]
    by_name = named_metric(question, catalogue)  # "extreme heat days" without the bracket (CHG-1069d)
    named += [card for card in published if names_it(card) or card.slug == by_name]  # named snapshots stay
    ranked = sorted(eligible, key=lambda card: (-(overlap(card) + 2 * (card.family in families)), card.slug))
    return list(dict.fromkeys([*named, *ranked]))[:max(limit, len(named))]


def _card_text(card: MetricCard, entry: MetricEntry) -> str:
    related = "; ".join(f"{slug}: {why}" for slug, why in card.related)
    return (f"- {card.slug} — {entry.label} [{entry.units}]. Measures: {card.measures} Use for: "
            f"{'; '.join(card.use_for)}. Not for: {card.not_for}"
            + (f" Related: {related}." if related else "") + (f" Note: {card.notes}" if card.notes else ""))


class Planner:
    """Turns a user turn into a checked ``Plan`` with at most two short model steps."""

    def __init__(self, model: ChatModel, catalogue: dict[str, MetricEntry], places: list[Place],
                 daily: Optional[DailyClimateReader] = None, *, today: Optional[date] = None,
                 step_think: Optional[dict[str, Any]] = None,
                 blocks: Optional[Callable[[], list[Place]]] = None, read_clarity: bool = True,
                 locate: Optional[Callable[[list[Any]], list[Any]]] = None) -> None:
        """
        Args:
            read_clarity: Run the clarity reading (C-13) alongside the task step for new questions and replies.
            blocks: Loads the published block list on first use (gap fix 3); block places are refused without it.
            today: Date written into the task prompt; the current date when omitted (CHG-1067).
            step_think: Reasoning setting per planning step ("task", "metrics") that overrides the
                model's own for that step only (CHG-1084 D4); steps not listed use the model's setting.
        """
        self.step_think = dict(step_think or {})
        self.read_clarity_step = read_clarity
        self._locate = locate  # sites -> placements in published blocks (C-07)
        self._site_labels: set[str] = set()
        self._name_notes: list[str] = []  # "I read 'Kolkatta' as Kolkata" for the plan being checked (S3)
        self.model = model
        self.catalogue = catalogue
        self.places = places
        self._load_blocks = blocks
        self._blocks: Optional[list[Place]] = None
        self.daily = daily
        self.today = today

    def task_prompt(self) -> str:
        """The task-step system prompt: guide, today's date and the generated field list (CHG-1067)."""
        today = self.today or date.today()
        return _TASK_GUIDE.format(families=", ".join(FAMILIES), today=today.strftime("%d %B %Y"),
                                  fields=field_guide(TASK_SCHEMA), rulings=rulings_text())

    # ----- model steps ---------------------------------------------------------------------
    def _ask_model(self, system: str, user: str, schema: dict[str, Any], check, trace: list,
                   step: str) -> tuple[Optional[dict[str, Any]], list[str]]:
        """Ask, check, and send failed checks back at most ``MAX_REVISIONS`` times.

        A revision is asked even when the previous one repeated the same choice: at low reasoning a third
        attempt, or the retry at medium, often succeeds (S1 gate 2026-12-17: stopping on a repeat lost T39,
        W2-14 and W2-16). Repeats are to be removed by offering only valid options (S2-S5), not by stopping.
        """
        messages = [{"role": "system", "content": system}, {"role": "user", "content": user}]
        errors: list[str] = []
        think = self.step_think.get(step)
        for attempt in range(1, MAX_REVISIONS + 2):
            reply = self.model.chat(messages, schema=schema, **({"think": think} if think is not None else {}))
            checked = time.perf_counter()
            try:
                raw = parse_json(reply.text)
                errors = check(raw)
            except ModelError as exc:
                raw, errors = None, [str(exc)]
            except (TypeError, ValueError, KeyError, AttributeError) as exc:
                # A malformed field (for example objects where ids belong) goes back to the model.
                errors = [f"a field has the wrong type ({exc}); follow the JSON schema exactly"]
            trace.append({"step": step, "attempt": attempt, **({"think": think} if think is not None else {}),
                          **reply.trace_metrics(), "raw": raw, "errors": errors,
                          "check_seconds": round(time.perf_counter() - checked, 4)})
            if not errors:
                return raw, []
            messages += [{"role": "assistant", "content": reply.text},
                         {"role": "user", "content": "That is not valid: " + "; ".join(errors) + ". Return a corrected JSON."}]
        return None, errors

    def plan(self, turn: Turn, trace: list) -> tuple[Optional[Plan], list[str]]:
        """Return a checked plan, or None with the reasons the model could not fix."""
        system = self.task_prompt()
        resolved: dict[str, Any] = {}
        reading: dict[str, Any] = {}
        reading_trace: list[dict[str, Any]] = []
        reader = None
        if self.read_clarity_step and (turn.previous is None or len(_NUMBER.findall(turn.question)) >= 2):
            # The clarity reading runs alongside the task call for a new question or a reply (C-13), and for a
            # follow-up that writes two or more numbers, which may be a site's coordinates (wave 3 C-07).
            reader = threading.Thread(target=lambda: reading.update(self.read_clarity(turn, reading_trace)),
                                      name="irt-clarity", daemon=True)
            reader.start()

        def check_task(raw: dict[str, Any]) -> list[str]:
            nonlocal reader
            if reader is not None:
                reader.join()
                reader = None
                trace.extend(reading_trace)
            if reading.get("clarity") in CLARITY:
                follow_up = turn.previous is not None
                raw["clarity"] = None if follow_up else reading["clarity"]
                raw["need"] = None if follow_up else reading.get("need")
                raw["term"] = reading.get("term")
                raw["audience"] = reading.get("audience")
                sites = [Site(str(x.get("name") or "Site"), float(x["lat"]), float(x["lon"]))
                         for x in reading.get("sites") or [] if isinstance(x, dict) and "lat" in x and "lon" in x]
                # Coordinates must be written in the user's words (a check of stated numbers, wave 3 C-07).
                sites = [site for site in sites if numbers_in_words(site, turn.words)]
                if sites and self._locate is not None:
                    # Each site goes into its published block; the task step's site names give way to those blocks.
                    placements = resolved.get("placements") or self._locate(sites)
                    resolved["placements"] = placements
                    names = {site.name.strip().lower() for site in sites}
                    labels = [p.place.label for p in placements if p.place is not None]
                    self._site_labels = set(labels)
                    coords = {round(v, 6) for site in sites for v in (site.lat, site.lon)}
                    # A name inside a site's own name ("Sri City" for "Sri City's main gate") is that site.
                    kept = [n for n in raw.get("places") or [] if n.strip().lower() not in names
                            and not any(n.strip().lower() in name for name in names)
                            and not _only_coordinates(n, coords)]
                    raw["places"] = list(dict.fromkeys([*kept, *labels]))
                    if labels:
                        raw["level"] = "block"
                if (raw["clarity"] in ("goal_only", "show_me") or raw.get("task") == "unsupported") and not raw.get("families"):
                    # Goal-only messages and declines use the hazards the reading found (guided slots, offers).
                    raw["families"] = [f for f in reading.get("families") or [] if f in FAMILIES]
            alias_errors = self._earlier_site_names(raw, turn, resolved)
            if alias_errors:
                return alias_errors
            placements = resolved.get("placements")
            resolved.clear()
            if placements is not None:
                resolved["placements"] = placements
            errors, plan = self._check_task(raw, turn)
            if plan is not None:
                # The model's reading of the question (C-13, CHG-1145); code acts on it in the answer loop.
                plan.clarity = raw.get("clarity") if raw.get("clarity") in CLARITY else None
                plan.need = (raw.get("need") or "").strip() or None
                plan.term_reading = raw.get("term") if raw.get("term") in (*TERM_IDS, "measure_definition") else None
                plan.audience = raw.get("audience") if raw.get("audience") in ("personal", "professional") else None
            resolved["plan"] = plan
            return errors

        raw, errors = self._ask_model(system, turn.prompt(), TASK_SCHEMA, check_task, trace, "task")
        if raw is None:
            return None, errors
        plan: Plan = resolved["plan"]
        if resolved.get("placements"):
            plan.site_placements = list(resolved["placements"])
        self._site_labels = set()
        previous = turn.previous
        plan.known_sites = _merge_sites(getattr(previous, "known_sites", None) or [],
                                        getattr(previous, "site_placements", None) or [], plan.site_placements)
        if (self.read_clarity_step and previous is not None and not plan.follow_up_changes == ["wording"]
                and (plan.kind != "analysis" or plan.task in ("method", "briefing")
                     or set(plan.follow_up_changes) <= {"statistic"})):
            # A follow-up that could be a term question (a clarification, a decline, a method plan, or no change but
            # the statistic) gets the reading afterwards, for its term only (C-14a, CHG-1147); a briefing follow-up
            # for its audience (wave 3); other follow-ups skip it.
            reading_after = self.read_clarity(turn, trace)
            term = reading_after.get("term")
            plan.term_reading = term if term in (*TERM_IDS, "measure_definition") and plan.task != "briefing" else None
            audience = reading_after.get("audience")
            plan.audience = audience if audience in ("personal", "professional") else plan.audience
        if (previous is not None and previous.last_brief and plan.kind == "analysis"
                and plan.follow_up_changes == ["wording"]):
            # Re-explaining (CHG-1082 phase 3, CHG-1130): only the wording changes, by the model's own reading, so the
            # previous plan and its brief are reused; nothing is recomputed.
            trace.append({"step": "reexplain", "task": previous.task})
            return replace(previous, reexplain=True, follow_up_changes=["wording"]), []
        if plan.kind != "analysis" or plan.task not in METRIC_TASKS:
            return plan, []
        earlier_one_measure = turn.previous is not None and turn.previous.metrics and not turn.previous.all_hazards
        from india_resilience_tool.assistant.fingerprint import COLUMNS, ON_REQUEST
        fingerprint_slugs = {slug for _, slug, _ in (*COLUMNS, *ON_REQUEST.values())}
        named = named_metric(turn.words, self.catalogue)
        earlier_fingerprint = (turn.previous is not None and turn.previous.all_hazards and plan.task == "compare_places"
                               and len(plan.places) >= 2 and (named is None or named.slug in fingerprint_slugs))
        if earlier_fingerprint:
            # A follow-up to a hazard fingerprint that still compares places keeps the fingerprint (R-3): its columns
            # narrow to the hazard groups the user named, with hot nights and humid heat added on request (R-3 point
            # 6). The measures stay the fixed fingerprint ones; code chooses none (CHG-1185).
            plan.all_hazards = True
            plan.fingerprint_groups = sorted(hazard_groups(plan.families))
            plan.metrics = [self.catalogue[slug] for slug in self.fingerprint_slugs(plan) if slug in self.catalogue]
            trace.append({"step": "all_hazards", "places": [p.label for p in plan.places],
                          "groups": plan.fingerprint_groups, "follow_up": True})
            return plan, []
        if (plan.task == "compare_places" and len(hazard_groups(plan.families)) not in (1, 2)
                and named is None and not earlier_one_measure):
            # Places compared with no single hazard named (no hazard group, or three or more): the all-hazard
            # fingerprint, with no metric step (C-09, wave 3). Structural: the plan's own hazard groups.
            plan.all_hazards = True
            plan.metrics = [self.catalogue[slug] for _, slug, _ in COLUMNS if slug in self.catalogue]
            trace.append({"step": "all_hazards", "places": [p.label for p in plan.places]})
            return plan, []
        kept = self._kept_metrics(plan, turn)
        if kept and turn.previous is not None and not turn.previous.threshold and not turn.previous.conditions:
            # The follow-up changes neither hazard nor task, by the model's own reading: no metric call (design
            # CHG-1084 §6.2 rule 2). Code is not substituting a choice; it keeps the earlier answer's metrics.
            errors = self._check_metrics({"kind": "choose", "metrics": kept,
                                          "reason": "Kept from your earlier question."}, plan, turn)
            if not errors:
                trace.append({"step": "metrics_kept", "metrics": kept, "changes": plan.follow_up_changes})
                return plan, []
        previous = [m.slug for m in turn.previous.metrics if m.slug in self.catalogue] if turn.previous else []
        cards = shortlist_cards(turn.words, plan.families or raw.get("families") or [],
                                self.catalogue, keep=previous,
                                allow_snapshots=plan.task in ("rank", "compare_places", "screen"))
        cards = self._runnable_cards(cards, plan, turn, previous)
        system = _METRIC_GUIDE.format(task=plan.task, task_rule=_TASK_RULES[plan.task])
        follow_up = ("\nPrevious answer used: " + ", ".join(f"{slug} ({self.catalogue[slug].label})" for slug in previous)
                     + ". Keep it unless the new message asks about a different hazard or measure.") if previous else ""
        user = (f"Question: {turn.words}\nTask: {plan.task}\nPlaces: {[p.label for p in plan.places]}{follow_up}\n\n"
                "CARDS:\n" + "\n".join(_card_text(card, self.catalogue[card.slug]) for card in cards))

        def check_metrics(choice: dict[str, Any]) -> list[str]:
            return self._check_metrics(choice, plan, turn)

        # Choose or clarify, offered per call (S4, CHG-1165; were send-backs): a risk question with no named measure
        # must ask (ruling 3); a question about one hazard must choose (CHG-1069b); otherwise either.
        risk_words = bool(_RISK_WORDS.search(turn.words)) and not _names_a_metric(turn.words, self.catalogue)
        kinds = (("clarify",) if plan.task in RISK_SENSITIVE_TASKS and risk_words
                 else ("choose",) if len(plan.families) == 1 and not risk_words else ("choose", "clarify"))
        schema = metric_schema(plan.task, [card.slug for card in cards], kinds=kinds)
        choice, errors = self._ask_model(system, user, schema, check_metrics, trace, "metrics")
        if choice is None:
            return None, errors
        return plan, []

    _CLARITY_PROMPT = (
        "You read a message to a climate data assistant for Indian districts and blocks and say how clear it is. "
        "Return JSON with six fields.\n"
        "clarity: goal_only when the user states a goal, a job they have or a worry and asks no question about a "
        "result yet (at most whether you can help); a question asking which actions, interventions or policies to "
        "take is clear, not goal_only; "
        "partly_clear when the question names no specific measure, only a broad hazard (heat, rain, drought, "
        "flooding), or no hazard and no place, so different measures, periods or comparisons would give different "
        "answers; clear when it names a specific measure (for example days above 35 °C, hot nights, the wettest "
        "five days, drought months) or asks what a term means; also clear when it asks about the climate or hazards in "
        "general for a named place without singling out one hazard, which that place's full hazard profile answers "
        "(user ruling 2026-12-20); show_me when the user asks you to just show "
        "something or to choose for them.\n"
        "need: for goal_only or show_me, the user's purpose in a few of their own words, else null.\n"
        "families: the hazard groups the message names or clearly means, from: {families}; [] when it names none.\n"
        "term: only when the message asks what an IRT term or choice means or why IRT uses it (not when it asks for "
        "results under a scenario, period or statistic), which one: scenarios (SSP2-4.5, SSP5-8.5, "
        "emissions pathways), periods (the 20-year windows), baseline (the 1990-2010 reference), ensemble (the "
        "median or mean of climate models), downscaling, measure_definition (what a measure counts or how it is "
        "calculated), other (another term); null when it asks no such thing.\n"
        "audience: for a request for a briefing, card, memo or note, who it is for: personal (themselves, family, "
        "neighbours) or professional (an organisation, officials, a committee); null otherwise.\n"
        "sites: each site the user gives with a latitude and a longitude, as name, lat and lon, with the numbers "
        "copied from the message (decimal degrees); [] when the message gives no coordinates.\n"
        "When an earlier exchange is shown, judge the latest message in that context. Return only the JSON.")
    CLARITY_SCHEMA: dict[str, Any] = {"type": "object", "properties": {
        "clarity": {"type": "string", "enum": list(CLARITY)},
        "need": _NULLABLE_STRING,
        "families": {"type": "array", "maxItems": 4, "items": {"type": "string", "enum": list(FAMILIES)}},
        "term": {"type": ["string", "null"], "enum": [*TERM_IDS, "measure_definition", None]},
        "sites": {"type": "array", "maxItems": 10, "items": {"type": "object", "properties": {
            "name": {"type": "string"}, "lat": {"type": "number"}, "lon": {"type": "number"}},
            "required": ["name", "lat", "lon"]}},
        "audience": {"type": ["string", "null"], "enum": ["personal", "professional", None]}},
        "required": ["clarity", "need", "families", "term", "sites", "audience"]}

    def read_clarity(self, turn: Turn, trace: list) -> dict[str, Any]:
        """The model's reading of how clear a message is, its purpose and the hazards it names (C-13, CHG-1145).

        A separate small call, run alongside the task step so the task prompt is unchanged and no time is added
        in series. ``{}`` when the model cannot be read.
        """
        def check(raw: dict[str, Any]) -> list[str]:
            return [] if raw.get("clarity") in CLARITY and isinstance(raw.get("families", []), list) else [
                f"clarity must be one of {list(CLARITY)}"]
        try:
            raw, _ = self._ask_model(self._CLARITY_PROMPT.format(families=", ".join(FAMILIES)), turn.prompt(),
                                     self.CLARITY_SCHEMA, check, trace, "clarity")
        except ModelError:
            return {}
        return raw or {}

    # ----- step 1 checks -------------------------------------------------------------------
    def blocks(self) -> list[Place]:
        """The published block list, loaded on first use; [] without a loader."""
        if self._blocks is None:
            self._blocks = self._load_blocks() if self._load_blocks is not None else []
        return self._blocks

    def _resolve_blocks(self, names: list[str], state: Optional[str],
                        turn: Turn) -> tuple[list[Place], list[str], list[str], list[str]]:
        """Blocks named as places: found, missing, clarification options, and reasons to send back (gap fix 3).

        A name that is also a district ("Nagpur") is read as the block only when the question literally says
        "block" (a fact of what the user wrote, like a stated number); otherwise the plan goes back to district
        level. Code checks names against the published lists; it does not interpret the wording.
        """
        found: list[Place] = []
        missing: list[str] = []
        options: list[str] = []
        earlier = (" The previous answer ranked blocks; this new question does not ask about a block."
                   if turn.previous is not None and turn.previous.level == "block" else "")
        for name in names:
            match = self._block_match(name, state)
            as_district = self._district_match(name, state)
            if (match.matches and as_district.kind == "district" and as_district.matches and name not in self._site_labels
                    and not _SAYS_BLOCK.search(turn.words)):
                return [], [], [], [f"\"{name}\" names a district and the question does not say block: set level to "
                                    f"district.{earlier}"]
            if len(match.matches) > 1:
                options += [place.label for place in match.matches]
            elif match.matches:
                found.append(match.matches[0])
            elif as_district.matches:
                return [], [], [], [f"\"{name}\" is a district, not a published block: set level to district.{earlier}"]
            else:
                in_scope = [b for b in self.blocks() if not state or b.state == state]
                close = close_names(name, [b.block or "" for b in in_scope])
                matched = [b for b in in_scope if b.block in close]
                if len(close) == 1 and len(matched) == 1:  # a misspelt block name (S3, CHG-1164)
                    found.append(matched[0])
                    self._name_notes.append(f"I read \"{name}\" as {matched[0].label}.")
                elif matched:
                    options += [b.label for b in matched]
                else:
                    missing.append(name)
        return list(dict.fromkeys(found)), missing, options, []

    def _district_match(self, name: str, state: Optional[str]):
        """``resolve_place`` within the state, else in any state (S3, CHG-1164).

        A state only narrows an ambiguous name; it never hides a place published elsewhere. W3-13 (S3 gate
        2026-12-18): "The one near Pune" set the state to Maharashtra and four Gujarat, Tamil Nadu and Andhra
        Pradesh blocks in the same comparison stopped matching.
        """
        match = resolve_place(name, self.places, state)
        return match if match.matches or not state else resolve_place(name, self.places, None)

    def _block_match(self, name: str, state: Optional[str]):
        """``resolve_block`` within the state, else in any state (S3, CHG-1164; see ``_district_match``)."""
        match = resolve_block(name, self.blocks(), state)
        return match if match.matches or not state else resolve_block(name, self.blocks(), None)

    def _resolve_places(self, names: list[str], state: Optional[str]) -> tuple[list[Place], list[str], list[str]]:
        """Canonical districts, names that matched nothing, and clarification options for ambiguous names."""
        pool = self.places
        found: list[Place] = []
        missing: list[str] = []
        options: list[str] = []
        for name in names:
            match = self._district_match(name, state)
            if match.kind == "state":
                continue
            if not match.matches:
                # A misspelt district name (S3, CHG-1164): one clear published match is used and disclosed,
                # several close ones are asked about; code owns the list of names (P6).
                in_scope = [p for p in pool if not state or p.state == state]
                close = close_names(name, [p.district for p in in_scope])
                matched = [p for p in in_scope if p.district in close]
                if len(close) == 1 and len(matched) == 1:
                    found.append(matched[0])
                    self._name_notes.append(f"I read \"{name}\" as {matched[0].label}.")
                elif matched:
                    options += [p.label for p in matched]
                else:
                    missing.append(name)
            elif len(match.matches) > 1:
                options += [place.label for place in match.matches]
            else:
                found.append(match.matches[0])
        return list(dict.fromkeys(found)), missing, options

    def _selections(self, plan: Plan, raw: dict[str, Any], turn: Turn) -> list[str]:
        """Fill scenario, period and statistic: the user's words, then the conversation, then defaults.

        The model quotes the user's words behind each selection (``evidence``, CHG-1084). Since S2
        (CHG-1163, decision D1) the quotes are not checked against the user's spelling: a reading of
        everyday wording is disclosed in the answer. Code repairs instead of sending back: a literal
        value it reads in the question wins (a literal quote counts only when the question states that
        value); a value with no words behind it falls back to the earlier turn or the default; comparison
        shapes are set by code. Reference wording ("baseline", "historical", "1990-2010") is the
        comparison when a later time or scenario is also named, and the selection itself otherwise
        (CHG-1036). A value the user named anywhere in the question is labelled as theirs.
        """
        errors: list[str] = []
        wording = stated_selections(turn.words, _PERIODS, (self.today or date.today()).year)
        if wording.baseline_only and (raw.get("scenario") not in (None, BASELINE[0])
                                      or raw.get("period") not in (None, BASELINE[1])):
            # Reference wording with a later time the code could not read ("from the baseline if emissions keep
            # rising"): the reference is the comparison, not a contradiction of the model's reading (CHG-1079).
            wording = StatedSelections(None, None, baseline_comparison=True, notes=wording.notes)
        if raw.get("scenario") == BASELINE[0] and (wording.baseline_comparison
                                                   or raw.get("period") not in (None, BASELINE[1])):
            # S2 (CHG-1163): historical runs exist only for 1990-2010, so historical with a later time, or with
            # reference wording beside a later time, is the comparison. Code moves it instead of sending it back.
            raw = {**raw, "scenario": None, "compare_scenario": BASELINE[0], "compare_period": BASELINE[1],
                   "period": None if raw.get("period") == BASELINE[1] else raw.get("period")}
        stated = {"scenario": wording.scenario, "period": wording.period, "statistic": stated_statistic(turn.words)}
        named = {"scenario": named_scenarios(turn.words),
                 "period": named_periods(turn.words, _PERIODS, (self.today or date.today()).year),
                 "statistic": {stated["statistic"]} - {None}}
        evidence = raw.get("evidence") if isinstance(raw.get("evidence"), dict) else {}
        year = (self.today or date.today()).year
        # S2 (CHG-1163, user decision D1 2026-12-17): the quotes are not checked against the user's spelling. A
        # reading of everyday wording is disclosed in the answer ("read 'pessimistic conditions' as SSP5-8.5") so
        # the user can correct it; values code reads literally (years, decades, SSP codes, mean/median) win.
        for name in ("scenario", "period", "statistic"):
            proposed, said = raw.get(name), stated[name]
            inherited = turn.previous.origins.get(name) if turn.previous else None
            quote = (evidence.get(name) or "").strip() or None
            literal = literal_value(name, quote, _PERIODS, year) if quote else None
            if literal and literal != said and literal not in named[name]:
                # A quote that is a literal value ("ssp585", "2060-2080") the question does not state is not the
                # user's words (W3-05, S2 gate 2026-12-17: values from an earlier turn were labelled as the user's).
                # A fact check of the value code reads, not of spelling.
                literal = quote = None
            carried = proposed and inherited is not None and proposed == getattr(turn.previous, name)
            if said and proposed and proposed != said:
                proposed = said  # the user's literal value, read by code, wins (was a send-back)
            elif proposed and literal and literal != proposed:
                proposed = literal  # a quote stating a value literally sets that value (was checks 4 and 5)
            elif proposed and not quote and not said and proposed not in named[name] and not carried:
                proposed = None  # no words behind it: the earlier turn's value or the default applies (was check 2)
            if said:
                choice = Choice(said, USER)
            elif proposed in named[name] or (proposed and literal == proposed):
                choice = Choice(proposed, USER)
            elif carried:
                choice = Choice(proposed, inherited.origin, inherited=True, quote=inherited.quote)  # earlier question
            elif proposed:
                # Everyday wording the model read: disclosed as its reading of the quoted words (ruling 7, CHG-1084).
                choice = Choice(proposed, MODEL, quote=quote)
            elif inherited is not None:
                choice = Choice(getattr(turn.previous, name), inherited.origin, inherited=True)
            else:
                choice = Choice(DEFAULTS[name], DEFAULT)
            plan.origins[name] = choice
            setattr(plan, name, choice.value)
        if plan.period not in _PERIODS:
            errors.append(f"period must be one of {sorted(_PERIODS)} (mid-century = 2040-2060), not {plan.period!r}")
        if plan.scenario == "historical" and plan.period != DEFAULTS["baseline_period"]:
            # Historical runs cover only 1990-2010 (S2 repair; was a send-back).
            plan.period = DEFAULTS["baseline_period"]
            plan.origins["period"] = Choice(plan.period, DEFAULT)
        if raw.get("compare_scenario") == BASELINE[0] and raw.get("compare_period") not in (None, BASELINE[1]):
            # Historical runs cover only 1990-2010 (S2 repair; was a send-back, CHG-1079).
            raw = {**raw, "compare_period": BASELINE[1]}
        derived_comparison = False
        later = sorted(p for p in named["period"] if p != BASELINE[1])
        if plan.task == "compare_periods" and len(later) >= 2 and BASELINE[0] not in named["scenario"]:
            # Two later periods named ("between the 2030s and the 2070s"): the earlier one is the comparison.
            if raw.get("compare_period") in (None, BASELINE[1]):  # S2: code sets it (was a send-back for 1990-2010)
                raw = {**raw, "compare_scenario": plan.scenario, "compare_period": later[0]}
                derived_comparison = True  # read by code from two named later periods
                if plan.period not in later[1:]:  # the later named period is the one compared (S2 repair)
                    plan.period = later[-1]
                    plan.origins["period"] = Choice(plan.period, USER)
        if plan.origins.get("period") is not None and plan.origins["period"].origin == USER:
            plan.selection_notes += [note for note in wording.notes if note not in plan.selection_notes]
        if raw.get("low_emission_request") and plan.scenario == "ssp245":
            plan.selection_notes.append(LOW_EMISSION_NOTE)
        compare_period = raw.get("compare_period")
        if compare_period and compare_period not in _PERIODS:
            errors.append(f"compare_period must be a period code such as 1990-2010, not {compare_period!r}; "
                          "period holds the later period and compare_period the earlier one")
        if raw.get("compare_period") or raw.get("compare_scenario"):
            plan.compare_period = raw.get("compare_period") or DEFAULTS["baseline_period"]
            # A later comparison period with no scenario keeps the question's scenario: historical runs cover only
            # 1990-2010 (CHG-1079 follow-up; was historical 2020-2040, an impossible selection).
            plan.compare_scenario = raw.get("compare_scenario") or (
                DEFAULTS["baseline_scenario"] if plan.compare_period == DEFAULTS["baseline_period"] else plan.scenario)
        elif plan.task == "compare_periods":
            plan.compare_scenario, plan.compare_period = DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]
        if plan.task == "threshold_crossing" and plan.origins.get("period", Choice("", USER)).origin != USER:
            # A crossing runs over the whole series; an unstated period is not used, so it is not disclosed.
            plan.origins.pop("period", None)
        comparison_quote = (evidence.get("comparison") or "").strip() or None
        if plan.compare_period:
            pair = (plan.compare_scenario, plan.compare_period)
            if plan.compare_period in named["period"] and (plan.compare_scenario in named["scenario"]
                                                            or plan.compare_scenario == plan.scenario):
                origin = USER
            elif pair == (DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]):
                # The 1990-2010 reference: the user's reading when they worded it, else the default (ruling 7).
                origin = MODEL if comparison_quote else DEFAULT
            elif not comparison_quote and not derived_comparison:
                # No words behind a comparison other than the 1990-2010 reference: the reference applies (S2 repair;
                # was check 2 for comparisons, a send-back).
                plan.compare_scenario, plan.compare_period = DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"]
                origin = DEFAULT
            else:
                origin = MODEL
            plan.origins["compare_period"] = Choice(plan.compare_period, origin,
                                                    quote=comparison_quote if origin == MODEL else None)
        return errors

    def _check_task(self, raw: dict[str, Any], turn: Turn) -> tuple[list[str], Optional[Plan]]:
        task = raw.get("task")
        if task not in TASKS:
            return [f"task must be one of {list(TASKS)}"], None
        goal_only = raw.get("clarity") == "goal_only"
        if task == "clarify":
            question = (raw.get("clarify_question") or "").strip()
            options = [o for o in raw.get("clarify_options") or [] if o.strip()][:4]
            if goal_only:
                # A goal-only opener: code builds the guided question and its options (C-13 design §3); the places
                # it names are kept when they resolve, so the question is not asked again.
                places, state = self._goal_places(raw, turn)
                return [], Plan("clarify", task=None, places=places, state=state,
                                level="block" if places and all(p.block for p in places) else "district",
                                families=[f for f in raw.get("families") or [] if f in FAMILIES],
                                clarify_question=question or None, clarify_options=options)
            if not question or len(options) < 2:
                return ["a clarification needs a question and two to four options"], None
            if _DEFINITION_QUESTION.search(" ".join([question, *options])):
                return ["do not ask about a hazard's threshold or definition at this step: choose the task, and the "
                        "next step offers the published metrics and asks for a cutoff only if one is needed"], None
            places, state = self._goal_places(raw, turn) if raw.get("clarity") == "partly_clear" else ([], None)
            return [], Plan("clarify", task=None, clarify_question=question, clarify_options=options, places=places,
                            state=state, families=[f for f in raw.get("families") or [] if f in FAMILIES])
        if task == "unsupported":
            category = raw.get("unsupported_category")
            if category in (None, "other", "missing_metric") and _MISSING_SELECTION.search(raw.get("unsupported_reason") or ""):
                return ["a missing period, scenario, statistic or threshold is not a reason to decline: defaults apply "
                        "and the next step chooses among the published metrics; choose the task the question asks for"], None
            # Places and hazards named are kept (when they resolve) so the decline can offer what IRT can show.
            places, state = self._goal_places(raw, turn)
            return [], Plan("unsupported", task="unsupported", places=places, state=state,
                            families=[f for f in raw.get("families") or [] if f in FAMILIES],
                            unsupported_category=category if category in UNSUPPORTED_CATEGORIES else "other",
                            unsupported_reason=(raw.get("unsupported_reason") or "").strip() or None)
        daily = raw.get("daily") or {}
        if (task == "daily" and daily.get("statistic") == "count" and daily.get("operation") == "series"
                and daily.get("daily_value") in _PUBLISHED_YEARLY_COUNTS.get(daily.get("variable"), ())
                and daily.get("daily_comparator") in (">", "≥") and not daily.get("months")
                and f"{daily.get('first_year')}-{daily.get('last_year')}" in _PERIODS):
            # A yearly count at a published threshold (days at or above 35 °C, nights above 25 °C) over a published
            # period is a published metric (structural check of the numbers): code uses it (S3; was a send-back).
            task = raw["task"] = "compare_periods" if raw.get("places") else "rank"
        prev = turn.previous
        if (task == "briefing" and prev is not None and prev.kind == "analysis"
                and (prev.task in ("rank", "screen") or len(prev.places) >= 2 or prev.site_placements
                     or prev.level == "block")):
            # A write-up of the earlier answer (wave 3): places, scope and measures carry over before any place name
            # in the new message is resolved (site names and neighbourhoods are not published places).
            plan = Plan("analysis", task="briefing", places=list(prev.places), state=prev.state, level=prev.level,
                        families=[f for f in dict.fromkeys(raw.get("families") or []) if f in FAMILIES]
                        or list(prev.families), follow_up_changes=[c for c in raw.get("follow_up_changes") or []
                                                                   if c in FOLLOW_UP_PARTS])
            plan.scope_district, plan.metrics = prev.scope_district, list(prev.metrics)
            plan.conditions, plan.limit, plan.all_hazards = list(prev.conditions), prev.limit, prev.all_hazards
            plan.site_placements, plan.briefing_from = list(prev.site_placements), prev
            sites = [p for p in _merge_sites(prev.known_sites, prev.site_placements) if p.place is not None]
            if prev.site_placements and len({p.place.label for p in sites}) > len(plan.places):
                # A write-up after a turn about some of the sites covers every site given so far (W3-08).
                plan.site_placements = sites
                plan.places = list({p.place.label: p.place for p in sites}.values())
            return self._selections(plan, raw, turn), plan
        level = raw.get("level") or "district"
        state = raw.get("state")
        known_states = {place.state for place in self.places}
        self._name_notes = []
        if state and state not in known_states:
            matches = [s for s in known_states if s.lower() == state.lower()] or close_names(state, list(known_states))
            if not matches and resolve_place(state, self.places, None).kind == "district":
                # A district in the state field ("Nagpur", W2-13): it is a place, not the area (S3, CHG-1164).
                raw = {**raw, "places": [*(raw.get("places") or []), state]}
                state, matches = None, [None]
            if len(matches) != 1:
                return [f"{state} is not a published state name"], None
            if matches[0] is not None and matches[0].lower() != state.lower():  # a misspelt state (S3, CHG-1164)
                self._name_notes.append(f"I read \"{state}\" as {matches[0]}.")
            state = matches[0]
        names = [name for name in raw.get("places") or [] if name.strip()]
        state_names = [name for name in names if name.lower() in {s.lower() for s in known_states}]
        if state_names and task in ("rank", "spatial_agreement", "screen") and not state:
            state = next(s for s in known_states if s.lower() == state_names[0].lower())
        if task in STATE_SCOPED_TASKS and not state and not names:
            # A state the user named but the plan left out would silently widen the scope to India (CHG-1068).
            named = _named_states(turn.words, known_states)
            if named:
                return [f"the user named {named[0]}: put it in state (state is null only for all of India)"], None
        if level == "block" and task == "spatial_agreement":
            # Model agreement is published for districts only, but a block ranking reports how often each listed block
            # stays on the list model by model: a block-level stability question runs as that ranking instead of
            # silently answering for districts (CHG-1186; W3-29 class).
            task = plan.task = "rank"
        if level == "block" and task not in ("rank", "screen") and task not in BLOCK_PLACE_TASKS:
            # Task works on districts only: code sets the level (S3, CHG-1164; was a send-back, J3-08).
            level = "district"
        named_places = [n for n in names if n not in state_names]
        if task in ("rank", "screen") and len(named_places) >= 2:
            # Several named blocks to order ("Sanand, Hosur or Sri City: which is safest?") are a comparison of
            # those blocks, not a ranking of an area (S4, CHG-1165; were send-backs ending in errors, W3-01, W3-03).
            # Names that match nothing (a site such as Sri City) are left to the comparison's site question.
            in_districts = [bool(self._district_match(n, state).matches) for n in named_places]
            in_blocks = [bool(self._block_match(n, state).matches) for n in named_places]
            if sum(in_blocks) >= 2 and not any(in_districts):
                task, level = "compare_places", "block"
        if task in BLOCK_PLACE_TASKS and named_places and not any(n in self._site_labels for n in named_places):
            # The level follows the published names (S3, CHG-1164; were send-backs): every name a block and none a
            # district -> block; every name a district and the question not saying "block" -> district.
            as_district = [bool(self._district_match(n, state).matches) for n in named_places]
            as_block = [bool(self._block_match(n, state).matches) for n in named_places]
            if level == "district" and all(as_block) and not any(as_district):
                level = "block"
            elif level == "block" and all(as_district) and (not any(as_block) or not _SAYS_BLOCK.search(turn.words)):
                level = "district"
        if level == "block" and task in ("rank", "screen") and len(names) - len(state_names) > 1:
            # One named district scopes a block ranking to that district (wave 1 gap fix 2, C-06).
            return ["a block ranking covers one named state or one named district: name at most one district in "
                    "places"], None
        wanted = [n for n in names if n not in state_names]
        if level == "block" and task in BLOCK_PLACE_TASKS:
            places, missing, options, block_errors = self._resolve_blocks(wanted, state, turn)
            if block_errors:
                return block_errors, None
        else:
            places, missing, options = self._resolve_places(wanted, state)
        plan = Plan("analysis", task=task, places=places, state=state, level=level,
                    families=[f for f in dict.fromkeys(raw.get("families") or []) if f in FAMILIES],
                    follow_up_changes=([c for c in dict.fromkeys(raw.get("follow_up_changes") or [])
                                        if c in FOLLOW_UP_PARTS] if turn.previous is not None else []))
        plan.selection_notes += [n for n in self._name_notes if n not in plan.selection_notes]  # misspelt names
        if options and turn.pending_question:
            # A reply to "Which place do you mean?" that writes one option's district ("the one near Pune") picks that
            # option: a literal name from the code-built options, not a reading of the wording (W3-13).
            pool = {p.label: p for p in [*self.blocks(), *self.places]}
            picked = [pool[o] for o in options if o in pool and re.search(
                rf"(?<!\w){re.escape(pool[o].district)}(?!\w)", turn.question, re.IGNORECASE)]
            one_name = len({(pool[o].block or pool[o].district) for o in options if o in pool}) == 1
            if len(picked) == 1 and one_name:  # only when the options are all the same ambiguous name
                places = plan.places = list(dict.fromkeys([*places, *picked]))
                options = []
        distinct = list(dict.fromkeys(p.label for p in places))
        if task in ("compare_places", "fingerprint") and len(distinct) > MAX_COMPARE_PLACES:
            # A comparison takes two to five places (user decision 2026-12-13, C-09); more is a count, not a reading,
            # so code asks which ones instead of comparing them all or dropping some silently (CHG-1185).
            return [], Plan("clarify", task=task, places=places, state=state, level=level,
                            families=list(plan.families),
                            clarify_question=(f"IRT compares up to {MAX_COMPARE_PLACES} places at a time, and this "
                                              f"would make {len(distinct)}: {', '.join(distinct)}. Which "
                                              f"{MAX_COMPARE_PLACES} should I compare?"))
        if options:
            return [], Plan("clarify", task=task, places=places, state=state, level=level,
                            clarify_question="Which place do you mean?", clarify_options=options[:6])
        if missing and goal_only and not places:
            # A goal-only opener names an area loosely ("western Odisha"): the guided question asks for the place,
            # so unmatched names are not sent back (C-13). Names that are blocks, and a written state, still count.
            missing = []
            plan.places, state = self._goal_places(raw, turn)
            plan.state = state
            if plan.places and all(p.block for p in plan.places):
                plan.level = level = "block"
            places = plan.places
        if missing:
            blocks = [b for name in missing for b in resolve_block(name, self.blocks(), state).matches[:1]]
            if level == "district" and blocks:
                # "How does Hingna compare with Kamptee?": the names are blocks, not districts (gap fix 3).
                return [f"{blocks[0].block} is a block of {blocks[0].district} district, not a district: set level to "
                        "block"], None
            unpublished = [name for name in missing if not resolve_block(name, self.blocks(), None).matches
                           and not resolve_place(name, self.places, None).matches]
            if unpublished == missing and not places and task not in ("compare_places", "fingerprint", "rank",
                                                                     "screen", "spatial_agreement"):
                # The model kept only the unpublished name ("Velachery") although the user also wrote a published
                # district ("my area in Chennai"): a literal name in the user's words, checked like a stated number.
                written = list(dict.fromkeys(
                    p for p in self.places if p.district.lower() not in {m.lower() for m in missing}
                    and re.search(rf"(?<!\w){re.escape(p.district)}(?!\w)", turn.words, re.IGNORECASE)))
                if len(written) == 1:
                    places = plan.places = written
                    plan.level = level = "district"
            if unpublished == missing and places and not _only_coordinates_any(missing):
                names_text = " and ".join(missing)
                if task in ("compare_places", "fingerprint"):
                    # A candidate that is not a published name ("Sri City") is asked for as a site: its location,
                    # never a guessed block; the published candidates are kept (wave 3, C-07; W3-01).
                    found = ", ".join(p.label for p in places)
                    return [], Plan("clarify", task=task, places=places, state=state, level=level,
                                    families=list(plan.families), clarify_slot="site", unplaced_names=list(missing),
                                    clarify_question=(f"I found {found}. {names_text} is not a published place name, "
                                                      "so I need its location: give its coordinates (latitude, "
                                                      "longitude) or the block it is in."))
                if len(places) == 1 and task not in ("rank", "screen", "spatial_agreement"):
                    # A neighbourhood named with its published place ("my area in Chennai ... Velachery"): answer
                    # for the published place and say there are no values for the smaller name (W3-18).
                    plan.selection_notes.append(
                        f"{names_text} is not a published place name, so IRT has no separate values for it; the "
                        f"values are for the whole of {places[0].label}.")
                    missing = []
            if missing:
                return [f"{', '.join(missing)} did not match a published {level}; spell it as the user wrote it, "
                        "or use clarify"], None
        if task in ("rank", "screen") and level == "district" and len(places) == 1 and places[0].level == "district":
            # A ranking of one district has nothing to rank: rank its blocks (S3, CHG-1164; was a send-back, J3-07).
            level = plan.level = "block"
        if level == "block" and task in ("rank", "screen") and len(places) == 1:
            # "Which blocks in Nagpur district ...": rank only that district's blocks (gap fix 2, C-06). The place
            # stays in the plan so a follow-up carries the scope.
            plan.scope_district, plan.state = places[0].district, places[0].state
            state = plan.state
        if (level == "block" and task in ("rank", "screen") and not state and not wanted and prev is not None
                and prev.state and prev.level == "block" and "place" not in plan.follow_up_changes):
            # A follow-up on a block ranking or screen that does not change the area keeps it (C-01; W3-28 asked
            # "which district?" after an Odisha block ranking).
            state = plan.state = prev.state
            if prev.scope_district:
                plan.scope_district, plan.places = prev.scope_district, list(prev.places)
                places = plan.places
        if level == "block" and task in ("rank", "screen") and not state:
            # The area may be written in the question though the model left it out ("Which blocks in Nagpur district
            # ...", J3-05; "Do the same for Wardha district", J3-07): a published name in the user's words is a fact
            # code reads, like a stated number. One district scopes the ranking; one state sets the area.
            written = list({p.label: p for p in self.places if re.search(
                rf"(?<!\w){re.escape(p.district)}(?!\w)", turn.words, re.IGNORECASE)}.values())
            named_state = _named_states(turn.words, known_states)
            if len(written) == 1:
                places = plan.places = written
                plan.scope_district, plan.state = written[0].district, written[0].state
                state = plan.state
            elif len(named_state) == 1:
                state = plan.state = named_state[0]
        if level == "block" and task in ("rank", "screen") and not state:
            # No area named or written: code asks (S3, CHG-1164; was a send-back).
            return [], Plan("clarify", task=task, level="block", families=list(plan.families),
                            clarify_question="Which state or district should the block ranking cover?",
                            clarify_options=[])
        if (task in SINGLE_PLACE_TASKS and not places and prev is not None and prev.task in ("rank", "screen")
                and "place" not in plan.follow_up_changes):
            # "How stable is that list across the models?" after a ranking is about the list, not one place (W3-29):
            # code repeats the earlier ranking, which reports how many models select each place (S4, CHG-1165;
            # was a send-back).
            task = plan.task = prev.task
            plan.state, plan.level, plan.scope_district = prev.state, prev.level, prev.scope_district
            places = plan.places = list(prev.places)
            state, level = plan.state, plan.level
        if task in SINGLE_PLACE_TASKS and len(places) != 1:
            if not places:
                return [], Plan("clarify", task=task, state=state, families=list(plan.families),
                                clarify_question="Which district do you mean?", clarify_options=[])
            if task in ("profile", "compare_periods") and 2 <= len(places) <= 10:
                # Several places for a one-place view: compare them (S4, CHG-1165; was a send-back).
                task = plan.task = "compare_places"
            else:
                return [f"task {task} needs exactly one place; use compare_places for several"], None
        if task == "compare_places" and not 2 <= len(places) <= 10:
            return ["compare_places needs two to ten named places"], None
        if task in ("compare_periods", "model_agreement", "threshold_crossing") and plan.families == ["river flooding"]:
            # River flood maps are present-day snapshots, so a change over time uses heavy rainfall, the closest
            # projected driver, said plainly, with the flood map offered (user decision D2, 2026-12-17; S3).
            plan.families = ["extreme rainfall"]
            plan.flood_substituted = True
            plan.selection_notes.append(RIVER_FLOOD_NOTE)
        if task == "profile" and len(plan.families) == 1:
            # A profile is the overview when no single hazard is named; one named hazard means that hazard's change
            # over time (S3, CHG-1164; was a send-back; "Tell me more about the hot nights" after a profile).
            task = plan.task = "compare_periods"
        if task == "briefing":
            # District briefing (CHG-1111, C-05): one district; no metric step; the focus comes from the families.
            if level == "block" and len(places) != 1:
                return ["a briefing covers one district: set level to district and put the district in places"], None
            replied_to_focus = bool(turn.pending_asked and turn.pending_asked.startswith(FOCUS_QUESTION))
            if replied_to_focus and turn.question.strip().lower() == FOCUS_OPTIONS[0].lower():
                plan.families = []  # the user picked our own "All the headline hazards" option (exact match)
            if not plan.families and not replied_to_focus:
                # No hazard named: suggest the headline hazards and ask (decision 2026-12-08, journey J3-20).
                return [], Plan("clarify", task="briefing", places=places, state=state,
                                clarify_question=FOCUS_QUESTION, clarify_options=list(FOCUS_OPTIONS))
            return self._selections(plan, raw, turn), plan
        if task == "advice":
            plan.kind = "unsupported"
            plan.unsupported_category = "advice"
            errors = self._selections(plan, raw, turn) if places else []
            return errors, plan
        limit = raw.get("limit")
        if limit is not None:
            if not 1 <= int(limit) <= MAX_LIMIT:
                return [f"limit must be between 1 and {MAX_LIMIT}"], None
            plan.limit = int(limit)
        elif turn.previous is not None and turn.previous.task == task:
            plan.limit = turn.previous.limit
        daily = raw.get("daily") or {}
        if (task == "daily" and daily.get("variable") in ("tasmax", "tasmin", "tas")
                and daily.get("statistic") in ("count", "spell") and daily.get("daily_value") is None):
            # "How many hot days" names a published hazard, not a custom daily count (CHG-1078): code uses the
            # published measures (S3, CHG-1164; was a send-back).
            task = plan.task = "compare_periods" if len(places) == 1 else "rank"
        errors = [] if task in ("method", "daily") else self._selections(plan, raw, turn)
        if task == "daily":
            errors += self._check_daily(plan, raw.get("daily"), turn)
        if task == "threshold_crossing" and self.daily is not None and self.daily.products:
            unpublished = [t for t in _celsius_thresholds(turn.words) if t not in _PUBLISHED_CELSIUS]
            if unpublished:
                errors.append(f"no published metric uses {unpublished[0]:g}°C; use task daily with that daily threshold")
        return errors, plan

    def _goal_places(self, raw: dict[str, Any], turn: Turn) -> tuple[list[Place], Optional[str]]:
        """Places a goal-only message names that resolve to one published district or block, and its state.

        Unmatched or ambiguous names are left for the guided place question; a state counts when the model
        gives it or the message writes a published state name.
        """
        known_states = {place.state for place in self.places}
        state = raw.get("state") if raw.get("state") in known_states else None
        state = state or next(iter(_named_states(turn.words, known_states)), None)
        found: list[Place] = []
        for name in raw.get("places") or []:
            if not name.strip() or name.lower() in {s.lower() for s in known_states}:
                continue
            district = resolve_place(name, self.places, state)
            if district.kind == "district" and len(district.matches) == 1:
                found.append(district.matches[0])
                continue
            block = resolve_block(name, self.blocks(), state)
            if len(block.matches) == 1:
                found.append(block.matches[0])
        if found and len({p.level for p in found}) > 1:
            found = [p for p in found if p.level == "block"]  # a block named with its district is the block
        return list(dict.fromkeys(found)), state or (found[0].state if found else None)

    def _check_daily(self, plan: Plan, daily: Optional[dict[str, Any]], turn: Turn) -> list[str]:
        if self.daily is None or not self.daily.products:
            plan.kind, plan.unsupported_category = "unsupported", "missing_metric"
            plan.unsupported_reason = "No daily climate series are installed for custom daily calculations."
            return []
        if not daily or not daily.get("variable") or not daily.get("statistic") or not daily.get("operation"):
            return ["task daily needs daily.variable (pr, tasmax, tasmin or tas), daily.statistic and daily.operation"]
        unstated = [str(value) for value in (daily.get("daily_value"), daily.get("annual_value"))
                    if value is not None and not _stated(value, turn.words)]
        if unstated:
            return [f"the user did not state {', '.join(unstated)}; ask for the threshold with clarify"]
        windows = tuple(tuple(w) for w in daily.get("windows") or [] if len(w) == 2)
        request = DailyRequest(
            variable=daily.get("variable", ""), source="projection",  # observed answers out of scope (CHG-1112)
            scenario=stated_selections(turn.words, _PERIODS).scenario,
            first_year=daily.get("first_year"), last_year=daily.get("last_year"),
            months=tuple(daily.get("months") or ()), statistic=daily.get("statistic", "mean"),
            operation=daily.get("operation", "series"), daily_comparator=daily.get("daily_comparator"),
            daily_value=daily.get("daily_value"), annual_comparator=daily.get("annual_comparator"),
            annual_value=daily.get("annual_value"), windows=windows)
        try:
            plan.daily_query, plan.daily_product = build_daily_query(request, self.daily, plan.places[0])
        except DailyRequestError as exc:
            plan.kind, plan.unsupported_category, plan.unsupported_reason = "unsupported", "missing_metric", str(exc)
        return []

    # ----- step 2 checks -------------------------------------------------------------------
    def _check_metrics(self, choice: dict[str, Any], plan: Plan, turn: Turn) -> list[str]:
        plan.metrics, plan.conditions, plan.threshold, plan.reason = [], [], None, None
        if plan.task in ("screen", "rank") and choice.get("task") in ("screen", "rank"):
            plan.task = choice["task"]  # The model may revise screen/rank after reading the cards.
        prev = turn.previous
        carried = ([{"metric": m.slug, "comparator": c.comparator, "value": c.value} for m, c in prev.conditions]
                   if prev is not None and prev.conditions and prev.task == plan.task
                   and not {"hazard", "task"} & set(plan.follow_up_changes) else [])
        if carried and (choice.get("kind") == "clarify" or not choice.get("conditions")):
            # A follow-up that narrows or re-times a screen keeps its cutoffs: the user stated them in an earlier
            # turn (W3-32 asked for them again after "Only those in Kalahandi district?").
            choice = {**choice, "kind": "choose", "metrics": list(dict.fromkeys(c["metric"] for c in carried))
                      if plan.task == "screen" else (choice.get("metrics") or [m.slug for m in prev.metrics]),
                      "conditions": carried}
        earlier_cutoffs = {(c["metric"], float(c["value"])) for c in carried}
        kept = self._kept_metrics(plan, turn)
        if kept and (choice.get("kind") == "clarify" or set(choice.get("metrics") or []) != set(kept)):
            # "And with the mean instead?" changes only a selection: the earlier metric stays (CHG-1069c, D219).
            # S5 (CHG-1166): code keeps it (was a send-back).
            choice = {**choice, "kind": "choose", "metrics": list(kept)}
        by_name = None if kept else named_metric(turn.question, self.catalogue)
        if (by_name and plan.task != "method" and choice.get("kind") != "clarify"
                and by_name not in (choice.get("metrics") or [])):
            # The user named one published metric ("extreme heat days", CHG-1069d, T28): code includes it, replacing
            # the choice for a one-measure task (S5, CHG-1166; was a send-back).
            others = [] if plan.task in SINGLE_METRIC_TASKS else list(choice.get("metrics") or [])[:3]
            choice = {**choice, "metrics": [by_name, *others]}
        if choice.get("kind") == "clarify" and plan.task == "method":
            return ["a method question does not clarify: list the metrics asked about, or [] for a composite or "
                    "external index"]
        if (choice.get("kind") == "clarify" and len(plan.families) == 1
                and not (_RISK_WORDS.search(turn.words) and not _names_a_metric(turn.words, self.catalogue))):
            # Choose and disclose (CHG-1069b; concept table: a named hazard is answered without asking). One hazard
            # group comes from the task step's own reading, not from word lists; a risk question still asks (ruling 3).
            return [f"the question is about one hazard ({plan.families[0]}): choose the card that fits best and say "
                    "why in reason; the answer lists the other cards, so do not ask"]
        if choice.get("kind") == "clarify":
            question = (choice.get("clarify_question") or "").strip()
            options = [o.strip() for o in choice.get("clarify_options") or [] if o.strip()][:4]
            # Small models often put the question in "reason" and the candidate metrics in "metrics".
            if not question and (choice.get("reason") or "").strip().endswith("?"):
                question = choice["reason"].strip()
            if not options:
                options = [self.catalogue[slug].name for slug in choice.get("metrics") or []
                           if slug in self.catalogue][:4]
            if not question:
                return ["a clarification needs a question in clarify_question"]
            plan.kind, plan.clarify_question, plan.clarify_options = "clarify", question, options
            return []
        slugs = list(dict.fromkeys(choice.get("metrics") or []))
        if (plan.task in RISK_SENSITIVE_TASKS and _RISK_WORDS.search(turn.words)
                and not _names_a_metric(turn.words, self.catalogue)):
            # "Highest heat risk": no published metric measures a risk, so one focused question comes first
            # (ruling 3; R03 ideal answer). Enforced in code because the model's choice here swings with card wording.
            return ["the user asks about a risk, which no single published metric measures: return kind clarify "
                    "with one short question on which aspect matters, with options taken from the cards"]
        if plan.task == "method":
            subject = choice.get("subject")
            if subject not in METHOD_SUBJECTS:
                return [f"subject must be one of {list(METHOD_SUBJECTS)}"]
            if subject == "published_metric" and not slugs:
                if not by_name:
                    return ["subject published_metric needs the metric in metrics"]
                slugs = [by_name]  # the measure the user named (S5, CHG-1166; was a send-back, T39)
            plan.method_subject = subject
            plan.method_term = (choice.get("term") or "other") if subject == "irt_term" else None
            if subject != "published_metric":
                slugs = []
        unknown = [slug for slug in slugs if slug not in self.catalogue]
        if unknown:
            return [f"unknown metric ids {unknown}; use ids from the cards"]
        if plan.task != "method" and not slugs:
            return ['put the chosen metric ids in "metrics", for example "kind": "choose", "metrics": ["<id>"]']
        if plan.task in SINGLE_METRIC_TASKS and len(slugs) != 1:
            return [f"task {plan.task} uses exactly one metric"]
        if plan.task == "compare_places" and len(slugs) > 4:
            return ["compare at most four metrics"]
        metrics = [self.catalogue[slug] for slug in slugs]
        errors: list[str] = []
        if plan.task in YEARLY_MODEL_TASKS:
            errors += [f"{m.slug} has no per-model yearly series" for m in metrics if not m.has_yearly_models]
        conditions = choice.get("conditions") or []
        stated_numbers = _level_numbers(turn.words)
        if plan.task not in ("rank", "screen") and conditions:
            conditions = []  # this task takes no cutoffs (S5, CHG-1166; was a send-back)
        if plan.task == "rank" and len(conditions) > 1:
            plan.task = "screen"  # several cutoffs are a screen (S5, CHG-1166; was a send-back)
        if plan.task == "screen" and not conditions and len(slugs) == 1:
            plan.task = "rank"  # one measure and no cutoff: a ranking (S5, CHG-1166; was a send-back)
        if plan.task == "screen" and not conditions and not stated_numbers and not earlier_cutoffs:
            # No cutoffs anywhere in the question: code asks (cutoffs must come from the user; S5, was a send-back).
            return self._ask_for_levels(plan, [self.catalogue[s] for s in slugs], "cutoff")
        if plan.task == "screen" and len(conditions) == 1 and len(slugs) == 1:
            # One stated cutoff ("keep only blocks with more than 2 drought months") is a filtered ranking, not a
            # screen: structural, the same check the screen rule describes (W3-28 ended in an error, 2026-12-13).
            plan.task = "rank"
        if plan.task == "screen":
            if len(conditions) < 2 or len({c.get("metric") for c in conditions}) != len(conditions):
                errors.append('a screen needs "conditions" with one user-stated cutoff per metric, for example '
                              '[{"metric": "<id>", "comparator": "≥", "value": 100}, ...]; clarify if the user gave '
                              'no cutoffs, or use task rank for a single "most/longest/highest" question')
        elif plan.task == "rank" and len(conditions) > 1:
            errors.append("a ranking takes at most one condition; use screen for several")
        elif plan.task not in ("rank", "screen") and conditions:
            errors.append(f"task {plan.task} takes no conditions")
        parsed: list[tuple[MetricEntry, Condition]] = []
        for item in conditions:
            slug, value = item.get("metric"), item.get("value")
            if slug not in self.catalogue:
                errors.append(f"condition metric {slug} is unknown")
                continue
            if not _stated(value, turn.words) and (slug, float(value)) not in earlier_cutoffs:
                errors.append(f"the user did not state the cutoff {value:g}; ask for it with clarify")
                continue
            parsed.append((self.catalogue[slug], Condition(item.get("comparator", "≥"), float(value))))
        threshold = choice.get("threshold")
        if plan.task == "threshold_crossing" and (not threshold or threshold.get("value") is None):
            # The level the series must reach (S5, CHG-1166; was a send-back): one number in the question is it; none
            # means code asks; several stay with the model.
            if len(stated_numbers) == 1:
                threshold = {"comparator": "≥", "value": stated_numbers[0]}
            elif not stated_numbers:
                return self._ask_for_levels(plan, metrics, "level")
        if plan.task == "threshold_crossing":
            if not threshold or threshold.get("value") is None:
                errors.append('put the user\'s level in "threshold", for example "threshold": {"comparator": "≥", '
                              '"value": 150}; clarify only if the user gave no level')
            elif not _stated(threshold["value"], turn.words):
                errors.append(f"the user did not state the threshold {threshold['value']:g}; ask for it with clarify")
            else:
                plan.threshold = Condition(threshold.get("comparator", "≥"), float(threshold["value"]))
        if plan.task != "method" and not parsed:
            metrics = self._split_snapshot_mix(plan, metrics)
        if plan.task != "method":
            errors += self._selection_errors(plan, [*metrics, *(m for m, _ in parsed)])
        if errors:
            return errors
        plan.metrics, plan.conditions = metrics, parsed
        plan.reason = (choice.get("reason") or "").strip() or None
        plan.alternatives = self._alternatives(metrics, turn)
        return []

    def _alternatives(self, metrics: list[MetricEntry], turn: Turn) -> list[str]:
        """Other shortlisted cards of the chosen metric's hazard group, for a one-metric answer (at most three)."""
        if len(metrics) != 1 or metrics[0].slug not in CARDS_BY_SLUG:
            return []
        family = CARDS_BY_SLUG[metrics[0].slug].family
        cards = shortlist_cards(turn.words, [family], self.catalogue)
        return [self.catalogue[c.slug].name for c in cards
                if c.family == family and c.slug != metrics[0].slug][:3]

    def fingerprint_slugs(self, plan: Plan) -> list[str]:
        """The measures of a fingerprint plan's columns (CHG-1185)."""
        from india_resilience_tool.assistant.fingerprint import select_columns
        return [slug for _, slug, _ in select_columns(self.catalogue, plan.families, set(plan.fingerprint_groups))]

    def _kept_metrics(self, plan: Plan, turn: Turn) -> list[str]:
        """The previous answer's metrics when a follow-up changes neither the hazard nor the task, else [].

        The model says which parts the follow-up changes (``follow_up_changes``, CHG-1084 phase 3; it replaced
        the ``selection_only`` word reader of CHG-1069c).

        Returns [] when the earlier metrics could not serve the new plan (not published for the new
        selection, wrong count for the task, no per-model series), so the check never traps the model
        in a choice the later checks reject; the model then chooses as usual.
        """
        changes = set(plan.follow_up_changes)
        if (turn.previous is None or turn.pending_question or plan.task == "method" or not turn.previous.metrics
                or not changes or not changes <= _METRIC_KEEPING_PARTS):
            return []
        metrics = [m for m in turn.previous.metrics if m.slug in self.catalogue]
        if len(metrics) != len(turn.previous.metrics) or any(m.is_snapshot for m in metrics):
            return []
        earlier = {CARDS_BY_SLUG[m.slug].family for m in metrics if m.slug in CARDS_BY_SLUG}
        if plan.families and earlier and not set(plan.families) & earlier:
            # The model's own hazard groups for the new message differ from the earlier measures' (structural: two
            # fields of the same plan disagree), so "hazard" was left out of follow_up_changes; the metric step
            # chooses. Seen 2026-12-12: "How many more warm nights ... under high emissions?" after a heat-days
            # ranking listed only scenario and period, with families ["night-time heat"].
            return []
        if plan.task in SINGLE_METRIC_TASKS and len(metrics) != 1:
            return []
        if plan.task in YEARLY_MODEL_TASKS and not all(m.has_yearly_models for m in metrics):
            return []
        statistic_stated = plan.origins.get("statistic", Choice("", DEFAULT)).origin == USER
        for metric in metrics:
            statistics = (plan.statistic,) if statistic_stated else (plan.statistic, "mean")
            if not any(metric.supports(plan.scenario, plan.period, stat, state=plan.state) for stat in statistics):
                return []
            if plan.compare_period and not any(metric.supports(plan.compare_scenario, plan.compare_period, stat)
                                               for stat in statistics):
                return []
        return [m.slug for m in metrics]

    @staticmethod
    def _earlier_site_names(raw: dict[str, Any], turn: Turn, resolved: dict[str, Any]) -> list[str]:
        """Read a site named earlier in the conversation ("Plot A") as the block it was placed in (wave 3, C-07).

        Site names are not published places, so a follow-up naming them would otherwise fail place resolution
        and come back as a question. The matching placements carry over, so the answer repeats where each site
        fell. When the named sites share one block, a comparison between them is sent back: IRT has one value.
        """
        previous = turn.previous
        earlier = [p for p in _merge_sites(getattr(previous, "known_sites", None) or [],
                                           getattr(previous, "site_placements", None) or []) if p.place is not None]
        if not earlier:
            return []
        by_name = {p.site.name.strip().lower(): p for p in earlier}
        names = [n for n in raw.get("places") or [] if isinstance(n, str)]
        named = [by_name[n.strip().lower()] for n in names if n.strip().lower() in by_name]
        if not named:
            return []
        current = [p for p in resolved.get("placements") or [] if p not in earlier]  # sites given in this message
        resolved["placements"] = [*current, *[p for i, p in enumerate(named) if p not in named[:i]]]
        raw["places"] = list(dict.fromkeys(by_name[n.strip().lower()].place.label if n.strip().lower() in by_name
                                           else n for n in names))
        raw["level"] = "block"
        blocks = {p.place.label for p in named}
        if len(named) >= 2 and len(blocks) == 1 and len(raw["places"]) == 1 and raw.get("task") in (
                "compare_places", "fingerprint"):
            # One value for both: answer for the block (S3, CHG-1164; was a send-back); the answer's same-block note
            # says they share it.
            raw["task"] = "compare_periods"
        return []

    @staticmethod
    def _split_snapshot_mix(plan: Plan, metrics: list[MetricEntry]) -> list[MetricEntry]:
        """Keep one part of a request that mixes flood snapshots with projected measures; hold the other.

        A present-day snapshot and a projection cannot share one analysis. The part of the first metric
        named is answered (the projected part when the task cannot take snapshots); the other part goes to
        ``plan.held_metrics`` and is offered as a one-tap follow-up (user decision 2026-12-13, W2-60..62).
        """
        plan.held_metrics = []
        snapshots = [m for m in metrics if m.is_snapshot]
        if not snapshots or len(snapshots) == len(metrics):
            return metrics
        projected = [m for m in metrics if not m.is_snapshot]
        keep_snapshots = metrics[0].is_snapshot and plan.task in ("rank", "compare_places", "screen")
        kept, held = (snapshots, projected) if keep_snapshots else (projected, snapshots)
        plan.held_metrics = [m.slug for m in held]
        return kept

    def _selection_errors(self, plan: Plan, metrics: list[MetricEntry]) -> list[str]:
        """Each chosen metric must be published for the selection; snapshots use their own."""
        errors: list[str] = []
        snapshots = [m for m in metrics if m.is_snapshot]
        if snapshots and len(snapshots) != len(metrics):
            return ["present-day flood snapshots cannot be combined with scenario metrics in one analysis"]
        if snapshots:
            if plan.task not in ("rank", "compare_places", "screen"):
                return ["flood snapshots have no periods; use rank, compare_places or screen"]
            plan.snapshot = True
            plan.scenario, plan.period = SNAPSHOT
            plan.statistic = "mean"
            return []
        self._drop_unrequested_comparison(plan, metrics)
        self._fall_back_to_published_statistic(plan, metrics)
        for metric in metrics:
            if not metric.supports(plan.scenario, plan.period, plan.statistic, state=plan.state):
                available = sorted({f"{s} {p} {st}" for s, p, st in metric.selections})
                errors.append(f"{metric.slug} is not published for {plan.scenario} {plan.period} {plan.statistic}; "
                              f"available: {', '.join(available[:8])}")
            if plan.compare_period and not metric.supports(plan.compare_scenario, plan.compare_period, plan.statistic):
                errors.append(f"{metric.slug} has no {plan.compare_scenario} {plan.compare_period} values")
        return errors

    @staticmethod
    def _ask_for_levels(plan: Plan, metrics: list[MetricEntry], what: str) -> list[str]:
        """Code asks for cutoffs or a level the question does not give (S5, CHG-1166); returns no errors."""
        names = " and ".join(m.name[:1].lower() + m.name[1:] for m in metrics) or "the measures"
        question = (f"What level of {names} should it reach?" if what == "level"
                    else f"What cutoff should each measure meet ({names})?")
        plan.kind, plan.clarify_question, plan.clarify_options = "clarify", question, []
        return []

    def _runnable_cards(self, cards: list[MetricCard], plan: Plan, turn: Turn, previous: list[str]) -> list[MetricCard]:
        """Shortlisted cards whose measure can run for this plan (S4, CHG-1165; CHG-1160 widened).

        A measure not published for the plan's scenario and period (with either ensemble statistic), for a
        comparison the user worded, or without per-model yearly series for a task that needs them, is not
        offered: choosing it could only be sent back. A measure the user named, or the previous answer's,
        stays so the check can say why it cannot run. If nothing would remain, the shortlist is unchanged.
        """
        named = {*previous, named_metric(turn.question, self.catalogue) or ""}
        compare_origin = getattr(plan.origins.get("compare_period"), "origin", None)

        def runs(card: MetricCard) -> bool:
            entry = self.catalogue[card.slug]
            if card.slug in named or entry.is_snapshot:
                return True
            if plan.task in YEARLY_MODEL_TASKS and not entry.has_yearly_models:
                return False
            if plan.task in ("method", "daily"):
                return True
            stats = (plan.statistic, "mean", "median")
            if not any(entry.supports(plan.scenario, plan.period, s, state=plan.state) for s in stats):
                return False
            if plan.compare_period and not (compare_origin == DEFAULT and card.slug in FUTURE_ONLY_METRICS):
                return any(entry.supports(plan.compare_scenario, plan.compare_period, s) for s in stats)
            return True

        kept = [card for card in cards if runs(card)]
        return kept or cards

    @staticmethod
    def _drop_unrequested_comparison(plan: Plan, metrics: list[MetricEntry]) -> None:
        """Drop the default 1990-2010 comparison for a measure published only as projections (S1, CHG-1162).

        Sea-level rise has no historical model runs; its values are already a rise from its own reference
        period. A comparison the user did not ask for (origin ``default``) is removed and the plan answers
        the future value, with a note; a comparison the user worded is kept and checked as before.
        Measured 2026-12-17 (conversation log): "will kolkata submerge due to sea level rise by 2050" sent the
        measure step back three times and escalated, though only the task step sets the comparison.
        """
        origin = plan.origins.get("compare_period")
        if not plan.compare_period or origin is None or origin.origin != DEFAULT:
            return
        future_only = [m for m in metrics if m.slug in FUTURE_ONLY_METRICS]
        if not future_only or len(future_only) != len(metrics):
            return
        plan.compare_scenario = plan.compare_period = None
        plan.origins.pop("compare_period", None)
        for metric in future_only:
            note = FUTURE_ONLY_NOTES.get(metric.slug)
            if note and note not in plan.selection_notes:
                plan.selection_notes.append(note)

    @staticmethod
    def _fall_back_to_published_statistic(plan: Plan, metrics: list[MetricEntry]) -> None:
        """Use the ensemble mean when the statistic was not stated and a metric publishes only the mean.

        The median default (CHG-1038) cannot apply to metrics published with a mean column only
        (``r95p_interannual_variability``). A statistic the user stated is never changed; the
        normal availability check then reports it.
        """
        origin = plan.origins.get("statistic")
        if plan.statistic == "mean" or (origin is not None and origin.origin == USER):
            return
        lacking = [m for m in metrics if not m.supports(plan.scenario, plan.period, plan.statistic, state=plan.state)
                   and m.supports(plan.scenario, plan.period, "mean", state=plan.state)]
        if not lacking:
            return
        plan.statistic = "mean"
        if origin is not None:
            plan.origins["statistic"] = Choice("mean", origin.origin, inherited=origin.inherited)
        plan.statistic_note = (f"{', '.join(m.name for m in lacking)} is published as an ensemble mean only, "
                               "so this answer uses the mean instead of the median.")


_PERIODS = frozenset({"1990-2010", "2020-2040", "2040-2060", "2060-2080"})
assert set(_PERIOD_CHOICE["enum"]) - {None} == _PERIODS  # the schema choice and the published periods agree
#: The published periods, for code outside the planner that builds plans (C-13 options, CHG-1144).
PUBLISHED_PERIODS = _PERIODS
#: Ranking or comparing places on a "risk" needs one focused question first (ruling 3, R03; CHG-1069a).
RISK_SENSITIVE_TASKS = frozenset({"rank", "compare_places", "screen", "spatial_agreement"})
_RISK_WORDS = re.compile(r"\brisk(?:s|y)?\b", re.IGNORECASE)
#: A task-step question about a hazard's threshold or definition, which the metric step settles (CHG-1078).
_DEFINITION_QUESTION = re.compile(r"\bthreshold|\bdefin(?:e|es|ed|ition)\b|°\s*C|\bdegrees?\b|\bcut-?off", re.IGNORECASE)
#: A decline whose only reason is an unstated selection (CHG-1078).
_MISSING_SELECTION = re.compile(r"\b(?:no|not|without|missing|unspecified)\b[^.]{0,60}\b(?:specif\w*|period|scenario"
                                r"|time ?frame|threshold|statistic|year)\b", re.IGNORECASE)
#: Disclosure when a low-emission request is answered with SSP2-4.5 (user ruling P1, 2026-12-03).
RIVER_FLOOD_NOTE = ("IRT has no projection of river flooding; heavy rainfall is the closest projected driver, so this "
                    "shows how heavy rainfall changes. The present-day river-flood map can be shown separately.")
LOW_EMISSION_NOTE = ("A low-emission scenario such as meeting the Paris targets is not published, so this uses "
                     "SSP2-4.5 (intermediate emissions), the closest available.")
_STOP = frozenset({"the", "a", "an", "of", "in", "and", "or", "for", "to", "is", "are", "which", "what", "how", "most",
                   "with", "by", "on", "do", "does", "will", "be", "per", "year", "days"})
_CELSIUS = re.compile(r"([−-]?\d+(?:\.\d+)?)\s*(?:°\s*c|degrees?\s*c(?:elsius)?)\b", re.IGNORECASE)


def _stems(text: str) -> set[str]:
    """Lower-case word stems for card matching ("working" and "workers" match "work")."""
    stems = set()
    for word in re.findall(r"[a-z0-9]+", text.lower()):
        if word in _STOP:
            continue
        for suffix in ("ing", "ers", "ed", "es", "s"):
            if word.endswith(suffix) and len(word) - len(suffix) >= 3:
                word = word[: -len(suffix)]
                break
        stems.add(word)
    return stems


def _level_numbers(words: str) -> list[float]:
    """Numbers in the user's words that can be a level or cutoff: not years, scenario codes or period bounds (S5)."""
    text = re.sub(r"\bssp\s*\d[\d.\-]*", " ", words, flags=re.IGNORECASE)
    text = re.sub(r"\b(?:rcp|ssp)\b", " ", text, flags=re.IGNORECASE)
    values = [float(x) for x in re.findall(r"(?<![\w.])\d+(?:\.\d+)?(?![\w.])", text.replace(",", ""))]
    return [v for v in dict.fromkeys(values) if not 1900 <= v <= 2100]


def _names_a_metric(text: str, catalogue: dict[str, MetricEntry]) -> bool:
    """True when the wording names a published metric, its label or a number (a threshold or cutoff)."""
    lowered = text.lower()
    return bool(re.search(r"\d", text)) or any(slug in lowered or entry.label.lower() in lowered
                                                for slug, entry in catalogue.items())


def named_metric(text: str, catalogue: dict[str, MetricEntry]) -> Optional[str]:
    """The one metric whose name (its label before any bracket) the wording uses, or None (CHG-1069d).

    The longest name wins where one sits inside another ("severe cold nights" over "cold nights").
    None when the wording uses no name, two different names, or a name several metrics share
    ("tropical nights"). A trailing plural "s" is optional ("extreme heat day").
    """
    lowered = text.lower()
    # A reply that is exactly one of our own plain-name options names that metric (CHG-1119).
    exact = [slug for slug, entry in catalogue.items() if entry.name.lower() == lowered.strip().rstrip(".")]
    if len(exact) == 1:
        return exact[0]
    names: dict[str, list[str]] = {}
    for slug, entry in catalogue.items():
        names.setdefault(entry.label.split("(")[0].strip().lower(), []).append(slug)
    spans: list[tuple[int, int, str]] = []
    for name in names:
        body = re.escape(name[:-1]) + "s?" if name.endswith("s") else re.escape(name)
        pattern = rf"(?<![a-z0-9]){body}(?![a-z0-9])"
        spans += [(m.start(), m.end(), name) for m in re.finditer(pattern, lowered)]
    kept = {name for start, end, name in spans
            if not any(s <= start and end <= e and (e - s) > (end - start) for s, e, _ in spans)}
    if len(kept) != 1:
        return None
    slugs = names[kept.pop()]
    return slugs[0] if len(slugs) == 1 else None


def _named_states(text: str, states: set[str]) -> list[str]:
    """Published state names that appear as whole words in ``text``, longest first (CHG-1068)."""
    return [state for state in sorted(states, key=len, reverse=True)
            if re.search(rf"(?<![A-Za-z]){re.escape(state)}(?![A-Za-z])", text, re.IGNORECASE)]


def _celsius_thresholds(text: str) -> list[float]:
    return [float(value.replace("−", "-")) for value in _CELSIUS.findall(text)]


def _published_celsius() -> frozenset[float]:
    """Temperature thresholds that published metrics count (for example 35°C, 25°C, 28°C wet-bulb)."""
    from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS
    from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
    values = set()
    for slug in PERMITTED_METRICS:
        params = METRICS_BY_SLUG[slug].params or {}
        if "thresh_k" in params:
            values.add(round(float(params["thresh_k"]) - 273.15, 2))
        if "thresh_c" in params:
            values.add(float(params["thresh_c"]))
        match = re.search(r"days_ge_(\d+)$", slug)
        if match and slug.startswith("wbgt_"):
            values.add(float(match.group(1)))
    return frozenset(values)


_PUBLISHED_CELSIUS = _published_celsius()
#: Daily thresholds whose yearly counts are published metrics (txge30/txge35, tropical nights 25/28 °C).
_PUBLISHED_YEARLY_COUNTS = {"tasmax": (30, 35), "tasmin": (25, 28)}


def _stated(value: Any, text: str) -> bool:
    """True when ``value`` appears as a number in the user's words (cutoffs are never invented)."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return any(abs(float(token.replace("−", "-")) - number) < 1e-9 or abs(abs(float(token.replace("−", "-"))) - abs(number)) < 1e-9
               for token in _NUMBER.findall(text))
