"""Ask IRT N2 phase 0: the model holds the conversation and calls IRT tools (CHG-1188).

Design: ``assistant/design_n2_tool_agent.md`` (N2-D1, N2-D2). The model talks with the user and calls the
tools ``find_places``, ``place_profile``, ``rank_places``, ``compare_places`` (CHG-1214, phase 1 B1) and
``change_over_time`` (CHG-1215, B2), and ``list_measures`` reads the measure cards (CHG-1216, B3). Code validates every call, runs the
existing computations (``Assistant.plan_from_spec`` and ``Assistant._execute``) and returns the result with
its code-written finding and disclosures. The model then writes the reply. Code checks every number in the
reply against the tool results and the user's own words, sends it back once, and otherwise shows the
code-written findings. The disclosures of each tool call are always shown under the reply (guardrail 2).

The current assistant (``loop.Assistant.ask``) is untouched; this mode runs only behind the CLI's ``--agent``.
"""

from __future__ import annotations

import dataclasses
from collections import Counter
import hashlib
import json
import logging
import re
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Iterable, Optional

import pandas as pd

from india_resilience_tool.assistant import operations as ops
from india_resilience_tool.assistant.about import RECORDS, TGN_URL
from india_resilience_tool.assistant.charts import MAX_BARS, turn_charts
from india_resilience_tool.assistant.place_aliases import CITY_ALIASES
from india_resilience_tool.assistant.attribution import (Fact, Group, attribution_errors, build_anchors, code_numbers,
                                                         close, digits, normalise, numbers_in, plain_line, unit_key,
                                                         unit_pattern, value_claims)
from india_resilience_tool.assistant.catalogue import (DEFAULTS, FUTURE_ONLY_NOTES, PERIOD_MAX_NOTE, PROFILE_BLANK_NOTES,
                                                       PROFILE_HEADLINES, PROFILE_ROW_NOTES, SCENARIO_LABELS, SNAPSHOT,
                                                       WRITE_UP_LIMITS, selection_words, yearly_models_match_published)
from india_resilience_tool.assistant.checks import (analysis_claim_errors, cut_whole, explain_scenarios, explain_terms,
                                                    hard_jargon, part_at, reply_parts, strip_bracketed_codes,
                                                    unsupported_claims, without_parts)
from india_resilience_tool.assistant.context import (DEFAULT, MODEL, USER, Choice, named_periods,
                                                    named_scenarios, quote_in, statistic_named, written_scenarios)
from india_resilience_tool.assistant.planner import Plan
from india_resilience_tool.assistant.data import (Place, close_names, names_containing_word, resolve_block,
                                                  resolve_place, spelling_candidates)
from india_resilience_tool.assistant.llm import ModelError, ModelReply
from india_resilience_tool.assistant.model_policy import DASHBOARD_MEAN_NOTE, excluded_models
from india_resilience_tool.assistant.loop import NUMBER_RE, Answer, Assistant
from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
from india_resilience_tool.assistant.sites import BLOCK_NOTE, Site, numbers_in_words, same_block_notes
from india_resilience_tool.assistant import guidance, terms, write_up as wu
from india_resilience_tool.utils.naming import alias, normalize_name

_LOG = logging.getLogger(__name__)

#: Guardrail 5: at most this many tool calls in one turn, and this much wall time.
MAX_TOOL_CALLS = 6
TIME_BUDGET_SECONDS = 300.0
#: CHG-1355: the longest a first question waits for the background call that caches the prompt (it takes about 3 s).
PRIME_WAIT_SECONDS = 30.0
#: CHG-1208: what a tool call past the cap returns; CHG-1316: also one past the time budget or in a rewrite.
_ANSWER_NOW = ("Answer with the results you have and say which parts are missing, or ask the user to narrow the "
               "question. Do not mention this message.")
CAP_MESSAGE = f"Not run: this turn's limit of {MAX_TOOL_CALLS} tool calls is reached. {_ANSWER_NOW}"
TIME_MESSAGE = f"Not run: this turn's time is up. {_ANSWER_NOW}"
REWRITE_MESSAGE = "Not run: rewrite your last reply from the results you already have, without another tool call."
#: CHG-1316 (review B12): what the model is told once the turn's calls or time are used up (told only by a refused
#: call, it asked again). Sent with the call and never kept in the history.
LAST_CALL_MESSAGE = ("(Automatic check, not from the user.) No more tools can run in this turn. Reply to the user now "
                     "with the results you have. If a part is missing, say which and offer to look it up next.")
#: CHG-1316: replies in a row that only ask for refused calls before the turn counts as unanswered.
MAX_REFUSED = 2
#: CHG-1205: the agent's context window in tokens (16,384 cut long persona conversations off, PD-01 and PD-03;
#: 32,768 fits on the GPU beside the model, measured 2026-12-21).
AGENT_NUM_CTX = 32768
#: CHG-1205: above this share of the window, the oldest earlier results shrink to their finding only.
SHRINK_AT = 0.75
#: CHG-1241: at this share of the window a turn records a context warning (the server may drop the oldest
#: tokens silently when a prompt overflows the window).
CONTEXT_WARN_AT = 0.95
#: CHG-1241: what a reply cut off at the generation limit is sent back with.
CUT_OFF_PROBLEM = ("Your reply was cut off at the length limit: write a shorter reply (under about 150 words; a table "
                   "only if it is needed).")
#: C2 (user, 2026-12-23): two or three sentences first, then tables and lists. The only problem that is about form, so
#: a reply is sent back for it once but never thrown away (CHG-1324).
LEAD_PROBLEM = ("Lead with two or three plain sentences that answer the question; put the table or list after them.")
#: CHG-1324: the note under a reply that is shown without the parts that failed the checks, and how often what is left
#: is checked again for a failure a cut exposed.
LEFT_OUT_NOTE = "Check: part of the written reply was left out because it could not be checked against IRT's data."
MAX_CUTS = 4
#: CHG-1205: characters per token for the history estimate; JSON with numbers runs about 3-4 for Qwen, so 3 is
#: the cautious end (the estimate errs towards shrinking early).
CHARS_PER_TOKEN = 3.0
#: CHG-1214: named places and measures one compare_places call takes. Ten places since CHG-1335 (five before: with seven
#: named, the models sent seven whatever the limit said, and some users got half an answer; review B17).
MAX_COMPARE_PLACES = 10
MAX_COMPARE_MEASURES = 4
#: CHG-1206: most place options returned for one name.
MAX_PLACE_OPTIONS = 12
#: Rows of a ranking returned to the model and shown.
MAX_RANK_LIMIT = 20
#: CHG-1230: most areas one pooled ranking takes (India has 36 states and union territories).
MAX_RANK_AREAS = 12
#: CHG-1313 (review B1): the most screened places the model is sent. The largest state has 75 districts, so a
#: one-state district screen is always sent whole. All of India was 784 rows, about 44,000 tokens, and the model
#: server refused the call (live check 2026-12-30).
MAX_SCREEN_ROWS = 75
#: CHG-1313: the longest result a tool may send the model, in characters (about 5,300 tokens). The longest so far is
#: a section of the Technical Guidance Note, 10,059.
MAX_RESULT_CHARS = 16_000
FUTURE_PERIODS = ("2020-2040", "2040-2060", "2060-2080")
FUTURE_SCENARIOS = ("ssp245", "ssp585")
#: Numbers any reply may use: the 20-year period length and the published years (scenario names such as
#: SSP2-4.5 are removed before numbers are read, CHG-1190).
_ALWAYS_ALLOWED = [20.0, 1990.0, 2010.0, 2020.0, 2040.0, 2060.0, 2080.0]
#: CHG-1320: a citation of the Technical Guidance Note as the write-ups give it ("§5.1, A.1, §4.2").
_CITED_SECTION = re.compile(r"§\s*(\d+(?:\.\d+)*)")
#: CHG-1320: a range the prompt or a tool definition states as a limit ("2-5 named places", "1-4 chosen measures").
_LIMIT_RANGE = re.compile(r"(?<![\d.-])(\d{1,2})-(\d{1,2})(?![\d.-])")
#: CHG-1269: related published measures given with a result (from the metric cards), at most this many.
MAX_RELATED = 8
RELATED_RULE = ("related_measures: other published IRT measures close to the ones used, for you only. If one fits "
                "the user's question better than the one used, or the user may not know IRT publishes it (river "
                "flooding beside rainfall), say so in one sentence or use it; otherwise do not list them.")
#: CHG-1267: units of amounts and counts, whose % change and multiple of 1990-2010 mean something (not °C or ratios).
RELATIVE_UNITS = frozenset({"day", "event", "month", "mm"})
BASELINE_PERIOD = "1990-2010"
#: CHG-1333 (review B48): the smallest value another is divided by. Values are shown to one decimal, so "2,073 times"
#: over 0.1 days is rounding.
MIN_BASE = 0.5
TIMES_REFERENCE = f"times {BASELINE_PERIOD}"
#: CHG-1333, review B48: what the model is told about ``differences`` in a comparison result.
DIFFERENCES_NOTE = ("differences: for each measure and period, the place(s) with the highest value and how far each other place is "
                    "below it: difference = highest value minus that place's value, times = highest value divided by it, "
                    "both from the values shown (a median paired difference is per climate model, another quantity).")
#: CHG-1333 (review B48): a period of years the user wrote ("30 years", "30-year life", "30 saal"), a year, and years
#: that are a range.
_YEARS_LONG = re.compile(r"(?<![\d.,-])(\d{1,2})[ -]?(?:years?|yrs?|saal)\b")
_YEAR = re.compile(r"(?<![\d.,])((?:19|20)\d\d)(?![\d.,]*\d)")
_YEAR_RANGE = re.compile(r"\d{4}\s*(?:-|to|se|until|till)\s*\d{4}")


def years_after(text: str) -> list[float]:
    """The years that a year and a number of years in the user's words add up to ("thirty years from 2028": 2058).

    CHG-1333 (review B48): such a year was refused in 7 recorded turns. Only sums of numbers the user wrote; the years of
    a range ("2040-2060") are not a start.
    """
    text = _YEAR_RANGE.sub(" ", normalise(digits(text)))
    return sorted({float(int(y) + int(n)) for y in _YEAR.findall(text) for n in _YEARS_LONG.findall(text)})


def relative_change(value: Any, reference: Any, units: str) -> dict[str, float]:
    """The % change and the multiple of the 1990-2010 value, from the values shown (CHG-1333, review B48);
    empty for units where they mean nothing (°C, ratios, shares), without both values, or over a base under ``MIN_BASE``."""
    if unit_key(units) not in RELATIVE_UNITS or value is None or reference is None or reference < MIN_BASE:
        return {}
    return {"% change": float(round((value - reference) / reference * 100)), TIMES_REFERENCE: round(value / reference, 1)}


def _is_bare_name(value: str, place: Place) -> bool:
    """Whether ``value`` is the district's bare name, not "X district", "X block" or an id (CHG-1235)."""
    return normalize_name(value) == normalize_name(place.district)


#: "Not a place" words a model passes as a state (CHG-1189 e).
_NO_STATE = {"", "india", "all india", "all of india", "none", "any"}
#: CHG-1303: a clause that says a hazard is missing for a group of places ("not published for either district",
#: "neither has a published value"), checked against the published values of the places in play. Dry run
#: 2026-12-29 on 1,054 recorded replies, one clause at a time: 21 such clauses, all 21 false (Kolkata or Hyderabad
#: publishes the hazard), none flagged wrongly.
_GROUP_WORDS = re.compile(
    r"\b(?:for|in|at)\s+(?:either|both|neither)\b|\bneither\s+(?:of\s+)?(?:the\s+)?(?:two|city|cities|district|"
    r"districts|block|blocks|place|places|area|areas|has|have)\b|\b(?:either|both)\s+(?:of\s+)?(?:the\s+)?(?:two\s+)?"
    r"(?:city|cities|district|districts|block|blocks|place|places|area|areas)\b|\bnone of (?:them|these|the)\b", re.I)
_GAP_WORDS = re.compile(r"(?:does(?:n't| not) publish|(?:is|are)(?:n't| not) published|not published|no (?:published )?"
                        r"(?:value|values|data)|(?:is|are)(?:n't| not) available|not available|has no|have no|"
                        # CHG-1356 (review B51): "neither" and "none of" only with a word about publishing or values; the
                        # bare word refused "neither place is projected to gain days at this humid-heat level".
                        r"\b(?:neither|none of)\b[^.;:]*?\b(?:publish\w*|value|values|data|figures?)\b)", re.I)
#: One claim per clause: dashes, commas, semicolons, colons and joining words end a clause.
_CLAUSE = re.compile(r"\s+[—–]\s+|\s+-\s+|[,;:]\s+|\s+\b(?:though|although|but|so|while|whereas|because)\b\s+", re.I)
#: The headline hazards such a claim is checked for, with the words that name them.
_GAP_HAZARDS = (("Outdoor heat stress", re.compile(r"heat[- ]stress|wbgt", re.I)),
                ("Sea level", re.compile(r"sea[- ]level", re.I)),
                ("Humid heat", re.compile(r"humid[- ]heat|wet[- ]bulb", re.I)),
                ("River flooding", re.compile(r"river[- ]flood", re.I)))
#: CHG-1303: what the model is told about ``headline_gaps`` in a comparison result.
GAPS_NOTE = ("headline_gaps lists, for each compared place, the headline hazards with no published value; an empty "
             "list means every headline hazard is published there.")
#: CHG-1286: a short reply that picks one of the code-written place options by its number ("2", "option 2", "no. 2").
_OPTION_PICK = re.compile(r"^\s*(?:(?:option|number|no\.?|#)\s*)?(\d{1,2})\s*[.)]?\s*(?:please|pls)?[.!]?\s*$", re.I)
#: CHG-1286: a reply sentence saying a place is not in IRT ("isn't in IRT's list", "is not a published district").
_NOT_PUBLISHED = re.compile(r"\b(?:isn't|is not|aren't|are not|wasn't|was not)\s+(?:a\s+|an\s+)?(?:published|in\s+IRT|"
                            r"listed|on\s+IRT's|part\s+of\s+IRT)", re.I)
_PERIOD_HELP = ("period must be one of 2020-2040, 2040-2060 or 2060-2080: map the user's words to one (for example "
                "mid-century -> 2040-2060, end of the century -> 2060-2080) or leave period out for IRT's standard "
                "choice.")
_SCENARIO_HELP = ("scenario must be ssp245 (SSP2-4.5, intermediate emissions) or ssp585 (SSP5-8.5, very high "
                  "emissions), or left out for IRT's standard choice.")


def normalise_scenario(value: Any) -> Optional[str]:
    """``ssp245`` or ``ssp585`` for a spelling of a published scenario ("SSP2-4.5", "ssp 585"), else None.

    A fixed spelling map over letters and digits only (CHG-1189 e); words such as "worst case" are not read here.
    """
    key = re.sub(r"[^0-9a-z]", "", str(value or "").lower())
    return key if key in FUTURE_SCENARIOS else None


#: CHG-1327: a scenario written by its code: "SSP3-7.0", "ssp 126", "RCP 6.0".
_SCENARIO_CODE = re.compile(r"\b(?:SSP\s?(\d)\s?[-\u2010-\u2015]?\s?|RCP\s?)(\d)\.?(\d)(?!\.?\d)", re.I)


def unpublished_scenarios(text: str) -> list[str]:
    """The scenarios ``text`` names by a code IRT does not publish, as such codes are written ("SSP3-7.0", "RCP2.6").
    RCP4.5 and RCP8.5 are read as the published scenarios of the same strength (``named_scenarios``)."""
    found = [f"{f'SSP{path}-' if path else 'RCP'}{a}.{b}" for path, a, b in _SCENARIO_CODE.findall(text or "")]
    return [name for name in dict.fromkeys(found) if not named_scenarios(name)]


def normalise_period(value: Any) -> str:
    """A period string with any dash or spacing made ``YYYY-YYYY`` (CHG-1189 e)."""
    match = re.fullmatch(r"\s*(\d{4})\s*(?:-|–|—|to)\s*(\d{4})\s*", str(value or ""))
    return f"{match.group(1)}-{match.group(2)}" if match else str(value or "").strip()

_WORDS = {"2-4.5": "intermediate emissions", "5-8.5": "very high emissions"}
_CODE_FIRST = re.compile(r"SSP\s?([25])[-‑]?(4\.5|8\.5)(?:\s*\((?:intermediate|very high) emissions\))?", re.I)
_BRIEF = re.compile(r"\b(?:short|shorter|brief|briefly|quick|quickly|concise|tl;?dr|too long|one line|jaldi|"
                    r"chhota|short mein)\b", re.I)
_LEADS_WITH_BLOCK = re.compile(r"\s*(?:\||[-*•]\s|\d+[.)]\s|\*\*[^*\n]+\*\*:?\s*\n)")


def scenario_words_first(text: str) -> str:
    """C3 (user decision 2026-12-21): "SSP2-4.5 (intermediate emissions)" or a bare "SSP2-4.5" becomes
    "intermediate emissions (SSP2-4.5)"; a code already in brackets after its words is left as it is."""
    def swap(match: re.Match) -> str:
        start = match.start()
        before = text[max(0, start - 40):start].lower()
        code = f"SSP{match.group(1)}-{match.group(2)}"
        words = _WORDS[f"{match.group(1)}-{match.group(2)}"]
        if before.rstrip().endswith("(") or words in before:
            # Already words first ("intermediate emissions (SSP2-4.5)", "intermediate emissions, SSP2-4.5") or a code
            # in brackets: adding the words again doubled them (live check 2026-12-23).
            return code if words in before else match.group(0)
        return f"{words} ({code})"
    return _CODE_FIRST.sub(swap, text or "")


SYSTEM_PROMPT = """You are Ask IRT, the assistant of the India Resilience Tool (IRT). Talk with the user in plain, \
friendly English (reply in Hindi or Hinglish if they write that way).

About IRT: IRT (the India Resilience Tool) was developed in-house by the Foundation for Resilience Actions (FRA). \
When asked what IRT is or who made it, call explain_term with "about"; when asked whether it is official or a \
government tool, call explain_term with "official"; give their text; \
give the other records (where the data comes from, what IRT is not, method facts) only when the user asks for more. \
Never explain IRT, its data or its method from memory: call explain_term, or read_guidance for more detail, word \
the reply from its text, and give its citation. The same holds for general climate science and for what a measure's \
values mean for people, work or crops: use explain_term's reviewed basics (climate change, its causes, the world's \
and India's warming, the 1.5 °C goal, weather and climate, how likely the scenarios are) or the measure's note \
section (read_guidance); if neither covers it, give explain_term's "outside_basics" text. Background for you: IRT publishes climate hazard measures for Indian states, districts and blocks: heat, heat stress, rain, drought, cold, flood and sea \
level. Values come from climate-model simulations for 1990-2010 and projections for 2020-2040, 2040-2060 and \
2060-2080 under two emissions scenarios: SSP2-4.5 (intermediate emissions) and SSP5-8.5 (very high emissions). \
Flood extent is a present-day snapshot. IRT measures hazards, not overall risk, and holds no observed weather \
records.

Rules:
1. Every value, rank or trend you state must come from a tool result in this conversation. Never state a number \
from memory and never calculate a new one. If you have no tool result for it, call a tool or say you cannot tell. \
A value missing for one place says nothing about another place: before you say a measure is not published for a \
place, get a tool result for that measure at that place.
2. Use the tools: find_places to check a place name (ask the user when a name matches several places, or none), \
or to place sites the user gave as latitude and longitude in the published blocks that contain them; \
place_profile for "how is X" questions about one place, a district, a block or a whole state; compare_places to put \
2-10 named places side by side on 1-4 chosen measures (use it, not rankings, when the user names the places; \
with_reference for their change from 1990-2010); \
change_over_time for one measure at one place across all periods (trends, "does it double", "when will it \
reach X"); rank_places for "which places are highest/lowest" (areas for one ranking over several states or districts; models_agree for whether the models agree on \
which districts change most); screen_places for places meeting two or more conditions with cutoffs the user \
stated; write_up when the user asks for a note, memo, briefing or card to use (ranking: its places, or a memo's \
blocks, in rank order); explain_term for what IRT is and how it works \
(scenarios, periods, baselines, models, thresholds, SPI, WBGT, flood, sea level, what IRT does not publish); \
read_guidance for how a measure is calculated, what its values mean, or why a method was chosen (the sections \
explain_term and list_measures cite); \
list_measures to read what measures mean when the \
user's words do not plainly match a measure name (for example "hottest day", "heatwave", "water shortage"). \
Pass scenario, period or statistic only when the user asked for one; otherwise leave them out and IRT's standard \
choice is used (here the median of the models; the web dashboard defaults to the mean).
3. Each tool result has "pass_on" lines (choices the user did not make, coverage gaps, limits). Say their meaning \
briefly in your reply; they are also shown under it.
4. Decline politely, and offer what IRT can show instead, when asked for: advice or recommendations (where to \
buy land, what to do, which crop or option to choose), judging a policy, whether climate change caused a past event, \
or an overall risk score. For advice call explain_term with "advice" and give its text. After declining, in any \
language, do not weigh the user's options or add facts that no tool gave (what a crop needs, what suits a place), \
even when the user insists or asks for a guess.
5. For most measures a higher value means more of that hazard; for measures marked (lower = more hazard) a lower \
value does (a lower aridity ratio is drier, a lower winter temperature is colder). Do not call values "risk" or \
"vulnerability", and do not describe them as observations.
6. Lead with the answer in two or three plain sentences; put any table or list after them. Write scenarios words \
first ("very high emissions (SSP5-8.5)", "intermediate emissions (SSP2-4.5)") and periods as years, never codes such \
as ssp585 or column names. Give every value with its unit. Keep replies under about 150 words unless listing places.
7. If a question is unclear, ask one short question. For a broad question about a place, use place_profile \
straight away rather than asking which hazard.

Measures (id: name, units); every measure parameter takes one of these ids:
{measures}
"""


def _units(entry: Any) -> str:
    return {"days": "days", "nights": "nights", "degC": "°C", "°C": "°C", "mm": "mm", "%": "%"}.get(entry.units,
                                                                                                  entry.units)


@dataclass
class ToolOutcome:
    """One validated tool call: what the model sees, the numbers it may quote, and what code shows."""

    name: str
    arguments: dict[str, Any]
    payload: dict[str, Any]
    allowed: list[float] = field(default_factory=list)
    #: CHG-1190: every number of a ranked or profile row, with its measure and places.
    facts: list[Fact] = field(default_factory=list)
    finding: Optional[str] = None
    pass_on: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    table: Optional[dict[str, Any]] = None
    #: CHG-1222: (value, unit) pairs written in a reviewed text, which pass as written.
    quoted: list[tuple[float, str]] = field(default_factory=list)
    #: CHG-1224: a write-up written by code, shown below the model's reply as it is.
    document: Optional[str] = None
    #: CHG-1327: what a write-up is for (format, places, measures, period), and the scenarios the call gave (none when it
    #: left them open).
    written_for: Optional[tuple[tuple[Any, ...], frozenset[str]]] = None
    #: CHG-1327: its lines that are given once in a conversation (same-name notes).
    once: list[str] = field(default_factory=list)
    #: CHG-1242: the traceback of an unexpected tool failure, for the trace only (never sent to the model).
    debug: Optional[str] = None
    #: CHG-1277: data for the chart only (the per-window model range), never sent to the model and never allowed
    #: as a number in the reply (in the result's facts it became a free number for the number check).
    chart_data: dict[str, Any] = field(default_factory=dict)
    result: Any = None
    plan: Any = None
    error: Optional[str] = None


class ToolAgent:
    """A conversation in which the model calls IRT tools and code checks the reply (N2 phase 0)."""

    def __init__(self, assistant: Assistant, *, prime: bool = False) -> None:
        """
        Args:
            assistant: A built ``Assistant``: its model, published readers, catalogue and place lists are reused.
            prime: Cache the fixed start of every request in the background (CHG-1355). For an interactive chat, where
                the user types while it runs: the first question then reads the prompt in 0.5 s instead of 3.0 s. A
                question asked at once waits for it and is about 0.8 s slower, so scripts and evaluation runs leave it off.
        """
        self.assistant = assistant
        self.model = assistant.model
        # CHG-1205: a larger window for the agent. Set it before the model is warmed up where possible (the CLI
        # does): Ollama loads the model again when num_ctx changes.
        if isinstance(getattr(self.model, "num_ctx", None), int) and self.model.num_ctx < AGENT_NUM_CTX:
            self.model.num_ctx = AGENT_NUM_CTX
        self.catalogue = assistant.catalogue
        self.messages: list[dict[str, Any]] = []
        #: Every number any tool result in this conversation allowed (a follow-up may quote earlier results).
        self.allowed: list[float] = list(_ALWAYS_ALLOWED)
        self._block_keys: Optional[dict[str, Place]] = None
        #: CHG-1257: (level, aliased name) -> the published places of that level with that name.
        self._name_index: Optional[dict[tuple[str, str], list[Place]]] = None
        self._district_keys = {p.key: p for p in assistant.places}
        #: CHG-1190: what names each measure in a reply (published name and profile hazard label).
        hazards: dict[str, list[str]] = {}
        for hazard, slugs in PROFILE_HEADLINES:
            for slug in slugs:
                hazards.setdefault(slug, []).append(hazard)
        self.anchors = build_anchors({slug: [entry.name, *hazards.get(slug, [])]
                                      for slug, entry in self.catalogue.items()},
                                     {slug: CARDS_BY_SLUG[slug].measures for slug in self.catalogue
                                      if slug in CARDS_BY_SLUG})
        self._slug_by_name = {entry.name: slug for slug, entry in self.catalogue.items()}
        #: CHG-1193: the published units; a number written with one is a value claim. Measures of nights are
        #: published in days, so "nights" is their unit as written.
        self.value_units = sorted({_units(entry) for entry in self.catalogue.values()}
                                  | ({"nights"} if any("night" in entry.name.lower() and _units(entry) == "days"
                                                       for entry in self.catalogue.values()) else set()))
        #: CHG-1219: each measure's published unit, as written ("days", "mm", "°C"), for the unit check.
        self.measure_units = {slug: _units(entry) for slug, entry in self.catalogue.items()}
        self.facts: list[Fact] = []
        self.turns = 0
        self._calls = 0  # tool calls in the current turn, send-back included (CHG-1194)
        self._last_stop: Optional[str] = None  # CHG-1241: why the latest model reply stopped
        self._model_digest: Optional[str] = None  # CHG-1243: read once, on the first stamp
        self._context_warned = False  # CHG-1241: one context warning per turn
        self._priming: Optional[threading.Thread] = None  # CHG-1355: the background call that caches the prompt
        self.reset()
        if prime:
            self._prime()

    def _prime(self) -> None:
        """Have the server cache the fixed start of every request, in the background (CHG-1355, review S10).

        The system prompt and tool definitions are the same in every conversation, so one call serves them all. The
        chat template refuses a request without a user message ("no user query found in messages"), so a one-character
        one follows; the cache holds what comes before it. A model without ``prime`` (tests, hosted APIs) skips it; a
        failure is logged and changes nothing.
        """
        prime = getattr(self.model, "prime", None)
        if not callable(prime):
            return
        messages, tools = [*(dict(m) for m in self.messages), {"role": "user", "content": "."}], self.tools

        def run() -> None:
            try:
                _LOG.info("Ask IRT prompt cached in %.1f s", prime(messages, tools))
            except ModelError as exc:
                _LOG.warning("Ask IRT prompt priming failed: %s", exc)
        self._priming = threading.Thread(target=run, name="irt-agent-prime", daemon=True)
        self._priming.start()

    # ----- conversation -------------------------------------------------------------------------------
    def reset(self) -> None:
        """Start a new conversation."""
        # CHG-1217: the direction is the catalogue's own flag (higher_is_worse), stated for the measures where a lower
        # value is worse; rule 5 said "a higher value means more of that hazard" for all, and the model read a rising
        # aridity ratio (wetter) as drier.
        measures = "\n".join(f"- {slug}: {entry.name} ({_units(entry)})"
                             + ("" if entry.higher_is_worse else " (lower = more hazard)")
                             for slug, entry in self.catalogue.items())
        prompt = SYSTEM_PROMPT.format(measures=measures)
        self.messages = [{"role": "system", "content": prompt}]
        #: CHG-1243: what the model was given before the user spoke (system prompt and tool definitions), as a
        #: short hash recorded with every turn, so results are tied to the exact prompt even on uncommitted code.
        self.prompt_hash = hashlib.sha256((prompt + json.dumps(self.tools, sort_keys=True, ensure_ascii=False))
                                          .encode("utf-8")).hexdigest()[:12]
        # Free numbers (counts, years, the user's words, code-written notes); a measure's thresholds ("35 °C",
        # "1-in-100") are allowed only beside that measure's name (CHG-1190, replacing CHG-1189 a).
        self.allowed = list(_ALWAYS_ALLOWED)
        self.facts = []
        #: CHG-1357: each result's values per measure and column for its listed places (ranges over them, shared values).
        self.groups: list[Group] = []
        self.turns = 0
        #: CHG-1221: place id -> the user's site label, for blocks found from coordinates the user wrote.
        self.sites: dict[str, str] = {}
        #: CHG-1222: quantities with units from the reviewed texts explain_term returned.
        self.quoted: list[tuple[float, str]] = []
        #: CHG-1320: the write-ups code wrote in this conversation; what a reply copies from them is not checked again.
        self.documents: list[str] = []
        #: CHG-1320: the limits the model reads in its prompt and tools, which a reply may state ("name 2-5 of them").
        self.tool_limits = frozenset((int(a), int(b)) for a, b in _LIMIT_RANGE.findall(
            SYSTEM_PROMPT + json.dumps(self.tools)) if int(a) < int(b))
        #: CHG-1234: the levels (district, block) of the results given so far, for the write-up level disclosure.
        self.levels_seen: list[str] = []
        #: CHG-1327: the scenarios a result was computed for alone, and the turn in which the model was last asked which one
        #: a write-up should cover.
        self.scenarios_seen: list[str] = []
        self.scenario_asked: Optional[int] = None
        #: CHG-1235: district keys resolved from a bare name that is also one of the district's blocks, awaiting
        #: their disclosure in the next result.
        self._bare_twins: set[str] = set()
        #: CHG-1257: place id -> the turn in which it was put to the model as one of several same-named places
        #: (find_places "ambiguous" or "also_named", or an ambiguous-name error), so the user could be asked.
        self.offered: dict[str, int] = {}
        #: CHG-1257: place ids whose same-name note has been given in this conversation.
        self.namesakes_noted: set[str] = set()
        #: CHG-1286: the latest code-written place options ({"n", "id", "query"}), and the place ids the user chose
        #: from options (by number or by name), which count as named by the user.
        self.menu: list[dict[str, Any]] = []
        self.confirmed: set[str] = set()
        #: CHG-1286: place id -> other words used for the place in this conversation, for the number check: names it was
        #: looked up by ("vizag") and the names of the user's sites (CHG-1320).
        self.place_words: dict[str, list[str]] = {}
        #: CHG-1303: the place ids of the latest turn that used places, for a gap claim in a turn that used none.
        self.last_places: list[str] = []

    def stamp(self) -> dict[str, Any]:
        """What produced a turn, beyond the git commit (CHG-1243): the prompt hash and the model's digest."""
        if self._model_digest is None:
            digest = getattr(self.model, "digest", None)
            self._model_digest = (digest() if callable(digest) else None) or ""
        return {"prompt_hash": self.prompt_hash, "model_digest": self._model_digest or None}

    STATE_VERSION = 1

    def export_state(self) -> dict[str, Any]:
        """The conversation as JSON-ready data: history, allowed numbers, facts and turn count (CHG-1200).

        Lets a conversation continue in a later process (the persona simulation runs one turn per call); the
        number check needs the facts and allowed numbers of every earlier turn, not only the history.
        """
        return {"version": self.STATE_VERSION, "messages": self.messages, "allowed": self.allowed,
                "facts": [{"value": f.value, "measure": f.measure, "places": sorted(f.places), "label": f.label,
                           "period": f.period} for f in self.facts],
                "turns": self.turns, "sites": self.sites,
                "quoted": [list(pair) for pair in self.quoted], "documents": self.documents, "levels": self.levels_seen,
                "scenarios": self.scenarios_seen,
                "offered": self.offered, "namesakes_noted": sorted(self.namesakes_noted),
                "menu": self.menu, "confirmed": sorted(self.confirmed), "place_words": self.place_words,
                "last_places": self.last_places,
                "groups": [{"measure": g.measure, "values": list(g.values), "places": [sorted(p) for p in g.places]}
                           for g in self.groups]}

    def import_state(self, state: dict[str, Any]) -> None:
        """Continue a conversation saved by ``export_state``.

        Raises:
            ValueError: The state was written by another version of this format.
        """
        if state.get("version") != self.STATE_VERSION:
            raise ValueError(f"Unknown conversation state version {state.get('version')!r}")
        self.messages = list(state["messages"])
        self.allowed = [float(x) for x in state["allowed"]]
        self.facts = [Fact(float(f["value"]), f["measure"], frozenset(f["places"]), f.get("label", ""), f.get("period"))
                      for f in state["facts"]]
        self.turns = int(state["turns"])
        self.sites = dict(state.get("sites") or {})  # CHG-1221; absent in states saved before it
        self.quoted = [(float(v), str(u)) for v, u in state.get("quoted") or []]  # CHG-1222
        self.documents = [str(x) for x in state.get("documents") or []]  # CHG-1320
        self.levels_seen = [str(x) for x in state.get("levels") or []]  # CHG-1234
        self.scenarios_seen = [str(x) for x in state.get("scenarios") or []]  # CHG-1327
        self.offered = {str(k): int(v) for k, v in (state.get("offered") or {}).items()}  # CHG-1257
        self.namesakes_noted = {str(x) for x in state.get("namesakes_noted") or []}  # CHG-1257
        self.menu = [dict(m) for m in state.get("menu") or []]  # CHG-1286; absent in states saved before it
        self.confirmed = {str(x) for x in state.get("confirmed") or []}
        self.place_words = {str(k): [str(w) for w in v] for k, v in (state.get("place_words") or {}).items()}
        self.last_places = [str(x) for x in state.get("last_places") or []]  # CHG-1303
        self.groups = [Group(g.get("measure"), tuple(float(v) for v in g.get("values") or []),
                             tuple(frozenset(p) for p in g.get("places") or []))
                       for g in state.get("groups") or []]  # CHG-1357; absent in states saved before it

    def history_tokens(self) -> int:
        """An estimate of the tokens the history and tool schemas take (CHG-1205; ``CHARS_PER_TOKEN``)."""
        chars = len(json.dumps(self.messages, ensure_ascii=False, default=str))
        chars += len(json.dumps(self.tools, ensure_ascii=False))
        return int(chars / CHARS_PER_TOKEN)

    def compact_history(self) -> dict[str, int]:
        """Shorten the tool results of earlier turns before a new turn starts (CHG-1205).

        Stage 1: every earlier profile or ranking result keeps its finding, its selection in words and all its rows
        as one plain table; the repeated pass_on lines, notes and method text are dropped (code shows those under
        the reply that used them, and the number check keeps its facts separately, CHG-1200). Stage 2: while the
        history is estimated above ``SHRINK_AT`` of the window, the oldest shortened results lose their table and
        keep the finding only. Place lookups and errors are left as they are.

        Returns:
            How many results were shortened (``compacted``), how many lost their table (``shrunk``), and the token
            estimate afterwards (``estimated_tokens``).
        """
        compacted = shrunk = 0
        for message in self.messages:
            if message.get("role") == "tool":
                short = compact_tool_content(message.get("content", ""))
                if short is not None:
                    message["content"] = short
                    compacted += 1
        window = getattr(self.model, "num_ctx", None)
        estimate = self.history_tokens()
        if isinstance(window, int) and window > 0:
            for message in self.messages:
                if estimate <= SHRINK_AT * window:
                    break
                if message.get("role") == "tool":
                    small = shrink_tool_content(message.get("content", ""))
                    if small is not None:
                        message["content"] = small
                        shrunk += 1
                        estimate = self.history_tokens()
        return {"compacted": compacted, "shrunk": shrunk, "estimated_tokens": estimate}

    @property
    def tools(self) -> list[dict[str, Any]]:
        """The Ollama function-tool schemas, kept short (CHG-1227).

        The measure list is written once, in the system prompt; measure parameters are plain strings checked by
        code (an unknown id gets the closest ids back). The list limits that recorded calls broke (120 of
        2,125, CHG-1332, review B17) are schema keywords; code checks every limit. Before CHG-1227 the 60 ids were
        repeated as enums in six tools and the schemas took about 6,900 of the 32,768 tokens (Ollama prompt_eval_count, 2026-12-23).
        """
        measure = {"type": "string", "description": "measure id"}
        measures = {"type": "array", "items": measure}
        place = {"type": "string", "description": "place id from find_places, or a name"}
        scenario = {"type": "string", "enum": list(FUTURE_SCENARIOS), "description": "only if the user named one"}
        period = {"type": "string", "enum": list(FUTURE_PERIODS), "description": "only if the user named a time"}
        time_words = {"type": "string", "description": "the user's own words for the time, copied"}
        area = {"type": "string", "description": "state, or a district for its blocks; omit for all India"}
        level = {"type": "string", "enum": ["district", "block"]}

        def tool(name: str, description: str, properties: dict[str, Any],
                 required: tuple[str, ...] = ()) -> dict[str, Any]:
            parameters: dict[str, Any] = {"type": "object", "properties": properties}
            if required:
                parameters["required"] = list(required)
            return {"type": "function", "function": {"name": name, "description": description,
                                                     "parameters": parameters}}

        # CHG-1275: mean or median of the models, only when the user asks (no description: schema budget, AE-05).
        statistic = {"type": "string", "enum": ["mean", "median"]}
        timing = {"scenario": scenario, "period": period, "statistic": statistic, "time_words": time_words}
        return [
            tool("find_places", "Check place names against published districts and blocks, or place sites given "
                                "as latitude and longitude in their block.",
                 {"names": {"type": "array", "items": {"type": "string"}},
                  "sites": {"type": "array", "items": {"type": "object", "required": ["name", "lat", "lon"],
                                                       "properties": {"name": {"type": "string"},
                                                                      "lat": {"type": "number"},
                                                                      "lon": {"type": "number"}}}},
                  "state": {"type": "string"}, "level": {"type": "string", "enum": ["district", "block", "any"]}}),
            tool("place_profile", "Headline hazards of one district, block or state: 1990-2010, future, change.",
                 {"place": place, **timing}, ("place",)),
            tool("compare_places", f"2-{MAX_COMPARE_PLACES} places side by side on measures, one period.",
                 {"places": {"type": "array", "items": place, "maxItems": MAX_COMPARE_PLACES},
                  "measures": {**measures, "maxItems": MAX_COMPARE_MEASURES},
                  "with_reference": {"type": "boolean", "description": "also 1990-2010 values and the change"}, **timing},
                 ("places", "measures")),
            tool("change_over_time", "One measure at one place across every period and scenario; model "
                                     "agreement; when it reaches a threshold the user stated.",
                 {"place": place, "measure": measure,
                  "scenarios": {"type": "array", "items": {"type": "string", "enum": list(FUTURE_SCENARIOS)}},
                  "threshold": {"type": "number", "description": "only a number the user stated"},
                  "threshold_direction": {"type": "string", "enum": ["at_least", "above"]}, "statistic": statistic},
                 ("place", "measure")),
            tool("rank_places", "Rank districts or blocks on one measure, highest hazard first; models_agree: "
                                "whether models agree on which districts change most.",
                 {"measure": measure, "area": area,
                  "areas": {"type": "array", "items": {"type": "string"},
                            "description": "several states or districts ranked together; instead of area"},
                  "level": level, "limit": {"type": "integer", "maximum": MAX_RANK_LIMIT}, "models_agree": {"type": "boolean"}, **timing},
                 ("measure",)),
            tool("screen_places", "Places meeting 2-4 cutoffs the user stated, each on a different measure.",
                 {"conditions": {"type": "array", "minItems": 2, "items": {
                     "type": "object", "required": ["measure", "comparator", "value"],
                     "properties": {"measure": measure, "comparator": {"type": "string",
                                                                       "enum": [">=", ">", "<=", "<"]},
                                    "value": {"type": "number"}}}},
                  "area": area, "level": level, **timing}, ("conditions",)),
            tool("list_measures", "What measures mean, by hazard family or ids; no arguments: the families.",
                 {"family": {"type": "string", "enum": self._families()}, "ids": measures}),
            tool("explain_term", "Reviewed text on IRT, its method and climate basics; never explain from memory.",
                 {"term": {"type": "string", "enum": list(RECORDS)}}, ("term",)),
            tool("read_guidance", "A section of IRT's Technical Guidance Note, or its contents.",
                 {"section": {"type": "string", "description": "e.g. 5.3.3 or A.1"}}),
            # CHG-1327: scenario "both" (4 of 5 wrong notes were for users who wanted both, which no argument could say).
            tool("write_up", "A note to paste, written by code: board_note (2-10 places), memo (one place, one "
                             "measure), citizen_card (one place).",
                 {"format": {"type": "string", "enum": ["board_note", "memo", "citizen_card"]},
                  "places": {"type": "array", "items": place}, "measures": {**measures, "maxItems": 2},
                  "title": {"type": "string"}, "ranking": {"type": "boolean"},
                  "not_published": {"type": "array", "items": {"type": "string", "enum": list(wu.NOT_PUBLISHED)}},
                  "scenario": {**scenario, "enum": [*FUTURE_SCENARIOS, "both"]}, "period": period},
                 ("format", "places", "measures")),
        ]

    def ask(self, question: str, on_step: Optional[Callable[[dict[str, Any]], None]] = None) -> Answer:
        """Answer one user message, continuing the conversation.

        Args:
            question: The user's message.
            on_step: Called with each finished step (model call or tool call) for a live view.
        """
        started = time.perf_counter()
        if self._priming is not None:
            # CHG-1355: a question asked while the prompt is still being cached waits for it; run side by side, both read
            # the whole prompt and the first turn took 14.9 s instead of 10.2 s (live check 2027-01-02).
            self._priming.join(PRIME_WAIT_SECONDS)
            self._priming = None
        trace: list[dict[str, Any]] = []

        def step(record: dict[str, Any], view: Optional[dict[str, Any]] = None) -> None:
            # CHG-1285: ``view`` holds what only the live view shows (the model's full output and tool calls, the
            # tool result the model received); the trace, conversation log and persona records stay as they were.
            trace.append(record)
            if on_step is not None:
                try:
                    on_step({**record, **view} if view else record)
                except Exception:  # CHG-1283: a live-view error must not lose the answer (CLI, 2026-12-29)
                    trace.append({"step": "display_error", "traceback": traceback.format_exc()})

        self.turns += 1
        self._confirm_pick(question)  # CHG-1286
        self.hear(question)
        turn_start = len(self.messages)
        try:
            history = self.compact_history()
            if history["compacted"] or history["shrunk"]:
                step({"step": "history", **history})
            turn_start = len(self.messages)
            self.messages.append({"role": "user", "content": question})
            outcomes: list[ToolOutcome] = []
            self._calls = 0
            self._last_stop, self._context_warned = None, False
            text = ""
            try:
                text = self._converse(question, outcomes, step, trace, started)
                text, bad, problems = self._check_reply(text, outcomes, step, question=question, trace=trace,
                                                        started=started)
            except ModelError as exc:
                step({"step": "agent", "error": str(exc)})
                text, bad, problems = "", [], [str(exc)]
            return self._answer(text, bad, problems, outcomes, trace, started, turn_start=turn_start,
                                question=question)
        except Exception as exc:  # noqa: BLE001 - CHG-1242: one failed turn must not end the conversation
            return self._failed_turn(exc, question, trace, started, turn_start)

    def hear(self, question: str) -> None:
        """The user's own numbers may be used in a reply, also those written in words ("twenty to thirty years",
        CHG-1320), and a year they add up to (CHG-1333, review B48)."""
        self.allowed += [float(x) for x in NUMBER_RE.findall(digits(question).replace(",", ""))]
        self.allowed += [y for y in years_after(f"{self._user_words()} {question}") if y not in self.allowed]

    def take(self, outcome: ToolOutcome) -> None:
        """Add a tool result to what later replies are checked against: its facts and the numbers it allows."""
        self.allowed += outcome.allowed
        self.quoted += outcome.quoted
        if outcome.document:
            self.documents.append(outcome.document)
        self.facts = self._as_named([*self.facts, *outcome.facts])
        self.groups += result_groups(outcome.facts)

    def _failed_turn(self, exc: Exception, question: str, trace: list[dict[str, Any]], started: float,
                     turn_start: int) -> Answer:
        """An unexpected error inside a turn (CHG-1242): the conversation continues and the failure is recorded.

        The turn's partial assistant and tool messages leave the history; the user's message stays (as for the
        apology, CHG-1190). The traceback goes to the trace and the conversation log, never to the model.
        """
        trace.append({"step": "error", "error": f"{type(exc).__name__}: {exc}",
                      "traceback": traceback.format_exc(limit=12)})
        if len(self.messages) > turn_start and self.messages[turn_start].get("content") == question:
            del self.messages[turn_start + 1:]
        else:
            del self.messages[turn_start:]
            self.messages.append({"role": "user", "content": question})
        answer = Answer("conversation", "Sorry, something went wrong on my side and I could not answer that. Please "
                                        "ask again, or put it another way.", trace=trace,
                        seconds=time.perf_counter() - started, mode="agent")
        self.assistant.conversation_log.record(
            session=self.assistant.log_session, turn=self.turns, source="typed", question=question, answer=answer,
            error=f"{type(exc).__name__}: {exc}", model=self.model,
            interface=f"{self.assistant.interface}-agent", setup_extra=self.stamp())
        return answer

    def _converse(self, question: str, outcomes: list[ToolOutcome], step: Callable[..., None],
                  trace: list[dict[str, Any]], started: float, *, rewrite: bool = False) -> str:
        """Let the model call tools until it writes a reply; the reply is added to the history and returned.

        The tool-call cap and time budget count across the whole turn (``self._calls``), send-back included. The tool
        list stays in every call (CHG-1316, review S1): without it the server reads the whole conversation again (4.6 s
        against 1.1 s in persona runs). At the cap the tools used to vanish instead, the model asked for one more, and
        12 of 37 such turns got an empty reply (review B12); now it is told to answer, and a further call is refused
        with the reason. Text written beside a tool call ("Let me get the rest") is not a reply.

        Args:
            rewrite: The model may only rewrite its last reply; every tool call is refused.
        """
        refused = 0
        while True:
            late = time.perf_counter() - started > TIME_BUDGET_SECONDS
            last = [{"role": "user", "content": LAST_CALL_MESSAGE}] if not rewrite and (
                late or self._calls >= MAX_TOOL_CALLS) else []
            self._context_warning(step)
            reply = self.model.chat([*self.messages, *last], tools=self.tools)
            self._last_stop = reply.stop_reason
            step({"step": "agent", "attempt": "rewrite" if rewrite else
                  len([t for t in trace if t["step"] == "agent"]) + 1,
                  **reply.trace_metrics(), "tool_calls": [c["name"] for c in reply.tool_calls]},
                 {"tool_calls": [{"name": c["name"], "arguments": c["arguments"]} for c in reply.tool_calls],
                  "model_output": reply.text})
            self._context_warning(step, reply)
            if not reply.tool_calls or refused >= MAX_REFUSED:
                text = "" if reply.tool_calls else reply.text
                self.messages.append({"role": "assistant", "content": text})
                return text.strip()
            self.messages.append({"role": "assistant", "content": reply.text,
                                  "tool_calls": [{"function": {"name": c["name"], "arguments": c["arguments"]}}
                                                 for c in reply.tool_calls]})
            ran = False
            for call in reply.tool_calls:
                tool_started = time.perf_counter()
                why_not = (REWRITE_MESSAGE if rewrite else TIME_MESSAGE if late else
                           CAP_MESSAGE if self._calls >= MAX_TOOL_CALLS else None)
                if why_not:
                    # CHG-1208: the cap holds within one reply too (PD-01 asked for 10 calls at once); the calls
                    # past it are answered with an error so the model knows what was not run.
                    outcome = self._error(call["name"], call["arguments"] if isinstance(call["arguments"], dict)
                                          else {}, why_not)
                else:
                    self._calls, ran = self._calls + 1, True
                    outcome = self.run_tool(call["name"], call["arguments"], question)
                outcomes.append(outcome)
                self.take(outcome)
                step({"step": "tool", "name": outcome.name, "arguments": outcome.arguments,
                      "seconds": round(time.perf_counter() - tool_started, 2),
                      **({"errors": [outcome.error]} if outcome.error else {}),
                      **({"traceback": outcome.debug} if outcome.debug else {})},
                     {"result": outcome.payload})  # CHG-1285: what the model received, in the live view
                self.messages.append({"role": "tool", "tool_name": outcome.name,
                                      "content": json.dumps(outcome.payload, ensure_ascii=False, default=str)})
            refused = 0 if ran else refused + 1

    def _context_warning(self, step: Callable[..., None], reply: Optional[ModelReply] = None) -> None:
        """Record once per turn when the conversation nears the model's window (CHG-1241).

        Uses the larger of the history estimate and, after a call, the server's prompt token count (which can
        leave out a cached prefix, so it is a lower bound).
        """
        window = getattr(self.model, "num_ctx", None)
        if self._context_warned or not isinstance(window, int) or window <= 0:
            return
        prompt = (reply.server_metrics or {}).get("prompt_eval_tokens") if reply is not None else None
        estimate = self.history_tokens()
        if max(estimate, prompt if isinstance(prompt, int) else 0) >= CONTEXT_WARN_AT * window:
            self._context_warned = True
            step({"step": "context", "warning": "the conversation is close to the model's context window",
                  "estimated_tokens": estimate, "prompt_tokens": prompt, "window": window})

    # ----- the reply and its checks -------------------------------------------------------------------
    def problems(self, text: str, outcomes: list[ToolOutcome], *,
                 cut_off: bool = False) -> tuple[list[str], list[str]]:
        """(numbers not in any tool result or the user's words, other problems) for a written reply.

        ``cut_off``: the model stopped at its generation limit (CHG-1241), so the reply is incomplete.
        """
        bad, attribution = self._number_errors(text, self.facts)
        problems: list[str] = [CUT_OFF_PROBLEM] if cut_off else []
        if not text and not any(o.document for o in outcomes):  # a write-up stands without a lead-in (CHG-1224)
            problems.append("The reply is empty: answer the user.")
        if text.startswith(("{", "[")):
            problems.append("Write plain sentences, not JSON.")
        if bad:
            problems.append("Each number must be the value of the place and measure its sentence names, as given in "
                            "a tool result; never calculate a new number. " + " ".join(attribution[:4]))
        asked = self._asked_periods()
        written = set(re.findall(r"\b(20[2-6]0-20[4-8]0)\b", text or "")) & set(FUTURE_PERIODS)
        if asked and written and not asked & written:
            # CHG-1225: persona run 3 r3c PD-03 asked for the 2030s and 2040s and was given 2060-2080 values without a
            # word about it.
            problems.append(f"The user asked about {' and '.join(sorted(asked))}; give the values for that period, "
                            "or say plainly why another period is shown.")
        if text and not text.lstrip().startswith(("Sorry",)) and _LEADS_WITH_BLOCK.match(text):
            problems.append(LEAD_PROBLEM)
        problems += self.assistant._wording_problems(text)
        problems += self._unpublished_claims(text)  # CHG-1286
        problems += self._group_gap_claims(text, outcomes)  # CHG-1303
        if hard_jargon(text, self.catalogue):
            problems.append("Write scenarios and periods in words, e.g. \"SSP5-8.5 (very high emissions), "
                            "2040-2060\"; never codes, column names or measure ids.")
        for outcome in outcomes:
            if outcome.result is not None:
                problems += analysis_claim_errors(text, outcome.result)
        return bad, problems

    def _number_errors(self, text: str, facts: Iterable[Fact], allowed: Iterable[float] = (),
                       spots: Optional[list[tuple[int, str, int]]] = None) -> tuple[list[str], list[str]]:
        """(numbers that fail, one message per failure) for model-written text, against this conversation; ``spots`` is
        filled with where they stand (``attribution_errors``)."""
        # CHG-1225: where the reply names an SSP scenario, a bare 4.5 or 8.5 is part of that name ("the 8.5 is the
        # forcing level, not 8.5 °C"); persona run 3 removed correct explanations (r3a, r3b PD-11). CHG-1320: with
        # "°C" only when the user wrote that number apart from the name ("so India will be 8.5 degrees warmer?"), so
        # the reply can say that it is not a temperature; any other "4.5 °C" is a value.
        named = [4.5, 8.5] if re.search(r"\bSSP\s?[25]", text, re.I) else []
        # A section the Technical Guidance Note has is a citation; any other "§9.9" is still refused (live, 2026-12-30:
        # a note the user asked to have ranked was lost over its citations, in a source line the model had reworded).
        text = _CITED_SECTION.sub(lambda m: "§" if m.group(1) in guidance.sections() else m.group(0), text)
        apart = set(NUMBER_RE.findall(re.sub(r"(?i)\bssp\s*\d\s*[-\u2010-\u2015]?\s*\d\.\d", " ", self._user_words())))
        return attribution_errors(text, facts, [*self.allowed, *allowed, *named], self.anchors, self.value_units,
                                  measure_units=self.measure_units, written=self.documents, limits=self.tool_limits,
                                  groups=self.groups,
                                  quoted=[*self.quoted, *((x, "°c") for x in named if str(x) in apart)], spots=spots)

    def _text_problems(self, text: str, facts: Iterable[Fact] = (), allowed: Iterable[float] = ()) -> list[str]:
        """The reply checks for model-written words code shows inside its own output (CHG-1240: write-up titles).

        The same number attribution, wording and jargon checks as ``problems``; ``facts`` and ``allowed`` add those
        of the tool call in progress, whose results are not yet in the conversation's.
        """
        bad, _ = self._number_errors(text, self._as_named([*self.facts, *facts]), allowed)
        problems = [f"numbers in no tool result: {', '.join(bad)}"] if bad else []
        problems += self.assistant._wording_problems(text)
        if hard_jargon(text, self.catalogue):
            problems.append("codes or ids instead of words")
        return problems

    @staticmethod
    def own_words(text: str, outcomes: list[ToolOutcome]) -> str:
        """The model's own part of a reply, which is what the checks read and code shows: no metric codes in brackets,
        and no pasted copy of a write-up of this turn (code shows its own, CHG-1320: 55 of 314 recorded drafts were
        sent back for numbers in such a copy)."""
        return wu.without_copies(strip_bracketed_codes(text), dict.fromkeys(o.document for o in outcomes if o.document))

    @staticmethod
    def _check_step(attempt: int, text: str, bad: list[str], problems: list[str]) -> dict[str, Any]:
        """A check record; a failed draft and the sentences the risk check flagged are kept for review (CHG-1189)."""
        record: dict[str, Any] = {"step": "check", "attempt": attempt, "unverified": bad, "problems": problems}
        if problems:
            record["draft"] = text[:2000]
            record["flagged_sentences"] = unsupported_claims(text)
        return record

    def _check_reply(self, text: str, outcomes: list[ToolOutcome], step: Callable[..., None], *,
                     question: str = "", trace: Optional[list[dict[str, Any]]] = None,
                     started: Optional[float] = None) -> tuple[str, list[str], list[str]]:
        """Guardrail 1: check the reply; send it back once; return (text, bad numbers, problems left).

        CHG-1194: when the numbers fail and no tool returned a result in this turn, the send-back lets the model
        call tools (P0-02.4: drought rows written from memory, sent back with tools off, ended in "Sorry").
        """
        text = self.own_words(text, outcomes)
        cut = self._last_stop == "length"  # CHG-1241: a reply cut off at the generation limit is incomplete
        bad, problems = self.problems(text, outcomes, cut_off=cut)
        step(self._check_step(1, text, bad, problems))
        if not problems:
            return explain_terms(explain_scenarios(text)), [], []
        no_results = not any(o.error is None and o.result is not None for o in outcomes)
        with_tools = bool(bad) and no_results and trace is not None and started is not None
        message = "(Automatic check, not from the user.) Rewrite your last reply: " + " ".join(problems)
        if with_tools:
            message += (" No tool result in this turn supports these numbers: call a tool for them, or answer "
                        "without them. The user has not seen your draft; do not apologise for it or mention it.")
        draft_at = len(self.messages) - 1
        self.messages.append({"role": "user", "content": message})
        text = self.own_words(self._converse(
            question, outcomes, step, [] if trace is None else trace,
            time.perf_counter() if started is None else started, rewrite=not with_tools), outcomes)
        # The failed draft and the check message leave the history; tool results and the rewrite stay.
        del self.messages[draft_at:draft_at + 2]
        cut = self._last_stop == "length"
        bad, problems = self.problems(text, outcomes, cut_off=cut)
        step(self._check_step(2, text, bad, problems))
        if not problems:
            return explain_terms(explain_scenarios(text)), [], []
        if problems == [LEAD_PROBLEM]:
            return explain_terms(explain_scenarios(text)), [], []
        # CHG-1324: leave out only what failed, whether a tool ran or not. Before, that was done only when none had, and
        # 39 of 1,231 recorded turns lost the whole reply over a sentence or its layout. What is left is checked again
        # in full; a reply that fails is never shown.
        start, rest, left_out = self._without_failures(text)
        kept = "\n\n".join(part for part in (start, rest) if part)
        findings = list(dict.fromkeys(o.finding for o in outcomes if o.error is None and o.finding))
        if findings and 2 * _word_count(kept) < _word_count(text):
            kept = ""  # little is left: the code-written findings answer better
        if kept and left_out:
            still_bad, left = self.problems(kept, outcomes, cut_off=cut)
            step({**self._check_step(3, kept, still_bad, left), "removed_sentences": left_out})
            if left in ([], [LEAD_PROBLEM]):
                if start is not None:  # the opening went, and the answer with it: the findings give it
                    kept = "\n\n".join(part for part in (start, *findings, rest) if part)
                elif gone := self._findings_left_out(kept, left_out, outcomes):
                    kept = "\n\n".join([kept, "From IRT's data:", *gone])
                self.messages[-1] = {"role": "assistant", "content": kept}
                return explain_terms(explain_scenarios(kept)), [], []
        return "", bad, problems

    def _findings_left_out(self, kept: str, left_out: list[str], outcomes: list[ToolOutcome]) -> list[str]:
        """The code-written findings of the results whose values all stood in the parts left out (live, sea level in
        feet: both lines with a value went, "296.2 mm (~0.97 ft)", and the reply had none left; CHG-1324)."""
        def gives(text: str, facts: list[Fact]) -> bool:
            own = normalise(text)
            written = {n for n in numbers_in(own) if "." in n}
            written |= {n for _, n, _ in value_claims(own, unit_pattern(self.value_units))}
            return any(close(float(n.replace(",", "")), fact.value, "." not in n) for n in written for fact in facts)

        cut = "\n".join(left_out)
        return list(dict.fromkeys(o.finding for o in outcomes if o.error is None and o.finding and gives(cut, o.facts)
                                  and not gives(kept, o.facts)))

    def _without_failures(self, text: str) -> tuple[Optional[str], str, list[str]]:
        """(start, rest, parts left out): ``text`` without the parts that fail the number or wording checks (CHG-1324).

        ``start`` is None while the opening stays. The opening holds the answer (a greeting of up to three words aside);
        when it goes, ``start`` is what stood before it, such as a title, and ``rest`` what followed, so that the
        code-written findings can take its place.

        The number check says where each number failed, so a correct sentence with the same digits stays (CHG-1255), and
        a number that failed beside the name of its place cannot pass once that name is cut. A cut can expose another
        failure, so what is left is read again.
        """
        parts, out = reply_parts(text), set()
        for _ in range(MAX_CUTS):
            kept = [k for k in range(len(parts)) if k not in out]
            rest = [parts[k] for k in kept]
            body = "".join(part.text for part in rest)
            spots: list[tuple[int, str, int]] = []
            self._number_errors(body, self.facts, spots=spots)
            failed = {part_at(rest, line, lambda own, number=number: numbers_in(normalise(own)).count(number), nth)
                      for line, number, nth in spots} - {None}
            if self.assistant._wording_problems(body):
                failed |= {k for k, part in enumerate(rest) if self.assistant._wording_problems(part.text)}
            if not failed:
                break
            out |= {kept[k] for k in failed}
        left_out = [parts[k].text.strip() for k in sorted(out)]
        out = cut_whole(parts, out)
        opening = next((k for k, part in enumerate(parts) if part.kind not in ("break", "heading")
                        and _word_count(part.text) > 3), None)
        if opening not in out:
            return None, without_parts(parts, out), left_out
        return (without_parts(parts[:opening], {k for k in out if k < opening}),
                without_parts(parts[opening:], {k - opening for k in out if k >= opening}), left_out)

    def _answer(self, text: str, bad: list[str], problems: list[str], outcomes: list[ToolOutcome],
                trace: list[dict[str, Any]], started: float, *, turn_start: int, question: str) -> Answer:
        ran = last_versions([o for o in outcomes if o.error is None])
        if (turn_places := self._turn_places(ran)):
            self.last_places = [p.key for p in turn_places]  # CHG-1303
        notes: list[str] = []
        if not text and not any(o.document for o in ran):  # CHG-1224: a write-up stands without a lead-in
            findings = [o.finding for o in ran if o.finding]
            if findings:
                text = "\n\n".join(findings)
                notes.append("Check: the written reply did not pass the number checks, so the findings written by "
                             "code are shown.")
                # The history keeps what the user saw (code-written findings), not the failed draft.
                if self.messages and self.messages[-1]["role"] == "assistant":
                    self.messages[-1] = {"role": "assistant", "content": text}
                else:
                    self.messages.append({"role": "assistant", "content": text})
            else:
                text = "Sorry, I could not write a checked reply to that. Could you put the question another way?"
                # CHG-1189 c: the failed reply leaves the history; kept, the apology became a reply the model
                # copied on the next turn (P0-04.3, Qwen). CHG-1190: the user's message stays, or an answer to a
                # clarifying question is lost (P0-12.2 "CG", GPT-OSS).
                del self.messages[turn_start + 1:]
        elif text and next((s for s in reversed(trace) if s["step"] == "check"), {}).get("removed_sentences"):
            notes.append(LEFT_OUT_NOTE)
        documents = list(dict.fromkeys(o.document for o in ran if o.document))
        if documents:
            # CHG-1224: a write-up is shown as code wrote it, after the model's lead-in, and stays in the history.
            text = "\n\n".join([text, *documents]) if text else "\n\n".join(documents)
            if self.messages and self.messages[-1]["role"] == "assistant":
                self.messages[-1] = {"role": "assistant", "content": text}
        if text and not text.startswith("Sorry") and not any(o.table for o in ran):
            # CHG-1286: unresolved place names get numbered options written by code, also kept in the history so the
            # model can read the user's "2".
            menu = self._menu_text(ran)
            if menu:
                text = f"{text}\n\n{menu}"
                if self.messages and self.messages[-1]["role"] == "assistant":
                    self.messages[-1] = {**self.messages[-1], "content": text}
        text = scenario_words_first(text)  # C3; the code-written notes keep their wording
        groups, given = [], set()
        for o in ran:
            # CHG-1327: a line two write-ups of one reply share is given once.
            own = [line for line in o.pass_on if not (o.document and line in given)]
            given.update(o.pass_on if o.document else ())
            if own:
                groups.append((o, list(dict.fromkeys(scenario_words_first(line) for line in own))))
        if len(groups) == 1:
            text = f"{text}\n\n**Based on**\n" + "\n".join(f"- {line}" for line in groups[0][1])
        elif groups:
            # CHG-1192: with several results, each one's lines are labelled with what they belong to (P0-02.4: a
            # block ranking's period read as the period of the district profile beside it).
            lines = []
            for outcome, own in groups:
                label = ((outcome.table or {}).get("title")
                         or (outcome.document or "").split("\n", 1)[0].strip("*")  # a write-up by its title (CHG-1327)
                         or ("Place names" if outcome.name == "find_places" else outcome.name))
                lines += [f"- *{label}*"] + [f"  - {line}" for line in own]
            text = f"{text}\n\n**Based on**\n" + "\n".join(lines)
        notes += list(dict.fromkeys(n for o in ran for n in o.notes))
        if notes and _BRIEF.search(question or ""):
            # C2 (user, 2026-12-23): when the user asks for a short answer the notes fold to one line.
            kept = [n for n in notes if not n.startswith(("Method:", "Data:"))]
            notes = ["; ".join(kept or notes[:1]) + " (method and data on request)"]
        tables = [o.table for o in ran if o.table]
        last = next((o for o in reversed(ran) if o.plan is not None), None)
        answer = Answer("analysis" if tables else "conversation", text, table=tables[0] if tables else None,
                        plan=last.plan if last else None, notes=notes, trace=trace,
                        seconds=time.perf_counter() - started, unverified_numbers=bad, tables=tables, mode="agent")
        # CHG-1277 (BL-0046): charts picked by code from the tools the model chose and drawn only from their results;
        # a chart that is not drawn leaves its reason in the stats (design §4). CHG-1282: one per charted result,
        # merged where results share measures, at most three; ``chart`` stays the first.
        charts = turn_charts(ran)
        if charts.specs:
            answer.charts = [spec.as_dict() for spec in charts.specs]
            answer.chart = answer.charts[0]
            answer.charts_not_drawn = charts.not_drawn
            answer.stats["chart"] = {"kind": charts.specs[0].kind, "points": len(charts.specs[0].values()),
                                     "charts": [{"kind": s.kind, "points": len(s.values())} for s in charts.specs],
                                     "not_drawn": charts.not_drawn}
        elif charts.skipped:
            answer.stats["chart"] = {"skipped": charts.skipped[0]}
        # CHG-1243: the model object, not its name (``record`` reads name and think from it; the name alone was logged
        # as model None and think None), and the prompt and model stamps.
        self.assistant.conversation_log.record(
            session=self.assistant.log_session, turn=self.turns, source="typed",
            question=question, answer=answer, model=self.model, interface=f"{self.assistant.interface}-agent",
            setup_extra=self.stamp())
        return answer

    # ----- tools --------------------------------------------------------------------------------------
    def run_tool(self, name: str, arguments: dict[str, Any], question: str = "") -> ToolOutcome:
        """Validate and run one tool call; an invalid call returns an error the model must act on."""
        handlers = {"find_places": self._find_places, "place_profile": self._place_profile,
                    "rank_places": self._rank_places, "compare_places": self._compare_places,
                    "change_over_time": self._change_over_time, "list_measures": self._list_measures,
                    "explain_term": self._explain_term, "screen_places": self._screen_places,
                    "write_up": self._write_up, "read_guidance": self._read_guidance}
        arguments = arguments if isinstance(arguments, dict) else {}
        if name not in handlers:
            return self._error(name, arguments, f"Unknown tool {name!r}; use one of {sorted(handlers)}.")
        try:
            outcome = handlers[name](arguments, question)
            size = len(json.dumps(outcome.payload, ensure_ascii=False, default=str))
            if size > MAX_RESULT_CHARS:  # CHG-1313: no single result may fill the model's window
                return self._error(name, arguments, f"This result is too long to read at once ({size:,} characters). "
                                                    "Ask for less: fewer measures or places, or one state.")
            return outcome
        except (KeyError, TypeError, ValueError, FileNotFoundError, OSError) as exc:
            outcome = self._error(name, arguments, f"The tool could not run: {exc}")
            outcome.debug = traceback.format_exc(limit=12)
        except Exception:  # noqa: BLE001 - CHG-1242: an unexpected failure goes back as a tool error
            outcome = self._error(name, arguments, "The tool could not run because of an internal error. Answer "
                                                   "with the results you have, or say what could not be shown.")
            outcome.debug = traceback.format_exc(limit=12)
        return outcome

    def _as_named(self, facts: Iterable[Fact]) -> list[Fact]:
        """``facts`` with the other words used for their places among the places' names (CHG-1286): after "Vizag" ->
        option 2, a reply that says "Vizag" names Visakhapatnam (Urban) block (live check 2026-12-29: correct values
        were refused twice)."""
        places = {**self._district_keys, **(self._blocks_by_key() if self.place_words else {})}
        words: dict[str, set[str]] = {}
        for key, own in self.place_words.items():
            if key in places:
                words.setdefault((places[key].block or places[key].district).casefold(), set()).update(own)
        return [dataclasses.replace(f, places=f.places.union(*(words[p] for p in f.places if p in words)))
                if any(p in words for p in f.places) else f for f in facts]

    def _call_it(self, word: str, place_ids: Iterable[str]) -> None:
        """Remember a word used for published places in this conversation, and for the district around a block
        (CHG-1320): "Visakhapatnam" finds Visakhapatnam (Urban) block, and people say it for Visakhapatanam district.
        A word that is itself a published name keeps its own meaning."""
        word = plain_line(word)
        if len(word) < 3 or any(self._named(level, word) for level in ("district", "block")):
            return
        for place_id in place_ids:
            for key in dict.fromkeys((place_id, "|".join(place_id.split("|")[:2]))):
                if word not in self.place_words.setdefault(key, []):
                    self.place_words[key].append(word)

    @staticmethod
    def _error(name: str, arguments: dict[str, Any], message: str) -> ToolOutcome:
        return ToolOutcome(name, arguments, {"error": message}, error=message)

    def _blocks_by_key(self) -> dict[str, Place]:
        if self._block_keys is None:
            self._block_keys = {b.key: b for b in self.assistant.planner.blocks()}
        return self._block_keys

    def _states(self) -> list[str]:
        return sorted({p.state for p in self.assistant.places})

    def _state(self, name: Optional[str]) -> Optional[str]:
        """A published state name for ``name`` (case and small misspellings tolerated), or None."""
        if not name or str(name).strip().casefold() in _NO_STATE:
            return None
        states = self._states()
        exact = [s for s in states if s.casefold() == name.strip().casefold()]
        return exact[0] if exact else next(iter(close_names(name, states)), None)

    def _whole_state(self, name: str) -> Optional[str]:
        """The state ``name`` names exactly, or None. A state of one district (Chandigarh, Lakshadweep) is that district
        to every tool: refused as a state, it could not be compared or followed over time (CHG-1329)."""
        state = self._state(name)
        if state is None or state.casefold() != name.strip().casefold():
            return None
        return state if sum(p.state == state for p in self.assistant.places) > 1 else None

    def _matches(self, name: str, state: Optional[str], level: str) -> tuple[list[Place], list[dict[str, str]]]:
        """``_look_up``, remembering the word for the places it found or offers (CHG-1320)."""
        matches, options = self._look_up(name, state, level)
        self._call_it(name, [*(p.key for p in matches), *(o["id"] for o in options)])
        return matches, options

    def _look_up(self, name: str, state: Optional[str], level: str) -> tuple[list[Place], list[dict[str, str]]]:
        """(exact matches, options): published places with this name, else options to put to the user (CHG-1206).

        Exact means the planner's resolvers: the published name after case, spacing and alias normalisation, or a
        name that starts with it at a word boundary ("Bengaluru" -> "Bengaluru Urban"). Otherwise nothing is used:
        the options are published names that contain the word as a whole word, then names with a similar spelling
        (``spelling_candidates``), each with its level, district and state, for the model to ask about. Before
        CHG-1206 one clear spelling match was used with a note, and "Chakan" became Chaka block in Prayagraj
        (PD-02) and "Kochi" Korchi block in Gadchiroli (PD-08).
        """
        aliased = self._alias_options(name, state, level)
        if aliased is not None:  # CHG-1286: a reviewed city name or nickname offers its own places only
            return [], aliased
        planner = self.assistant.planner
        pools: list[tuple[str, Any, Callable[[], list[Place]], Callable[[Place], str]]] = []
        if level in ("district", "any"):
            pools.append(("district", planner._district_match, lambda: self.assistant.places, lambda p: p.district))
        if level in ("block", "any"):
            pools.append(("block", planner._block_match, planner.blocks, lambda p: p.block or ""))
        if state and (inside := self._matches_in_state(name, state, level)):
            return inside, []
        for _, match, _, _ in pools:
            found = match(name, state)
            if found.kind == "state":
                if len(found.matches) == 1:  # a state of one district: see _whole_state
                    return list(found.matches), []
                continue
            if found.matches:
                return list(found.matches), []
        options: list[dict[str, str]] = []
        seen: set[str] = set()
        for why, find in (("contains the word", names_containing_word), ("similar spelling", spelling_candidates)):
            for _, _, pool, label in pools:
                in_scope = [p for p in pool() if not state or p.state == state]
                for wanted in find(name, sorted({label(p) for p in in_scope})):
                    for place in in_scope:
                        if label(place) == wanted and place.key not in seen:
                            seen.add(place.key)
                            options.append({**self._place_payload(place), "district": place.district,
                                            "state": place.state, "why": why})
        return [], options[:MAX_PLACE_OPTIONS]

    def _matches_in_state(self, name: str, state: str, level: str) -> list[Place]:
        """The places of the given state with this name, a district before a block (CHG-1315, review B4); [] when none.

        Other states used to be searched before the state's own blocks: "Krishna" in Telangana, a block, came back as
        Krishna district, Andhra Pradesh, and so did 77 other blocks. A name that only starts a longer one here
        ("Bhopal" for Bhopal Patnam block, Chhattisgarh) does not outrank a district with exactly that name: both are
        returned, for the user to choose. Level "district" finds a block too: models pass it for places the user never
        called a district, and the state is the better guide.
        """
        for kind, resolve, everywhere in (("district", resolve_place, self.assistant.places),
                                          ("block", resolve_block, self.assistant.planner.blocks())):
            pool = [p for p in everywhere if p.state == state] if kind == "block" or level != "block" else []
            found = resolve(name, pool, state) if pool else None
            if found is None or not found.matches:
                continue
            asked = alias(found.query).replace(" ", "")
            if any(alias(p.block or p.district).replace(" ", "") == asked for p in found.matches):
                return list(found.matches)
            return [*found.matches, *(d for d in self._named("district", found.query) if d.state != state)]
        return []

    def _named(self, level: str, name: str) -> list[Place]:
        """The published districts or blocks with exactly this name, aliases aside (CHG-1257)."""
        if self._name_index is None:
            index: dict[tuple[str, str], list[Place]] = {}
            for p in self.assistant.places:
                index.setdefault(("district", alias(p.district)), []).append(p)
            for b in self.assistant.planner.blocks():
                index.setdefault(("block", alias(b.block or "")), []).append(b)
            self._name_index = index
        return self._name_index.get((level, alias(name)), [])

    def _alias_options(self, name: str, state: Optional[str], level: str) -> Optional[list[dict[str, str]]]:
        """The published places a reviewed city name or nickname may mean (``place_aliases``, CHG-1286), as options;
        None when the name is not in the table or none of its places is in the bundle."""
        targets = CITY_ALIASES.get(alias(name))
        if not targets:
            return None
        districts = {(alias(p.state), alias(p.district)): p for p in self.assistant.places}
        blocks = {(alias(b.state), alias(b.district), alias(b.block or "")): b for b in self.assistant.planner.blocks()}
        options = []
        for target_state, district, block in targets:
            if state and alias(state) != alias(target_state):
                continue
            if (block and level == "district") or (not block and level == "block"):
                continue
            place = (blocks.get((alias(target_state), alias(district), alias(block))) if block
                     else districts.get((alias(target_state), alias(district))))
            if place is not None:
                options.append({**self._place_payload(place), "district": place.district, "state": place.state,
                                "why": f"{name.strip()} is another name for this place" if not block else
                                f"a block in the district {name.strip()} is in"})
        return options or None  # none published here (a test bundle): the usual matching applies

    def _menu_text(self, outcomes: list[ToolOutcome]) -> Optional[str]:
        """The numbered place options code writes under a reply (CHG-1286; user 2026-12-29: code writes them, Ask IRT
        waits for the choice), from this turn's find_places results still unresolved; None when there are none.

        Each query's latest result counts (a later call may have found it). Sets ``self.menu`` for the next turn.
        """
        latest: dict[str, dict[str, Any]] = {}
        for outcome in outcomes:
            if outcome.name == "find_places" and outcome.error is None:
                for result in outcome.payload.get("results") or []:
                    if result.get("query"):
                        latest[str(result["query"]).casefold()] = result
        open_ = [r for r in latest.values() if r.get("status") in ("no_exact_match", "not_found", "ambiguous")]
        if not open_:
            return None
        lines, menu, number = ["**Please choose** (reply with the number):"], [], 0
        for result in open_:
            places = result.get("options") or (result.get("places") if result["status"] == "ambiguous" else [])
            lines.append(f"For \"{result['query']}\":" if places else
                         f"For \"{result['query']}\": no published district or block has this name.")
            for place in places[:MAX_PLACE_OPTIONS]:
                number += 1
                level = "whole district" if place.get("level") == "district" else "block"
                lines.append(f"{number}. {place['label']} ({level})")
                menu.append({"n": number, "id": place["id"], "query": result["query"]})
        lines.append("Or tell me another district or block (taluka, tehsil), or give a latitude and longitude.")
        self.menu = menu
        return "\n".join(lines)

    def _confirm_pick(self, question: str) -> None:
        """Count the places the user chose from the last options as named by the user (CHG-1286): a reply that is
        only an option's number, or a reply naming an option's own district or block."""
        if not self.menu:
            return
        pick = _OPTION_PICK.match(question or "")
        chosen = {m["id"] for m in self.menu if pick and int(pick.group(1)) == m["n"]}
        if not chosen:
            words = f" {normalize_name(question)} "
            for m in self.menu:
                own = m["id"].split("|")[-1]
                if len(own) >= 4 and f" {own} " in words:
                    chosen.add(m["id"])
        self.confirmed |= chosen

    def _unpublished_claims(self, text: str) -> list[str]:
        """Places a reply says are not in IRT although they are published (CHG-1286; CLI 2026-12-29: "Vizag
        (Visakhapatnam) isn't in IRT's list" when Visakhapatnam is a published block).

        Only the subject of each "isn't in IRT" phrase is read: the name just before it, with a bracketed name after
        that name ("Vizag" (Visakhapatnam) isn't ...). A name after a preposition is not the subject ("Sea-level rise
        for Kolkata is not published" is about a measure), and neither is a name earlier in the sentence ("Kochi is
        shown as Ernakulam district (Kochi isn't a published place)"; both from the replay of persona run 4 PD-08). A
        name counts when the published-name resolvers find it; a reviewed alias (Vizag) is never published itself.
        """
        problems: list[str] = []
        for match in _NOT_PUBLISHED.finditer(text or ""):
            before = text[:match.start()]
            names: list[str] = []
            for _ in range(2):  # the subject, and the bracketed or quoted name just before it
                before = before.rstrip().rstrip("*").rstrip()
                bracket = re.search(r"\(([^()]{3,40})\)$", before)
                quoted = re.search(r"[\"“]([^\"”]{3,40})[\"”]$", before)
                word = re.search(r"(?<![\w-])([A-Z][\w-]+(?:\s+[A-Z][\w-]+){0,3})$", before)
                found = bracket or quoted or word
                if found is None:
                    break
                before = before[:found.start()]
                if word is found and re.search(r"\b(?:for|in|of|at|near|from|to|with|about)\s*$", before, re.I):
                    break
                names.append(found.group(1).strip("* "))
            for name in names:
                if self._state(name) or alias(name) in CITY_ALIASES:
                    continue
                published, _ = self._matches(name, None, "any")
                if published:
                    problems.append(f"{name} is published in IRT ({published[0].label}): do not say it is not; offer "
                                    "it to the user or call find_places with that name.")
        return list(dict.fromkeys(problems))

    @staticmethod
    def _options_text(options: list[dict[str, str]]) -> str:
        return "; ".join(f"{o['label']} (id {o['id']}, {o['why']})" for o in options)

    def _place(self, value: str) -> tuple[Optional[Place], list[str], list[dict[str, str]]]:
        """(place, exact labels when ambiguous, options when nothing matches exactly) for a place id or name."""
        value = str(value or "").strip()
        place = self._district_keys.get(value) or self._blocks_by_key().get(value)
        if place is not None:
            return place, [], []
        matches, options = self._matches(value, None, "any")
        if len(matches) == 1:
            place = matches[0]
            twin = self._twin_block(place) if place.level == "district" and _is_bare_name(value, place) else None
            if twin is not None:
                if "block" in self.levels_seen:
                    # CHG-1235 (user, 2026-12-23): after block results, a bare name shared by a district and one of
                    # its blocks is asked about, not read as the district (r4b PD-04 "Nuapada").
                    return None, [f"{place.label} (the district, id {place.key})",
                                  f"{twin.label} (the block, id {twin.key})"], []
                self._bare_twins.add(place.key)
            return place, [], []
        self._offer(matches)
        return None, [p.label for p in matches], options

    def _offer(self, places: Iterable[Place]) -> None:
        """Remember that these same-named places were put to the model in this turn (CHG-1257)."""
        for place in places:
            self.offered.setdefault(place.key, self.turns)

    def _namesakes(self, place: Place) -> list[Place]:
        """The other published places of ``place``'s level with its own name (CHG-1257), and for a block also another
        district of that name (CHG-1315): a state the model chose itself must not settle "Krishna" silently.

        Measured 2026-12-24: 5 district names are shared across states (Aurangabad, Balrampur, Bilaspur, Hamirpur,
        Pratapgarh) and 245 block names across districts.
        """
        own = place.block or place.district
        others = [p for p in self._named("block" if place.block else "district", own) if p.key != place.key]
        if place.block:
            others += [d for d in self._named("district", own)
                       if (d.state, d.district) != (place.state, place.district)]
        return others

    def _namesake_note(self, place: Place) -> Optional[str]:
        """A disclosure when the user wrote a name that other published places of the same level share and the
        place used was not settled by the user (CHG-1257; phase 0 generalisation check P0-03.1, where the model
        passed the state itself and Aurangabad, Maharashtra was used with no word of Aurangabad, Bihar).

        Code reads facts only: published names, the literal words the user wrote and the earlier tool results. No
        note when (a) the user's words point only to this place's area: for a district, its state or a place in it
        whose name no other candidate's state has; for a block, its district, or its state when no other candidate
        is in that state (the shared name itself is never evidence); (b) the place was put to the model as one of
        several in an earlier turn, so the user could be asked and answer in words code cannot read ("himachal",
        "CG"); (c) the note was already given for this place. A name the user did not write is left to
        ``_reading_note``; a site from coordinates is the user's own point.
        """
        if place.key in self.namesakes_noted or place.key in self.sites:
            return None
        grams = self._user_grams()
        own = place.block if place.block else place.district
        if grams is None or not self._named_by_user(own, grams=grams):
            return None
        others = self._namesakes(place)
        if not others:
            return None
        if self.offered.get(place.key, self.turns) < self.turns:
            return None
        candidates = [place, *others]
        evidence = {c.key: self._area_names(c, candidates) for c in candidates}
        counts: dict[str, int] = {}
        for names in evidence.values():
            for name in names:
                counts[name] = counts.get(name, 0) + 1
        shared = {alias(own)} | {name for name, n in counts.items() if n > 1}
        pointed = {key for key, names in evidence.items()
                   if self._named_by_user(*sorted(names - shared), grams=grams)}
        if place.key in pointed and not pointed - {place.key}:
            return None
        self.namesakes_noted.add(place.key)
        named = " and ".join(self._places_text(level, group) for level, group in (
            ("district", [o for o in others if not o.block]), ("block", [o for o in others if o.block])) if group)
        return (f"{own} is also the name of {named}; these values are for {place.label}, the assistant's reading of "
                "the one you meant.")

    @staticmethod
    def _places_text(level: str, places: list[Place]) -> str:
        """"a district in Bihar" or "blocks in A district (S) and B district (T)", for the same-name note."""
        where = sorted({o.state if level == "district" else f"{o.district} district ({o.state})" for o in places})
        shown = where[:MAX_PLACE_OPTIONS]
        listed = shown[0] if len(shown) == 1 else ", ".join(shown[:-1]) + " and " + shown[-1]
        if len(where) > len(shown):
            listed = ", ".join(shown) + f" and other {level}s"
        return f"{f'a {level}' if len(places) == 1 else f'{level}s'} in {listed}"

    def _area_names(self, place: Place, candidates: list[Place]) -> set[str]:
        """Aliased names that point to ``place``'s area (CHG-1257): its state and the districts and blocks in it
        (names of four letters or more, as in ``_reading_note``); for a block whose state another candidate shares,
        its district and the blocks in that district."""
        if place.block and any(c.key != place.key and c.state == place.state for c in candidates):
            area = [b for b in self.assistant.planner.blocks()
                    if b.state == place.state and b.district == place.district]
            names = {place.district, *(b.block for b in area)}
        else:
            names = {place.state, *(n for p in (*self.assistant.places, *self.assistant.planner.blocks())
                                    if p.state == place.state for n in (p.district, p.block))}
        # A state's name points to that state only, although Uttar Pradesh has blocks called Bihar (CHG-1315).
        return ({alias(n) for n in names if n and len(alias(n).replace(" ", "")) >= 4}
                - {alias(s) for s in self._states() if s != place.state})

    def _twin_block(self, district: Place) -> Optional[Place]:
        """The block of ``district`` with the district's own name, if any (406 of 784 districts, 2026-12-23)."""
        wanted = normalize_name(district.district)
        return next((b for b in self._blocks_by_key().values() if b.state == district.state
                     and b.district == district.district and normalize_name(b.block or "") == wanted), None)

    @staticmethod
    def _several_text(raw: str, several: list[str]) -> str:
        """The error for a name that matches several places; a district and its same-named block (CHG-1235) may be
        settled from the conversation, anything else is asked."""
        if any(" (the block, id " in label for label in several):
            return (f"\"{raw}\" is both a district and one of its blocks: {several}. If the user's words or earlier "
                    "results already say which, call again with its id; otherwise ask the user which.")
        return f"\"{raw}\" matches several places: {several[:MAX_PLACE_OPTIONS]}. Ask the user which."

    def _place_payload(self, place: Place) -> dict[str, str]:
        return {"id": place.key, "label": place.label, "level": place.level}

    def _user_grams(self) -> Optional[tuple[set[str], set[str]]]:
        """The user's words as normalised 1-5 word phrases, with and without spaces; None before any message."""
        words = normalize_name(self._user_words()).split()
        if not words:
            return None
        grams = {" ".join(words[i:i + n]) for n in range(1, 6) for i in range(len(words) - n + 1)}
        grams |= {alias(g) for g in grams}
        return grams, {g.replace(" ", "") for g in grams}

    def _named_by_user(self, *names: Optional[str], grams: Optional[tuple[set[str], set[str]]] = None) -> bool:
        """Whether the user's messages contain one of ``names`` (normalised, whole words, alias-aware; CHG-1206).

        With no user message yet (a tool run directly, as in tests) the answer is True: there is nothing to compare.
        """
        grams = grams or self._user_grams()
        if grams is None:
            return True
        spaced, compact = grams
        for name in names:
            wanted = alias(name or "")
            if wanted and (wanted in spaced or wanted.replace(" ", "") in compact):
                return True
        return False

    def _reading_note(self, place: Optional[Place] = None, state: Optional[str] = None) -> Optional[str]:
        """A disclosure when the place used is not a name the user wrote (CHG-1206).

        A state counts as named when the user named it or one of its districts or blocks (names of four letters
        or more): ranking within the state of the user's own district is not a reading of a place (persona run 1
        replay: PD-01 and PD-09 ranked within the states of the districts they gave).
        """
        if place is not None:
            own = place.block if place.block else place.district
            if place.key in self.sites:
                return (f"{place.label} is the block that contains {self.sites[place.key]}, from the coordinates "
                        "you gave; values are for the whole block.")
            if self._named_by_user(own) or place.key in self.confirmed:  # CHG-1286: chosen from the options
                return None
            return (f"{place.label} is not a place named in your messages: it is the assistant's reading of the "
                    "place you meant.")
        if state:
            grams = self._user_grams()
            inside = {n for p in (*self.assistant.places, *self.assistant.planner.blocks()) if p.state == state
                      for n in (p.district, p.block) if n and len(alias(n).replace(" ", "")) >= 4}
            if not self._named_by_user(state, *sorted(inside), grams=grams):
                return f"{state} is not named in your messages: it is the assistant's reading of the place you meant."
        return None

    def _find_places(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        names = arguments.get("names")
        if isinstance(names, str):
            names = [names]
        sites = arguments.get("sites")
        if not (isinstance(names, list) and names) and not (isinstance(sites, list) and sites):
            return self._error("find_places", arguments,
                               "Give names (a list of place names) or sites (name, lat, lon as the user wrote them).")
        names = names if isinstance(names, list) else []
        state = self._state(arguments.get("state"))
        raw_state = str(arguments.get("state") or "").strip()
        if state is None and raw_state.casefold() not in _NO_STATE:
            # CHG-1262: an unknown state was ignored and every state searched (live check 2026-12-26: inkling passed
            # state "Banda", got three Mahuva blocks and asked a question the user's words had answered).
            districts, _ = self._matches(raw_state, None, "district")
            hint = (f"It is the name of a district in {', '.join(sorted({d.state for d in districts}))}: give that "
                    "state, or leave state out." if districts else
                    "Give a state's full published name (for example Uttar Pradesh, not UP), or leave state out.")
            return self._error("find_places", arguments, f"\"{raw_state}\" is not a published state. {hint}")
        level = {"districts": "district", "blocks": "block"}.get(str(arguments.get("level") or ""), arguments.get("level"))
        level = level if level in ("district", "block", "any") else "any"
        results = []
        for name in names[:10]:
            name = str(name)
            if (whole := self._whole_state(name)) is not None:
                results.append({"query": name, "status": "state", "state": whole,
                                "note": "place_profile with this state name gives the whole-state profile; "
                                        "rank_places with it as area ranks its districts."})
                continue
            matches, options = self._matches(name, state, level)
            if matches:
                result = {"query": name, "status": "found" if len(matches) == 1 else "ambiguous",
                          "places": [self._place_payload(p) for p in matches[:MAX_PLACE_OPTIONS]]}
                if len(matches) > 1:
                    self._offer(matches)
                if state:
                    # CHG-1257: the state came from the call; say which other places have the name (P0-03.1).
                    keys = {p.key for p in matches}
                    others = list({o.key: o for p in matches for o in self._namesakes(p) if o.key not in keys}.values())
                    if others:
                        result["also_named"] = [o.label for o in others][:MAX_PLACE_OPTIONS]
                        self._offer([*matches, *others])
                results.append(result)
            elif options:
                results.append({"query": name, "status": "no_exact_match", "options": options})
            else:
                results.append({"query": name, "status": "not_found"})
        payload: dict[str, Any] = {"results": results}
        instructions = []
        if any(r["status"] == "ambiguous" for r in results):
            instructions.append("Ask the user which place they mean; do not choose one yourself.")
        if any(r["status"] in ("ambiguous", "no_exact_match", "not_found") for r in results):
            # CHG-1286 (user, 2026-12-29): code writes the numbered options under the reply and Ask IRT waits.
            instructions.append(
                "Code lists the places to choose from under your reply, numbered: do not list them yourself. Write "
                "one or two sentences: which places you found, and that the user should choose for the others. Run "
                "no data tool in this turn; wait for the user's choice. When the user answers with a number, use that "
                "option's id.")
        if any(r.get("also_named") for r in results):
            instructions.append(
                "also_named: other published places have this name, and this one was found only because your call "
                "gave a state. Unless the user's words already say which place they mean, ask the user which (list "
                "them with their states); do not choose one yourself.")
        pass_on: list[str] = []
        if isinstance(sites, list) and sites:
            site_results, pass_on = self._place_sites(sites)
            results += site_results
            payload["results"] = results
        if any(r["status"] == "no_exact_match" for r in results):
            instructions.append(
                "no_exact_match: no published place has this name, and none of the options is what the user wrote. "
                "Ask the user whether they mean one of the options (give its district and state) or another place.")
        if any(r["status"] in ("no_exact_match", "not_found") for r in results):
            # CHG-1221: was "if you know which published district the place lies in, you may ... use that
            # district"; in persona run 3 that gave West Godavari for Jaggayyapeta (NTR), Maval for Chakan (Khed)
            # and Mumbai Suburban for Mahape (Thane).
            instructions.append(
                "For a town or site that is not a published district or block, do not choose its district yourself: "
                "ask the user which district or block (taluka, tehsil) it is in, or for its latitude and longitude "
                "(then call find_places with sites). You may suggest a district you think contains it, but use it "
                "only after the user confirms.")
        if any(r["status"] == "site_not_placed" for r in results):
            instructions.append("site_not_placed: tell the user the reason; never use a nearby block instead.")
        if instructions:
            payload["instruction"] = " ".join(instructions)
        return ToolOutcome("find_places", arguments, payload, pass_on=pass_on,
                           allowed=[float(x) for x in NUMBER_RE.findall(json.dumps(payload).replace(",", ""))])

    def _place_sites(self, sites: list[Any]) -> tuple[list[dict[str, Any]], list[str]]:
        """Each site's published block by point-in-polygon (``SiteLocator``), and the lines code shows (CHG-1221).

        Coordinates count only when both numbers are written in the user's messages (``numbers_in_words``, as in
        the wave 3 site input); a point outside every block, or with latitude and longitude swapped, is reported
        and never moved to a nearby block. Placed blocks are remembered in ``sites`` so that later tool calls on
        them carry the site note instead of the "assistant's reading" note.
        """
        words = self._user_words()
        results: list[dict[str, Any]] = []
        valid: list[Site] = []
        for raw in sites[:10]:
            raw = raw if isinstance(raw, dict) else {}
            label = str(raw.get("name") or "site").strip() or "site"
            try:
                site = Site(label, float(raw.get("lat")), float(raw.get("lon")))
            except (TypeError, ValueError):
                results.append({"query": label, "status": "site_not_placed",
                                "reason": "give latitude and longitude as decimal numbers"})
                continue
            if words and not numbers_in_words(site, words):
                results.append({"query": label, "status": "site_not_placed",
                                "reason": "these coordinates are not in the user's messages; ask the user for them"})
                continue
            valid.append(site)
        placements = self.assistant.site_locator.locate(valid) if valid else []
        lines: list[str] = []
        for placement in placements:
            site, place = placement.site, placement.place
            if place is None:
                results.append({"query": site.name, "status": "site_not_placed", "lat": site.lat, "lon": site.lon,
                                "reason": placement.reason})
                lines.append(placement.sentence())
                continue
            self.sites[place.key] = site.name
            for part in site_names(site.name, [*self.sites.values(), *(p.site.name for p in placements)]):
                self._call_it(part, [place.key])
            results.append({"query": site.name, "status": "site_placed", "lat": site.lat, "lon": site.lon,
                            "places": [{**self._place_payload(place), "district": place.district,
                                        "state": place.state}]})
            lines.append(placement.sentence())
        if any(p.place is not None for p in placements):
            lines += [*same_block_notes(placements), BLOCK_NOTE]
        return results, lines

    def _asked_periods(self) -> set[str]:
        """The future periods the user's latest message names ("2030s aur 2040s", "by 2050"; CHG-1225)."""
        latest = next((m["content"] for m in reversed(self.messages) if m["role"] == "user"
                       and not str(m["content"]).startswith("(Automatic check")), "")
        return named_periods(str(latest), FUTURE_PERIODS, date.today().year) & set(FUTURE_PERIODS)

    def _user_words(self) -> str:
        """Everything the user has typed in this conversation (automatic check messages excluded)."""
        return " ".join(m["content"] for m in self.messages if m["role"] == "user"
                        and not str(m["content"]).startswith("(Automatic check"))

    def _selection_slots(self, arguments: dict[str, Any], named: Callable[[str], set[str]] = named_scenarios
                         ) -> tuple[dict[str, str], tuple[str, ...], list[str], list[str]]:
        """Validated scenario and period, the slots the user stated, the fields the model chose, and errors.

        CHG-1189 d: a scenario or period counts as the user's only when the user's own words in this conversation
        name it (the literal readers ``named_scenarios`` and ``named_periods``: codes, years, decades). Anything else
        the model passed is its reading and is disclosed as such ("worst case" read as SSP5-8.5); before this, a
        value the model chose unasked was labelled the user's and the standard-choice disclosure disappeared. ``named``
        also takes "worst case" and "high emissions" as naming SSP5-8.5; write-ups pass the stricter ``written_scenarios``
        (CHG-1327).
        """
        spec: dict[str, str] = {}
        slots: list[str] = []
        chosen: list[str] = []
        errors: list[str] = []
        words = self._user_words()
        raw_scenario = arguments.get("scenario")
        if raw_scenario not in (None, ""):
            scenario = normalise_scenario(raw_scenario)
            if scenario is None:
                errors.append(_SCENARIO_HELP)
            else:
                spec["scenario"] = scenario
                (slots.append("scenario") if scenario in named(words) else chosen.append("scenario"))
        raw_period = arguments.get("period")
        if raw_period not in (None, ""):
            period = normalise_period(raw_period)
            if period == BASELINE_PERIOD:
                errors.append("Leave period out: 1990-2010 is the reference period, which the profile always shows "
                              "beside the future value; rankings here are of future periods. " + _PERIOD_HELP)
            elif period not in FUTURE_PERIODS:
                errors.append(_PERIOD_HELP)
            else:
                spec["period"] = period
                published = (*FUTURE_PERIODS, BASELINE_PERIOD)
                (slots.append("horizon") if period in named_periods(words, published, date.today().year)
                 else chosen.append("period"))
        raw_statistic = arguments.get("statistic")
        if raw_statistic not in (None, ""):
            statistic = str(raw_statistic).strip().lower()
            if statistic not in ("mean", "median"):
                errors.append("statistic must be mean or median; leave it out unless the user asked for one.")
            else:
                # CHG-1275: the user's choice only when their own words name it; otherwise the model's reading.
                spec["statistic"] = statistic
                (slots.append("statistic") if statistic_named(statistic, words) else chosen.append("statistic"))
        return spec, tuple(slots), chosen, errors

    @staticmethod
    def _origins(spec: dict[str, str], slots: Iterable[str], chosen: Iterable[str]) -> dict[str, Choice]:
        """Each selection of ``_selection_slots`` with its origin: the user's words, the model's reading or IRT's
        standard choice."""
        return {name: Choice(spec.get(name, DEFAULTS[name]), MODEL if name in chosen else USER if slot in slots else DEFAULT)
                for name, slot in (("scenario", "scenario"), ("period", "horizon"), ("statistic", "statistic"))}

    def _time_words(self, arguments: dict[str, Any]) -> Optional[str]:
        """The user's own time words passed as ``time_words``, when they are in the user's messages (CHG-1209)."""
        quote = arguments.get("time_words")
        if not isinstance(quote, str) or not quote.strip():
            return None
        return quote.strip() if quote_in(quote, self._user_words()) else None

    def _apply_time_words(self, plan: Any, arguments: dict[str, Any]) -> Optional[str]:
        """Attach the user's time words to a period the user did not state literally; a note for years past 2080.

        The model says which words are about time; code checks only that they are the user's words, and reads years
        inside that quote alone (CHG-1209). A quote not found in the user's messages is ignored.
        """
        quote = self._time_words(arguments)
        if quote is None:
            return None
        choice = plan.origins.get("period")
        if choice is not None and choice.origin != USER:
            plan.origins["period"] = Choice(choice.value, choice.origin, choice.inherited, quote)
        latest = FUTURE_PERIODS[-1]
        years = [int(y) for y in re.findall(r"(?<![0-9])([0-9]{4})(?![0-9])", quote)]
        if any(y > int(latest[-4:]) for y in years):
            return f"IRT's latest published period is {latest}; values for later years are not published."
        return None

    def _run_plan(self, name: str, arguments: dict[str, Any], spec: dict[str, Any], slots: tuple[str, ...],
                  question: str, *, chosen: tuple[str, ...] = (), limit: Optional[int] = None,
                  place_note: Any = None, plan_fields: Optional[dict[str, Any]] = None) -> ToolOutcome:
        """Check a spec with ``plan_from_spec``, run it with ``_execute`` and package the result."""
        assistant = self.assistant
        plan, errors = assistant.plan_from_spec(spec, slots, extra_tasks=frozenset({"screen", "spatial_agreement"}))
        if plan is None:
            return self._error(name, arguments, "; ".join(errors))
        for field_name in chosen:  # CHG-1189 d: the model's own choice is disclosed as its reading
            plan.origins[field_name] = Choice(getattr(plan, field_name), MODEL)
        if limit is not None:
            plan.limit = limit
        for field_name, value in (plan_fields or {}).items():  # CHG-1229/1230: tool arguments plan_from_spec has no slot for
            setattr(plan, field_name, value)
        result = assistant._execute(plan)
        return self._package(name, arguments, plan, result, question, place_note=place_note)

    def _package(self, name: str, arguments: dict[str, Any], plan: Any, result: Any, question: str, *,
                 place_note: Any = None) -> ToolOutcome:
        """The model's view of a computed result, with its facts, free numbers and code-written disclosures."""
        assistant = self.assistant
        plan.analysis_method = result.method
        finding = str(result.facts.get("key_finding") or (assistant._rank_finding(plan, result)
                                                          if plan.task == "rank" else assistant._code_summary(result)))
        time_note = self._apply_time_words(plan, arguments)
        place_lines = [place_note] if isinstance(place_note, str) else [n for n in (place_note or []) if n]
        pass_on = (place_lines + assistant._lead(question, plan, about_call=True)
                   + ([time_note] if time_note else []) + self._direction_lines(plan, result))
        if plan.statistic == "mean" and any(excluded_models(slug) for slug in self._measures_used(plan, result)):
            pass_on.append(DASHBOARD_MEAN_NOTE)
        shown = screen_view(plan, result) if plan.task == "screen" else None  # CHG-1313
        if shown is not None and shown.counts:
            finding = shown.finding
            pass_on.append(shown.disclosure)
        if plan.task != "profile":
            # CHG-1233: a measure's reviewed limit (the drought card: no dry breaks within the monsoon) goes with
            # every result that uses it, not only profiles (r4a and r4c PD-12 were given the annual longest dry
            # spell for a July-August gap through change_over_time).
            pass_on += self._limit_lines(plan.metrics or [])
        for place in getattr(plan, "places", None) or []:
            if place.key in self._bare_twins and (twin := self._twin_block(place)) is not None:
                # CHG-1235: a bare name read as the district (no block results yet) says so, with the block's id.
                self._bare_twins.discard(place.key)
                pass_on.append(f"{place.district} is also the name of a block in {place.district} district; these "
                               f"values are for the district. For the block use id {twin.key}.")
        pass_on += self._namesake_lines(getattr(plan, "places", None) or [])
        notes = assistant._disclosures(plan, result, question)
        if result.rows and getattr(plan, "level", None) in ("district", "block") and plan.level not in self.levels_seen:
            self.levels_seen.append(plan.level)  # CHG-1234
        if result.rows and plan.scenario in FUTURE_SCENARIOS and plan.scenario not in self.scenarios_seen \
                and not (plan.task == "change_over_time" and plan.compare_scenario):
            self.scenarios_seen.append(plan.scenario)  # CHG-1327: change_over_time shows both unless one was asked for
        source = assistant._modeled_source(plan)
        table = ({"title": result.title, "columns": result.columns, "source": source,
                  "rows": shown.table_rows if shown is not None else result.rows} if result.rows else None)
        notes.append(f"Data: {source}.")
        payload: dict[str, Any] = {"finding": finding,
                                   "selection": scenario_words_first(selection_words(plan.scenario, plan.period)),
                                   "scenario_in_words": scenario_words_first(SCENARIO_LABELS.get(plan.scenario,
                                                                                                 plan.scenario)),
                                   **(shown.payload if shown is not None else
                                      {"columns": result.columns, "rows": result.rows}), "pass_on": pass_on,
                                   "notes": [n for n in result.notes],
                                   # CHG-1189 f: how the values were made (statistic, models), so the model can
                                   # answer "is this the median? how many models?" from the result.
                                   "method": result.method,
                                   "statistic": getattr(plan, "computed_statistic", None) or plan.statistic}
        sums = self._add_sums(plan, result, payload)
        if result.facts.get("fingerprint_sentences"):
            payload["hazard_by_hazard"] = result.facts["fingerprint_sentences"]
        related = self._related_measures(plan) if plan.task != "profile" else []
        if related:
            payload["related_measures"] = related
            payload["related_rule"] = RELATED_RULE
        if plan.task == "profile":
            payload["units_note"] = "reference = 1990-2010; future = the selection; change = future minus reference"
        facts = self._facts(plan, result, [*shown.rows, *shown.misses] if shown is not None else result.rows)
        fact_values = [(f.value, 0.0051 if unit_key(self.measure_units.get(f.measure or "", "")) == "ratio" else 0.051)
                       for f in facts]  # without the sums: a count equal to one stays free
        facts += sums
        if plan.task == "rank" and result.rows and plan.metric is not None:
            # CHG-1223 (B5): the shortlist written by code, in rank order with every place tied at the cut, so a
            # "top five" cannot drift from the result (run 2 PD-04 omitted a higher block; r3b PD-04 put 83.6 after
            # 83.5).
            field = "block" if plan.level == "block" else "district"
            units = _units(plan.metric)
            payload["shortlist"] = "; ".join(f"{row['rank']}. {row[field]} ({row['value']:g} {units})"
                                             for row in result.rows)
            payload["shortlist_rule"] = ("When you list these places, keep this order and list every place tied "
                                         "at the cut; a 'top N' must be the first N here.")
            # CHG-1357: how many listed places share a value, so the model need not count them (run 10 PD-04: "21 more
            # blocks sit at 0.9" where the table listed 25). The counts are counts, free as in other code-written text.
            shared = [(value, n) for value, n in Counter(row["value"] for row in result.rows).items() if n >= 2]
            if shared:
                payload["ties"] = "; ".join(f"{n} {plan.level}s share {value:g} {units}" for value, n in shared)
                tie_counts = [float(n) for _, n in shared]
            else:
                tie_counts = []
        else:
            tie_counts = []

        names = [e.name for e in self.catalogue.values()] + [e.label for e in self.catalogue.values()]

        def numbers(text: Any) -> list[float]:
            return code_numbers(str(text), names)

        def untied(values: list[float]) -> list[float]:
            return [x for x in values if not any(abs(x - v) <= near for v, near in fact_values)]

        # Free numbers (CHG-1190): counts, spreads, model counts and code-written text. A number of the finding that
        # is a row value stays tied to its row; CHG-1212: so does one in the notes, lines to pass on and profile
        # sentences (r2a PD-01: "7 more district(s) tie with the last place at 0.7 events" made 0.7 free, and it was
        # written for four plants in other states).
        allowed = (_numeric_leaves(result.coverage) + _numeric_leaves(result.facts) + [float(plan.limit)] + tie_counts
                   + ([float(n) for n in shown.counts.values()] + numbers(shown.payload["listed"])
                      if shown is not None else [])
                   + untied(numbers(finding))
                   # CHG-1320: with the notes beside a profile's rows (the sea-level "rise from the 1995-2014 average").
                   + untied([x for text in (*pass_on, *notes, *payload.get("hazard_by_hazard", []),
                                            *(row.get("note") for row in result.rows if plan.task == "profile"))
                             for x in numbers(text or "")])
                   + [float(x) for m in plan.metrics for x in NUMBER_RE.findall(m.label.replace(",", ""))
                      if not any(float(x) == v for v in self.anchors[m.slug].label_values())]  # "R99p" -> 99
                   # Card numbers (the sea-level 1995-2014 reference), but not the measure's own thresholds.
                   + [x for m in plan.metrics if m.slug in CARDS_BY_SLUG for x in numbers(CARDS_BY_SLUG[m.slug].measures)
                      if x not in self.anchors[m.slug].label_values()])
        return ToolOutcome(name, arguments, payload, allowed=allowed, facts=facts, finding=finding, pass_on=pass_on,
                           notes=notes, table=table, result=result, plan=plan)

    def _add_sums(self, plan: Any, result: Any, payload: dict[str, Any]) -> list[Fact]:
        """Add to a profile or comparison payload the sums users ask for, and return their facts (CHG-1333, review B48:
        in 36 recorded turns the model worked them out itself and the number check refused them).

        Each row with a 1990-2010 value gets its % change and multiple, as ``change_over_time`` gives them (CHG-1267); a
        comparison gets ``differences``, how far each place is below the highest. For the model only: the table the user sees
        keeps its columns. Everything is computed from the rounded values shown.
        """
        if plan.task not in ("profile", "compare_places"):
            return []
        facts: list[Fact] = []
        with_reference = plan.task == "compare_places" and bool(getattr(plan, "with_reference", False))
        if plan.task == "profile" or with_reference:
            reference, future = (BASELINE_PERIOD, plan.period) if with_reference else ("reference", "future")
            by_label = {p.label: self._place_names(p) for p in plan.places}
            whole = self._place_names(plan.places[0]) if plan.places else frozenset({str(plan.state).casefold()})
            rows = []
            for row in result.rows:
                slug = self._slug_by_name.get(row.get("indicator" if with_reference else "metric"))
                sums = relative_change(row.get(future), row.get(reference), self.measure_units.get(slug, ""))
                names = by_label.get(row.get("place"), frozenset()) if with_reference else whole
                facts += [Fact(v, slug, names, label, plan.period) for label, v in sums.items()]
                rows.append({**row, **sums})
            if facts:
                payload |= {"columns": [*result.columns, "% change", TIMES_REFERENCE], "rows": rows}
        if plan.task == "compare_places":
            differences: dict[str, Any] = {}
            for metric in plan.metrics:
                own = [row for row in result.rows if row.get("indicator") == metric.name]
                # Both periods where both are shown: with the future one alone, Qwen gave its multiple for 1990-2010 (live).
                for period in ((BASELINE_PERIOD, plan.period) if with_reference else (plan.period,)):
                    values = {p: next((row.get(period if with_reference else p.label) for row in own
                                       if not with_reference or row.get("place") == p.label), None) for p in plan.places}
                    gaps, found = self._differences(metric.slug, {p: v for p, v in values.items() if v is not None},
                                                    None if metric.is_snapshot else period)
                    facts += found
                    if gaps:
                        differences.setdefault(metric.name, {})["present day" if metric.is_snapshot else period] = gaps
            if differences:
                payload |= {"differences": differences, "differences_note": DIFFERENCES_NOTE}
        return facts

    def _differences(self, slug: str, values: dict[Place, float], period: Optional[str]) -> tuple[dict[str, Any], list[Fact]]:
        """How far each place is below the highest value, and the facts of these numbers; empty when all are equal."""
        highest = max(values.values(), default=None)
        top = [p for p, v in values.items() if v == highest]
        others: dict[str, dict[str, float]] = {}
        facts: list[Fact] = []
        for place, value in values.items():
            if value == highest:
                continue
            sums = {"difference": round(highest - value, ops.decimals(self.measure_units.get(slug, "")))}
            if unit_key(self.measure_units.get(slug, "")) in RELATIVE_UNITS and value >= MIN_BASE:
                sums["times"] = round(highest / value, 1)
            others[place.label] = sums
            names = frozenset().union(self._place_names(place), *(self._place_names(p) for p in top))
            facts += [Fact(v, slug, names, "times another place" if label == "times" else label, period)
                      for label, v in sums.items()]
        return ({"highest": [p.label for p in top], "others": others} if others else {}), facts

    @staticmethod
    def _place_names(place: Place) -> frozenset[str]:
        """The names a reply may tie a number of this place to."""
        return frozenset(n.casefold() for n in (place.district, place.block) if n)

    def _facts(self, plan: Any, result: Any, rows: list[dict[str, Any]]) -> list[Fact]:
        """Every number of a ranked or profile row, with its measure, places and period (CHG-1190, CHG-1219).

        ``rows``: the rows the model was sent; for a large screen fewer than ``result.rows`` (CHG-1313).
        """
        facts: list[Fact] = []
        # CHG-1219: the published period each value is for (a snapshot has none).
        period = plan.period if plan.period in (*FUTURE_PERIODS, BASELINE_PERIOD) else None
        if plan.task == "profile" and (plan.places or plan.state):
            place = plan.places[0] if plan.places else None
            names = (frozenset(n.casefold() for n in (place.district, place.block) if n) if place
                     else frozenset({str(plan.state).casefold()}))
            for row in result.rows:
                slug = self._slug_by_name.get(row.get("metric"))
                for column in ("reference", "future", "change"):
                    if isinstance(row.get(column), (int, float)) and not isinstance(row.get(column), bool):
                        facts.append(Fact(float(row[column]), slug, names, column,
                                          BASELINE_PERIOD if column == "reference" else period))
        elif plan.task == "change_over_time" and plan.places:
            # CHG-1215: every cell (value, change, model counts) belongs to the place and the measure.
            place = plan.places[0]
            names = frozenset(n.casefold() for n in (place.district, place.block) if n)
            slug = plan.metrics[0].slug
            for row in result.rows:
                row_period = str(row.get("period") or "").replace(" (reference)", "") or None
                for column, value in row.items():
                    if column == "period" or value is None or isinstance(value, bool):
                        continue
                    values = ([float(value)] if isinstance(value, (int, float))
                              else [float(x) for x in re.findall(r"-?\d+(?:\.\d+)?", str(value))])
                    facts += [Fact(v, slug, names, column, row_period) for v in values]
            facts += [Fact(float(y), slug, names, "crossing year") for y in result.facts.get("crossing_years", [])]
            # The user's threshold and the 10-90% range of crossing models are written with units in the code
            # finding ("reach ≥200 days", "10-90% of these models"), so they are values of this result too.
            if result.facts.get("threshold") is not None:
                facts += [Fact(float(result.facts["threshold"]), slug, names, "threshold"),
                          # Percent bounds of a model range, not values of the measure (no unit check, CHG-1219).
                          Fact(10.0, None, names, "crossing range"), Fact(90.0, None, names, "crossing range")]
        elif plan.task == "compare_places" and plan.places and getattr(plan, "with_reference", False):
            # CHG-1229: one row per measure and place; the reference column is 1990-2010, the others the selection.
            by_label = {p.label: frozenset(n.casefold() for n in (p.district, p.block) if n) for p in plan.places}
            for row in result.rows:
                slug = self._slug_by_name.get(row.get("indicator"))
                names = by_label.get(row.get("place"), frozenset())
                for column in (BASELINE_PERIOD, plan.period, "change"):
                    value = row.get(column)
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        facts.append(Fact(float(value), slug, names, column,
                                          BASELINE_PERIOD if column == BASELINE_PERIOD else period))
        elif plan.task == "compare_places" and plan.places:
            # CHG-1214: each cell is the value of its row's measure for its column's place; paired differences and
            # model counts (two places) belong to both places.
            columns = {p.label: frozenset(n.casefold() for n in (p.district, p.block) if n) for p in plan.places}
            both = frozenset().union(*columns.values())
            for row in result.rows:
                slug = self._slug_by_name.get(row.get("indicator"))
                for column, value in row.items():
                    if column in ("indicator", "units") or value is None or isinstance(value, bool):
                        continue
                    names = columns.get(column, both)
                    values = ([float(value)] if isinstance(value, (int, float))
                              else [float(x) for x in re.findall(r"-?\d+(?:\.\d+)?", str(value))])
                    facts += [Fact(v, slug, names, column, period) for v in values]
        elif plan.task in ("screen", "spatial_agreement"):
            # CHG-1223: each cell is a value of its column's measure for its row's place; counts and shares of
            # models belong to no measure.
            for row in rows:
                names = frozenset(str(row[k]).casefold() for k in ("district", "block") if row.get(k))
                for column, value in row.items():
                    if not isinstance(value, (int, float)) or isinstance(value, bool):
                        continue
                    slug = next((m.slug for m in plan.metrics if column.startswith(m.name)), None)
                    if plan.task == "spatial_agreement" and "change" in column:
                        slug = plan.metrics[0].slug
                    facts.append(Fact(float(value), slug, names, column, period))
            if plan.task == "screen":
                # CHG-1313: the user's cutoffs, written with units ("at least 90 days"), as a threshold is (CHG-1215).
                # They passed only because one of 784 rows happened to hold the same number.
                facts += [Fact(condition.value, metric.slug, frozenset(), "cutoff")
                          for metric, condition in plan.conditions]
        elif plan.task == "rank" and plan.metric is not None:
            for row in result.rows:
                names = frozenset(str(row[k]).casefold() for k in ("district", "block") if row.get(k))
                for column, value in row.items():
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        facts.append(Fact(float(value), plan.metric.slug, names, column, period))
            # CHG-1193: the code-computed spreads ("within 1.7 days of each other", "the models disagree by about
            # 29 days") are values of the measure, for no one place; written with a unit they must match.
            for key in ("block_spread", "typical_model_range"):
                value = result.facts.get(key)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    facts.append(Fact(float(value), plan.metric.slug, frozenset(), key, period))
        return facts

    def _state_profile(self, state: str, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """The headline profile of a whole state: the average of its district values, weighted by area (CHG-1192).

        The district values are those Ask IRT shows (``BundleReader.state_average``), so a state never rests on the
        climate models its districts leave out (CHG-1328, review B2: West Bengal was 128.0 hot days, its districts
        average 118.8). A measure published for only some districts (sea level) says how many.
        """
        spec, slots, chosen, errors = self._selection_slots(arguments)
        if errors:
            return self._error("place_profile", arguments, "; ".join(errors))
        scenario, period = spec.get("scenario", DEFAULTS["scenario"]), spec.get("period", DEFAULTS["period"])
        statistic = spec.get("statistic", DEFAULTS["statistic"])
        plan = Plan("analysis", task="profile", metrics=[], places=[], state=state, level="district",
                    scenario=scenario, period=period, statistic=statistic, origins=self._origins(spec, slots, chosen))
        baseline = (DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"])
        total = sum(1 for p in self.assistant.places if p.state == state)
        rows: dict[str, Optional[pd.Series]] = {}
        headlines: list[tuple[str, Any]] = []
        partial: list[str] = []
        for hazard, slugs in PROFILE_HEADLINES:
            for slug in slugs:
                entry = self.catalogue.get(slug)
                if entry is None:
                    continue
                headlines.append((hazard, entry))
                if state not in entry.master_selections:  # nothing published for this state
                    rows[slug] = None
                    continue
                columns = ([entry.column(*SNAPSHOT, "mean")] if entry.is_snapshot else
                           [entry.column(*baseline, statistic), entry.column(scenario, period, statistic)])
                rows[slug], count = self.assistant.reader.state_average(slug, state, columns)
                if 0 < count < total:
                    partial.append(f"{hazard}: average of the {count} of {total} districts with a value.")
        result = ops.headline_profile(rows, headlines, scenario=scenario, period=period, statistic=statistic,
                                      baseline=baseline,
                                      place_label=f"{state} (whole state)", row_notes=PROFILE_ROW_NOTES,
                                      blank_notes=PROFILE_BLANK_NOTES, future_only_notes=FUTURE_ONLY_NOTES)
        result.notes = ([f"Whole-state values are the average of the values of {state}'s {total} districts, weighted "
                         "by area."] + partial + result.notes)
        result.method += " State values: area-weighted mean of the district values."
        return self._package("place_profile", arguments, plan, result, question,
                             place_note=[self._reading_note(state=state), *self._state_namesake_lines(state)])

    def _state_namesake_lines(self, state: str) -> list[str]:
        """A line for each district or block with the state's own name (Bihar, a block in Uttar Pradesh), once in a
        conversation, as for a district and its block (CHG-1235)."""
        same = [p for p in (*self._named("district", state), *self._named("block", state))
                if p.key not in self.namesakes_noted]
        self.namesakes_noted |= {p.key for p in same}
        return [f"{state} is also the name of {self._places_text(p.level, [p])}; these values are for the whole state. "
                f"For the {p.level} use id {p.key}." for p in same]

    @staticmethod
    def _spec_place(place: Place) -> dict[str, Any]:
        return {"state": place.state, "district": place.district, "block": place.block}

    def _place_profile(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        raw = str(arguments.get("place") or "").strip()
        state = self._whole_state(raw)
        if state is not None:
            # CHG-1192: a state name is the whole state, and since CHG-1329 also when a place elsewhere has the name, which
            # a line then says. Asking first left no call that shows Bihar, a block in Uttar Pradesh too, as a state.
            return self._state_profile(state, arguments, question)
        place, several, options = self._place(arguments.get("place", ""))
        if place is None:
            if several:
                message = self._several_text(raw, several)
            elif options:
                message = (f"No published place is named \"{raw}\". Options: {self._options_text(options)}. Ask the "
                           "user whether they mean one of these (give its district and state) or another place; do "
                           "not choose one yourself.")
            else:
                message = f"No published place matches \"{raw}\"; use find_places."
            return self._error("place_profile", arguments, message)
        note = self._reading_note(place)
        spec, slots, chosen, errors = self._selection_slots(arguments)
        if errors:
            return self._error("place_profile", arguments, "; ".join(errors))
        spec.update(task="profile", places=[self._spec_place(place)], level=place.level)
        return self._run_plan("place_profile", arguments, spec, slots, question, chosen=tuple(chosen),
                              place_note=note)

    def _measures_used(self, plan: Any, result: Any) -> list[str]:
        """The measures of a result: those of the plan and those its rows name."""
        slugs = [m.slug for m in plan.metrics]
        for row in result.rows or []:
            slugs += [self._slug_by_name[name] for name in (row.get("metric"), row.get("indicator"))
                      if name in self._slug_by_name]
        return [slug for slug in dict.fromkeys(slugs) if slug in self.catalogue]

    def _direction_lines(self, plan: Any, result: Any) -> list[str]:
        """A line for each measure in a result where a lower value means more of the hazard (CHG-1217)."""
        return [f"For {self.catalogue[slug].name}, a lower value means more of the hazard."
                for slug in self._measures_used(plan, result) if not self.catalogue[slug].higher_is_worse]

    @staticmethod
    def _limit_lines(metrics: Iterable[Any]) -> list[str]:
        """The reviewed limit of each measure that has one (``PROFILE_ROW_NOTES``, CHG-1233)."""
        limited = {m.slug: m.name for m in metrics if getattr(m, "slug", None) in PROFILE_ROW_NOTES}
        return [f"{label}: {PROFILE_ROW_NOTES[slug]}" for slug, label in limited.items()]

    def _families(self) -> list[str]:
        """The hazard families of the permitted measures, in catalogue order."""
        return list(dict.fromkeys(CARDS_BY_SLUG[s].family for s in self.catalogue if s in CARDS_BY_SLUG))

    def _unknown_measure(self, measure: Any) -> str:
        """An unknown measure id with the closest ids, by id or name (CHG-1227: the ids are no longer enums)."""
        import difflib
        wanted = str(measure or "")
        by_name = {entry.name.lower(): slug for slug, entry in self.catalogue.items()}
        close = (difflib.get_close_matches(wanted, list(self.catalogue), n=3, cutoff=0.5)
                 + [by_name[n] for n in difflib.get_close_matches(wanted.lower(), list(by_name), n=3, cutoff=0.5)])
        close = list(dict.fromkeys(close))[:3]
        return (f"Unknown measure {wanted!r}: use an id from the measure list"
                + (f"; closest: {', '.join(close)}." if close else "; list_measures describes them."))

    def _explain_term(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """One reviewed record about IRT or its method (phase 1 B4, CHG-1222; ``about.RECORDS``).

        The text was approved by the user on 2026-12-23; the model words its reply from it. Its numbers (counts,
        years, 0.25°, 0.5 m/s, 200 mm) are free numbers, as code-written text is; the citation of the Technical
        Guidance Note is shown under the reply.
        """
        term = str(arguments.get("term") or "").strip()
        record = RECORDS.get(term)
        if record is None:
            return self._error("explain_term", arguments,
                               "Unknown term; use one of: " + "; ".join(f"{k} ({r.label})" for k, r in RECORDS.items()))
        cite = record.citation()
        payload: dict[str, Any] = {"term": term, "label": record.label, "text": record.text,
                                   "instruction": "Give this text as written. You may leave sentences out, but do "
                                                  "not regroup, count or summarise its items, and do not add facts, "
                                                  "numbers or reasons it does not give."}
        if cite:
            payload["citation"] = cite
        if record.sections and not record.source:
            # CHG-1271: live probe 2026-12-27 (M3): "how do you calculate SPI?" stopped at the one-sentence record.
            payload["more_detail"] = "read_guidance, section " + " or ".join(record.sections)
        numbers = NUMBER_RE.findall(f"{record.text} {cite}".replace(",", ""))
        quoted = [(float(n.replace(",", "")), unit)
                  for _, n, unit in value_claims(normalise(record.text), unit_pattern(self.value_units))]
        return ToolOutcome("explain_term", arguments, payload, allowed=[abs(float(x)) for x in numbers],
                           pass_on=[f"Source: {cite}"] if cite else [], quoted=quoted)

    def _read_guidance(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """One section of the Technical Guidance Note, as written (CHG-1271; ``guidance``).

        For detail beyond the short reviewed records: how a measure is calculated, why a method was chosen. The text
        is the snapshot of the live note the citation names; its numbers are free numbers, as code-written text is.
        Without a section the contents come back, so the model can choose one.
        """
        name = "read_guidance"
        found = guidance.sections()
        if not found:
            return self._error(name, arguments, "The Technical Guidance Note is not available here; use explain_term.")
        section_id = str(arguments.get("section") or "").strip().lstrip("§")
        if not section_id:
            return ToolOutcome(name, arguments, {"contents": guidance.contents(),
                                                 "instruction": "Call read_guidance with the section that answers "
                                                                "the question."})
        section = found.get(section_id)
        if section is None:
            return self._error(name, arguments, "Unknown section; use one of: " + "; ".join(
                f"{s.id} {s.title}" for s in found.values()))
        text = guidance.section_text(section)
        cite = f"IRT's Technical Guidance Note, {_section_mark(section.id)} ({TGN_URL})"
        payload = {"section": section.id, "title": section.title, "text": text, "citation": cite,
                   "instruction": "Answer the user's question from this text only, in plain words. Keep formulas, "
                                  "thresholds and periods as written; do not add facts, numbers or reasons it does "
                                  "not give. If it does not answer the question, say so."}
        note = guidance.SECTION_NOTES.get(section.id)
        if note:
            # CHG-1274: what Ask IRT itself shows, where the section describes the web app's default.
            payload["ask_irt_note"] = note
            payload["instruction"] += " ask_irt_note says what Ask IRT's own values are; follow it over the section."
        numbers = NUMBER_RE.findall(f"{text} {cite}".replace(",", ""))
        quoted = [(float(n.replace(",", "")), unit)
                  for _, n, unit in value_claims(normalise(text), unit_pattern(self.value_units))]
        return ToolOutcome(name, arguments, payload, allowed=[abs(float(x)) for x in numbers],
                           pass_on=[f"Source: {cite}", *([note] if note else [])], quoted=quoted)

    def _list_measures(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """The measure cards for a family or for ids (CHG-1216, phase 1 B3).

        The cards are draft wording awaiting scientific review (``metric_cards``), so code says so under any reply
        that used them. Numbers in the cards are free, except each measure's own thresholds, which stay tied to the
        measure's name (as for card numbers in ``_package``).
        """
        family = arguments.get("family")
        ids = arguments.get("ids") or []
        ids = [ids] if isinstance(ids, str) else ids
        families = self._families()
        if family not in (None, "") and family not in families:
            return self._error("list_measures", arguments, f"family must be one of {families}.")
        unknown = [i for i in ids if i not in self.catalogue]
        if unknown:
            return self._error("list_measures", arguments, " ".join(self._unknown_measure(u) for u in unknown))
        if not family and not ids:
            counts = {f: sum(1 for s in self.catalogue if s in CARDS_BY_SLUG and CARDS_BY_SLUG[s].family == f)
                      for f in families}
            payload = {"families": counts, "instruction": "Call list_measures with a family to read its measures."}
            return ToolOutcome("list_measures", arguments, payload)
        slugs = [s for s in self.catalogue if s in CARDS_BY_SLUG
                 and (s in ids or (family and CARDS_BY_SLUG[s].family == family))]
        measures, allowed = [], []
        for slug in slugs:
            card, entry = CARDS_BY_SLUG[slug], self.catalogue[slug]
            item = {"id": slug, "name": entry.name, "units": _units(entry), "family": card.family,
                    "measures": card.measures, "use_for": list(card.use_for), "not_for": card.not_for,
                    "related": [{"id": r, "name": self.catalogue[r].name, "difference": d} for r, d in card.related
                                if r in self.catalogue]}
            if card.notes:
                item["notes"] = card.notes
            if note_sections(slug):
                item["note_sections"] = list(note_sections(slug))  # CHG-1271: for read_guidance
            if not entry.higher_is_worse:
                item["direction"] = "lower = more hazard"
            if entry.is_snapshot:
                item["published_as"] = "present-day snapshot only (no future periods)"
            elif slug == "relative_sea_level_change_mm":
                item["published_as"] = "future periods only (no 1990-2010 value)"
            measures.append(item)
            text = " ".join([card.measures, card.not_for, card.notes, *card.use_for])
            names = [e.name for e in self.catalogue.values()]
            allowed += [x for x in code_numbers(text, names) if x not in self.anchors[slug].label_values()]
        payload = {"measures": measures,
                   "instruction": "Use these to choose measures for the user's question. Describe a measure in this "
                                  "wording only; the descriptions are drafts awaiting scientific review. For what a "
                                  "measure means beyond them (for health, work or crops), read its note_sections "
                                  "with read_guidance; never explain from memory."}
        return ToolOutcome("list_measures", arguments, payload, allowed=allowed,
                           pass_on=["Measure descriptions are IRT's draft wording, awaiting scientific review."])

    def _change_over_time(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """One measure for one place across every published period and scenario (CHG-1215, phase 1 B2).

        The values are the published master values (median of the models, or the mean where only the mean is
        published). For districts with per-model yearly values, model agreement per period and, with a threshold
        the user stated, the per-model crossing years (``ops.threshold_crossing``, user ruling 2026-11-29).
        """
        name = "change_over_time"
        measure = arguments.get("measure")
        entry = self.catalogue.get(measure)
        if entry is None:
            return self._error(name, arguments, self._unknown_measure(measure))
        if entry.is_snapshot:
            return self._error(name, arguments, f"{entry.name} is a present-day snapshot with no future periods; "
                                                "use place_profile or compare_places.")
        raw = str(arguments.get("place") or "").strip()
        if self._whole_state(raw) is not None:
            return self._error(name, arguments, f"\"{raw}\" is a state: change_over_time takes a district or block.")
        place, several, options = self._place(raw)
        if place is None:
            if several:
                message = self._several_text(raw, several)
            elif options:
                message = (f"No published place is named \"{raw}\". Options: {self._options_text(options)}. Ask the "
                           "user; do not choose one yourself.")
            else:
                message = f"No published place matches \"{raw}\"; use find_places."
            return self._error(name, arguments, message)
        words = self._user_words()
        raw_scenarios = arguments.get("scenarios") or []
        raw_scenarios = [raw_scenarios] if isinstance(raw_scenarios, str) else raw_scenarios
        scenarios = list(dict.fromkeys(normalise_scenario(s) for s in raw_scenarios)) or list(FUTURE_SCENARIOS)
        if None in scenarios:
            return self._error(name, arguments, _SCENARIO_HELP)
        threshold, comparator = arguments.get("threshold"), {"above": ">"}.get(arguments.get("threshold_direction"), "≥")
        if threshold not in (None, ""):
            try:
                threshold = float(threshold)
            except (TypeError, ValueError):
                return self._error(name, arguments, "threshold must be a number.")
            stated = [float(x) for x in NUMBER_RE.findall(words.replace(",", ""))]
            if not any(abs(threshold - x) <= 1e-9 for x in stated):
                return self._error(name, arguments, "Pass a threshold only when the user stated that number; never "
                                                    "choose one yourself. Leave threshold out.")
        else:
            threshold = None
        # CHG-1275: the statistic the user asked for, else IRT's standard choice (median); falls back to the mean where
        # only the mean is published.
        stat_spec, stat_slots, stat_chosen, stat_errors = self._selection_slots({"statistic": arguments.get("statistic")})
        if stat_errors:
            return self._error(name, arguments, "; ".join(stat_errors))
        statistic = stat_spec.get("statistic", DEFAULTS["statistic"])
        stat_origin = USER if "statistic" in stat_slots else MODEL if stat_chosen else DEFAULT
        if not all(entry.supports(s, p, statistic, state=place.state) for s in scenarios for p in FUTURE_PERIODS) \
                and all(entry.supports(s, p, "mean", state=place.state) for s in scenarios for p in FUTURE_PERIODS):
            statistic, stat_origin = "mean", DEFAULT
        frame = self.assistant.reader.master(entry.slug, place.state, level=place.level)
        match = frame[frame[place.key_column] == place.key]
        row = match.iloc[0] if not match.empty else pd.Series(dtype=object)

        def cell(scenario: str, period: str) -> Optional[float]:
            value = pd.to_numeric(pd.Series([row.get(entry.column(scenario, period, statistic))]), errors="coerce").iloc[0]
            return float(value) if pd.notna(value) else None

        values = {(s, p): cell(s, p) for s in scenarios for p in FUTURE_PERIODS}
        reference = cell(DEFAULTS["baseline_scenario"], BASELINE_PERIOD)
        agreement, crossings, extra_notes, crossing_years = None, [], [], []
        ranges: dict[str, tuple[float, float, int]] = {}  # CHG-1276: per-window model range, for the chart only
        if place.level == "district" and entry.has_yearly_models:
            try:
                models = self.assistant.reader.yearly_models(entry.slug, place)
            except (FileNotFoundError, OSError, KeyError, ValueError):
                models = pd.DataFrame()
            if not models.empty:
                agreement = {}
                for s, p in [(DEFAULTS["baseline_scenario"], BASELINE_PERIOD),
                             *[(s, p) for s in scenarios for p in FUTURE_PERIODS]]:
                    window = ops.model_window_range(models, scenario=s, period=p)
                    if window is not None:
                        ranges[f"{s}|{p}"] = window
                for s in scenarios:
                    for p in FUTURE_PERIODS:
                        facts_sp = ops.model_agreement(models, scenario=s, period=p, baseline_period=BASELINE_PERIOD,
                                                       units=_units(entry), metric_label=entry.name,
                                                       place_label=place.label).facts
                        if facts_sp.get("models_total"):
                            agreement[(s, p)] = (facts_sp["models_increase"], facts_sp["models_total"])
                if threshold is not None:
                    for s in scenarios:
                        crossing = ops.threshold_crossing(models, scenario=s, threshold=threshold, units=_units(entry),
                                                          metric_label=entry.name, place_label=place.label,
                                                          comparator=comparator)
                        crossings.append(f"Under {SCENARIO_LABELS.get(s, s)}: {crossing.facts['key_finding']}")
                        extra_notes += crossing.notes
                        crossing_years += [crossing.facts.get(k) for k in ("crossing_year_median", "crossing_year_p10",
                                                                           "crossing_year_p90") if crossing.facts.get(k)]
        elif threshold is not None or place.level != "district":
            extra_notes.append("Model agreement and threshold years are worked out from each model's yearly values, "
                               "published for districts only" + ("" if entry.has_yearly_models else
                                                                 " and not for this measure") + ".")
        result = ops.change_over_time(values, reference, reference_period=BASELINE_PERIOD, periods=list(FUTURE_PERIODS),
                                      scenarios=scenarios, units=_units(entry), metric_label=entry.name,
                                      place_label=place.label, agreement=agreement,
                                      focus_periods=self._asked_periods(),
                                      future_only_note=FUTURE_ONLY_NOTES.get(entry.slug),
                                      relative=unit_key(_units(entry)) in RELATIVE_UNITS)
        if crossings:
            result.facts["key_finding"] += " " + " ".join(crossings)
            result.facts["crossing_years"] = crossing_years
            result.facts["threshold"] = threshold
            result.method += (" Threshold years: per model, a centred 20-year average joined from historical runs to "
                              "the scenario; the first window meeting the threshold; median and 10-90% range.")
        result.notes += extra_notes
        if statistic == "mean" and stat_origin == DEFAULT:
            result.notes.append(f"{entry.name} is published as the mean of the models only, so the mean is used.")
        plan = Plan("analysis", task="change_over_time", metrics=[entry], places=[place], state=place.state,
                    level=place.level, scenario=scenarios[0], period=FUTURE_PERIODS[-1], statistic=statistic,
                    origins={"statistic": Choice(statistic, stat_origin)})
        plan.compare_scenario = scenarios[1] if len(scenarios) > 1 else None
        shown = " and ".join(SCENARIO_LABELS.get(s, s) for s in scenarios)
        # CHG-1231: a future-only measure (sea level) starts at the first future period, not at 1990-2010.
        first = FUTURE_PERIODS[0] if entry.slug in FUTURE_ONLY_NOTES else BASELINE_PERIOD
        scope = (f"Every published period, {first} to {FUTURE_PERIODS[-1]}, under {shown}; each value is the "
                 f"{statistic} of the climate models.")
        lines = [self._reading_note(place), scope]
        if len(scenarios) == 1 and scenarios[0] not in named_scenarios(words):
            lines.append(f"Only {SCENARIO_LABELS[scenarios[0]]} is shown: the assistant's interpretation of your "
                         "question, so check it matches what you meant.")
        outcome = self._package(name, arguments, plan, result, question, place_note=[n for n in lines if n])
        outcome.payload["selection"] = f"every published period, {first} to {FUTURE_PERIODS[-1]}, under {shown}"
        outcome.payload["scenario_in_words"] = shown
        if ranges:
            outcome.chart_data["model_ranges"] = ranges
        return outcome

    def _compare_places(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """Named places side by side on chosen measures (CHG-1214, phase 1 B1).

        Places resolve as in ``place_profile``: ids and exact published names; a spelling match is returned as
        options, never used (CHG-1206). Whole states are not taken here (``place_profile`` gives a state).
        """
        def as_list(value: Any) -> list[str]:
            value = [value] if isinstance(value, str) else value
            return list(dict.fromkeys(str(v).strip() for v in value if str(v).strip())) if isinstance(value, list) else []

        names, measures = as_list(arguments.get("places")), as_list(arguments.get("measures"))
        if not 2 <= len(names) <= MAX_COMPARE_PLACES:
            return self._error("compare_places", arguments,
                               f"Give 2 to {MAX_COMPARE_PLACES} different places; for one place use place_profile, "
                               "for more split them into groups or ask the user which matter most.")
        unknown = [m for m in measures if m not in self.catalogue]
        if unknown or not 1 <= len(measures) <= MAX_COMPARE_MEASURES:
            return self._error("compare_places", arguments,
                               f"Give 1 to {MAX_COMPARE_MEASURES} measure ids from the list"
                               + (f"; unknown: {unknown}" if unknown else "") + ".")
        places, problems = [], []
        for name in names:
            if self._whole_state(name) is not None:
                problems.append(f"\"{name}\" is a state: compare districts or blocks here, or use place_profile "
                                "with the state name for the whole state.")
                continue
            place, several, options = self._place(name)
            if place is not None:
                places.append(place)
            elif several and any(" (the block, id " in label for label in several):
                problems.append(self._several_text(name, several))
            elif several:
                problems.append(f"\"{name}\" matches several places: {several[:MAX_PLACE_OPTIONS]}.")
            elif options:
                problems.append(f"No published place is named \"{name}\". Options: {self._options_text(options)}.")
            else:
                problems.append(f"No published place matches \"{name}\"; use find_places.")
        if problems:
            settled = all(" (the block, id " in p for p in problems)  # CHG-1235: each carries its own instruction
            return self._error("compare_places", arguments, " ".join(problems) + ("" if settled else " Ask the user; "
                                                                                 "do not choose a place yourself."))
        places = list({p.key: p for p in places}.values())
        if len(places) < 2:
            return self._error("compare_places", arguments, "These names are the same place; for one place use "
                                                            "place_profile.")
        spec, slots, chosen, errors = self._selection_slots(arguments)
        if errors:
            return self._error("compare_places", arguments, "; ".join(errors))
        spec.update(task="compare_places", metrics=measures, places=[self._spec_place(p) for p in places],
                    level=places[0].level)
        notes = [self._reading_note(p) for p in places]
        if len({p.level for p in places}) > 1:
            notes.append("These places mix districts and blocks: each value is for the area as published, so a "
                         "block and a district are areas of different size.")
        with_reference = arguments.get("with_reference")
        if with_reference not in (None, True, False):
            return self._error("compare_places", arguments, "with_reference must be true or false.")
        outcome = self._run_plan("compare_places", arguments, spec, slots, question, chosen=tuple(chosen),
                                 place_note=[n for n in notes if n],
                                 plan_fields={"with_reference": bool(with_reference)})
        if outcome.error is None:
            # CHG-1303 (CLI 2026-12-29): with one place's gap in view and no tool result for the other, Qwen wrote
            # that outdoor heat stress "is not published for either district" (Kolkata has all nine heat-stress
            # measures) in 5 of 5 runs; code now says, per compared place, which headline hazards have no value.
            outcome.payload["headline_gaps"] = self._headline_gaps(places)
            outcome.payload["gaps_note"] = GAPS_NOTE
            if "differences" in outcome.payload and len(json.dumps(outcome.payload, ensure_ascii=False,
                                                                   default=str)) > MAX_RESULT_CHARS:
                # CHG-1335: ten places on four measures with 1990-2010 are 18,000 to 21,500 characters, a third of them
                # the differences; without these the result fits, and the values are what was asked for.
                del outcome.payload["differences"]
                outcome.payload["differences_note"] = ("Differences between places are left out, for length: to give one, "
                                                       "compare fewer places or measures.")
                outcome.facts = [f for f in outcome.facts if f.label not in ("difference", "times another place")]
        return outcome

    @staticmethod
    def _turn_places(outcomes: list[ToolOutcome]) -> list[Place]:
        """The published places the turn's successful data results are for, in order, once each (CHG-1303)."""
        places: dict[str, Place] = {}
        for outcome in outcomes:
            if outcome.error is None and outcome.plan is not None:
                for place in getattr(outcome.plan, "places", None) or []:
                    places.setdefault(place.key, place)
        return list(places.values())

    def _group_gap_claims(self, text: str, outcomes: list[ToolOutcome]) -> list[str]:
        """Clauses saying a headline hazard is missing for a group of places ("not published for either district",
        "neither has a published value") although one of the places in play publishes it (CHG-1303).

        The places in play are this turn's, else the latest turn's that used places. Only the clause holding the
        claim is read ("both places show rising heat, though … is not published for Visakhapatanam" makes no group
        claim), and a hazard counts as published where its headline measure has a value (``_headline_gaps``).
        """
        places = self._turn_places([o for o in outcomes if o.error is None])
        if not places and self.last_places:
            known = {**{p.key: p for p in self.assistant.places}, **self._blocks_by_key()}
            places = [known[key] for key in self.last_places if key in known]
        if len(places) < 2:
            return []
        gaps: Optional[dict[str, list[str]]] = None
        problems: list[str] = []
        for sentence in re.split(r"(?<=[.!?])\s+|\n+", text or ""):
            for clause in _CLAUSE.split(sentence):
                if not clause or not (_GROUP_WORDS.search(clause) and _GAP_WORDS.search(clause)):
                    continue
                for hazard, words in _GAP_HAZARDS:
                    if not words.search(clause):
                        continue
                    gaps = gaps if gaps is not None else self._headline_gaps(places)
                    have = [p.label for p in places if p.label in gaps and hazard not in gaps[p.label]]
                    if have:
                        problems.append(f"{hazard} is published for {', '.join(have)}: say which place lacks it; do "
                                        "not say it is missing for either, both or neither place.")
        return list(dict.fromkeys(problems))

    def _headline_gaps(self, places: list[Place]) -> dict[str, list[str]]:
        """The headline hazards (``PROFILE_HEADLINES``) with no published value, per place (CHG-1303).

        Read with the profile's own plan and rows at IRT's standard choices, without ``_package``: no conversation
        state changes (same-name notes, bare-name notes and levels seen stay as the real results left them). A hazard
        counts as published when its headline measure has a 1990-2010 or a future value. ``_profile``, not
        ``_execute``, which also works out a block's hazard bands (CHG-1332, review U3: 58 s of the first
        comparison of five blocks and 6 s of a repeated one, for nothing).
        """
        gaps: dict[str, list[str]] = {}
        for place in places:
            spec = {"task": "profile", "places": [self._spec_place(place)], "level": place.level}
            plan, _ = self.assistant.plan_from_spec(spec, (), extra_tasks=frozenset({"screen", "spatial_agreement"}))
            if plan is None:
                continue
            result = self.assistant._profile(plan)
            have = {row.get("hazard") for row in result.rows or []
                    if any(isinstance(row.get(k), (int, float)) and not isinstance(row.get(k), bool)
                           and row.get(k) == row.get(k) for k in ("reference", "future"))}
            gaps[place.label] = [hazard for hazard, _ in PROFILE_HEADLINES if hazard not in have]
        return gaps

    def _rank_places(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        measure = arguments.get("measure")
        if measure not in self.catalogue:
            return self._error("rank_places", arguments, self._unknown_measure(measure))
        if arguments.get("models_agree") not in (None, True, False):  # CHG-1332: the text "false" counted as true
            return self._error("rank_places", arguments, "models_agree must be true or false.")
        if arguments.get("models_agree") and not self.catalogue[measure].has_yearly_models:
            # CHG-1260: models_agree counts models from their yearly values; for a measure whose published value
            # those values cannot reproduce (CHG-1253, registry rollup), the counts describe another quantity.
            why = (PERIOD_MAX_NOTE if not yearly_models_match_published(measure)
                   else "No model range or model count is given for this measure: no per-model values are published.")
            return self._error("rank_places", arguments, f"models_agree is not available for {measure}. {why} Rank "
                                                         "without models_agree and tell the user that no model count "
                                                         "is given for this measure.")
        level = arguments.get("level") or "district"
        level = {"districts": "district", "blocks": "block"}.get(level, level)
        if level not in ("district", "block"):
            return self._error("rank_places", arguments, "level must be district or block.")
        try:
            limit = int(arguments.get("limit") or self._named_district_count(arguments, level) or 5)
        except (TypeError, ValueError):
            return self._error("rank_places", arguments, "limit must be a whole number.")
        if not 1 <= limit <= MAX_RANK_LIMIT:
            return self._error("rank_places", arguments, f"limit must be from 1 to {MAX_RANK_LIMIT}.")
        spec, slots, chosen, errors = self._selection_slots(arguments)
        if errors:
            return self._error("rank_places", arguments, "; ".join(errors))
        spec.update(task="rank", metrics=[measure], level=level, places=[])
        raw_area = arguments.get("areas") or arguments.get("area")
        if arguments.get("areas") and arguments.get("area"):
            return self._error("rank_places", arguments, "Give area or areas, not both.")
        raw_area = [raw_area] if isinstance(raw_area, str) and arguments.get("areas") else raw_area
        if isinstance(raw_area, list):
            # CHG-1230: several areas the model listed are pooled and ranked by code in one call.
            items = list(dict.fromkeys(str(a).strip() for a in raw_area
                                       if str(a).strip() and str(a).strip().casefold() not in _NO_STATE))
            if len(items) > MAX_RANK_AREAS:
                return self._error("rank_places", arguments, f"Give at most {MAX_RANK_AREAS} areas.")
            if len(items) > 1:
                areas, notes, problems = [], [], []
                for item in items:
                    resolved = self._rank_area(item, level, ranked_itself=True)
                    if isinstance(resolved, str):
                        problems.append(resolved)
                    else:
                        areas.append(resolved[0])
                        notes.append(resolved[1])
                if problems:
                    return self._error("rank_places", arguments, " ".join(problems))
                if arguments.get("models_agree"):
                    return self._error("rank_places", arguments, "models_agree works for one state or all India; "
                                                                 "give one area.")
                notes.append("One ranking over all the listed areas, ordered by code.")
                spec["rank_areas"] = True  # plan_from_spec: a block ranking needs an area (CHG-1230)
                return self._run_plan("rank_places", arguments, spec, slots, question, chosen=tuple(chosen),
                                      limit=limit, place_note=[n for n in notes if n],
                                      plan_fields={"rank_areas": list(dict.fromkeys(areas))})
            raw_area = items[0] if items else ""
        area, note = str(raw_area or "").strip(), None
        if area and area.casefold() not in _NO_STATE:
            state = self._state(area)
            if state is not None:
                spec["state"] = state
                if state.casefold() != area.casefold():
                    note = f"I read \"{area}\" as {state}."
                else:
                    note = self._reading_note(state=state)
            else:
                matches, options = self._area_districts(area)
                if isinstance(matches, str):
                    return self._error("rank_places", arguments, matches)
                if len(matches) != 1:
                    if matches:
                        message = (f"\"{area}\" matches several districts: "
                                   f"{[p.label for p in matches[:MAX_PLACE_OPTIONS]]}. Ask the user.")
                    elif options:
                        message = (f"\"{area}\" is not a published state or district. Options: "
                                   f"{self._options_text(options)}. Ask the user; do not choose one yourself.")
                    else:
                        message = f"\"{area}\" is not a published state or district."
                    return self._error("rank_places", arguments, message)
                note = self._reading_note(matches[0])
                if level != "block":
                    return self._error("rank_places", arguments, f"{matches[0].label} is a district: to rank its "
                                                                 "blocks use level block; to rank named districts against "
                                                                 "each other, give them all in areas.")
                spec["places"] = [self._spec_place(matches[0])]
        elif level == "block":
            return self._error("rank_places", arguments, "A block ranking needs a state or a district as area.")
        if arguments.get("models_agree"):
            # CHG-1223 (B5): spatial agreement is district-only (CHG-1186).
            if level != "district" or spec.get("places"):
                return self._error("rank_places", arguments, "models_agree works for districts in a state or all "
                                                             "India only; leave it out for blocks.")
            spec["task"] = "spatial_agreement"
        return self._run_plan("rank_places", arguments, spec, slots, question, chosen=tuple(chosen), limit=limit,
                              place_note=note)

    def _related_measures(self, plan: Any) -> list[dict[str, str]]:
        """Published measures the cards relate to those a result used, for the model only (CHG-1269).

        From the metric cards' ``related`` pairs (card data, not the user's words): item 12 found the river-flood
        snapshot unmentioned in 4 of 5 PD-11 runs (flood risk answered with rainfall) and g1q PD-03's "heatwave days"
        answered with days at or above 35 °C. Measures the result already used, and unpublished ones, are left out.
        """
        used = [m.slug for m in getattr(plan, "metrics", None) or [] if getattr(m, "slug", None)]
        related: dict[str, str] = {}
        for slug in used:
            card = CARDS_BY_SLUG.get(slug)
            for other, how in (card.related if card else ()):
                if other in self.catalogue and other not in used and other not in related:
                    related[other] = how
        # Another family first (river flooding beside rainfall, heatwaves beside daytime heat): those are the links a
        # model is least likely to think of, and the cap must not cut them.
        families = {CARDS_BY_SLUG[s].family for s in used if s in CARDS_BY_SLUG}
        ordered = sorted(related.items(), key=lambda kv: (CARDS_BY_SLUG[kv[0]].family in families
                                                          if kv[0] in CARDS_BY_SLUG else True))
        return [{"id": other, "name": self.catalogue[other].name, "how_it_differs": how}
                for other, how in ordered[:MAX_RELATED]]

    def _named_district_count(self, arguments: dict[str, Any], level: str) -> Optional[int]:
        """How many districts a district ranking names in ``areas`` when it names nothing else, so that without a limit
        every one of them is listed (CHG-1347, review B43); None otherwise. Only ids and exact published names count."""
        items = arguments.get("areas")
        if level != "district" or not isinstance(items, list) or len(items) < 2:
            return None
        named = [str(a).strip() for a in items if str(a).strip()]
        if any(self._state(a) is not None or len(self._area_districts(a)[0]) != 1 for a in named):
            return None
        return min(len(dict.fromkeys(a.casefold() for a in named)), MAX_RANK_LIMIT)

    def _area_districts(self, area: str) -> tuple[Any, list[dict[str, str]]]:
        """(districts matching a ranking area, options), or (an error, []) for a block id (CHG-1261).

        A published district id is that district: find_places gives ids and the model passes them on, but area was
        matched only as a name, so "uttar pradesh|banda" was refused as "not a published state or district" (persona
        run g1q PD-03, two wasted calls). A block id is not an area.
        """
        key = area.strip().casefold()
        if key in self._district_keys:
            return [self._district_keys[key]], []
        block = self._blocks_by_key().get(key)
        if block is not None:
            return (f"{block.label} is a block, not an area to rank in: give its district ({block.district}) or "
                    f"state ({block.state}) as area."), []
        return self._matches(area, None, "district")

    def _rank_area(self, area: str, level: str, *, ranked_itself: bool = False) -> Any:
        """One area of a pooled ranking (CHG-1230): ((state, district key or None), reading note), or an error.

        A state ranks its districts or blocks; a district ranks its blocks, or at level district is ranked itself with
        the other listed districts (CHG-1347, review B43: 32 recorded calls asked for that and were refused). Names resolve as
        for one area: exact published names, spelling matches returned as options, never used (CHG-1206).
        """
        state = self._state(area)
        if state is not None:
            note = (f"I read \"{area}\" as {state}." if state.casefold() != area.casefold()
                    else self._reading_note(state=state))
            return (state, None), note
        matches, options = self._area_districts(area)
        if isinstance(matches, str):
            return matches
        if len(matches) == 1:
            if level != "block" and not ranked_itself:  # a screen at district level, or one ranking area
                return f"{matches[0].label} is a district: to rank inside districts use level block."
            return (matches[0].state, matches[0].key), self._reading_note(matches[0])
        if matches:
            return (f"\"{area}\" matches several districts: {[p.label for p in matches[:MAX_PLACE_OPTIONS]]}. "
                    "Ask the user.")
        if options:
            return (f"\"{area}\" is not a published state or district. Options: {self._options_text(options)}. "
                    "Ask the user; do not choose one yourself.")
        return f"\"{area}\" is not a published state or district."

    def _write_up(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """A board note, memo or citizen card written by code from the published values (phase 1 B6, CHG-1224).

        Each series comes from the ``change_over_time`` tool and a memo's ranking from ``rank_places``, so the
        values are those the other tools return; ``write_up.py`` fills fixed templates (formats approved by the user
        on 2026-12-23). The text is shown below the model's lead-in as it is. CHG-1327: ``scenario`` may be "both", in
        one note; what the call left open and the warnings the other tools give for the same values are said under the
        reply.
        """
        name = "write_up"
        kind = arguments.get("format")
        limits = {"board_note": ((2, 10), (1, 2)), "memo": ((1, 1), (1, 1)), "citizen_card": ((1, 1), (1, 2))}
        if kind not in limits:
            return self._error(name, arguments, "format must be board_note, memo or citizen_card.")
        places, measures = arguments.get("places") or [], arguments.get("measures") or []
        (lo_p, hi_p), (lo_m, hi_m) = limits[kind]
        if kind == "board_note" and isinstance(places, list) and len(places) == 1:
            # CHG-1264: the model wanted one district with its blocks, was refused, and listed the district twice
            # (g1i PD-03; 5 refusals in the recorded runs). Say which formats do that; code does not pick blocks.
            return self._error(name, arguments, "board_note compares 2-10 places. For one district and its blocks, "
                                                "use format memo with ranking true (one measure), or list the "
                                                "district and its blocks by id (find_places gives them).")
        if not (isinstance(places, list) and lo_p <= len(places) <= hi_p):
            return self._error(name, arguments, f"{kind} needs {lo_p}-{hi_p} place(s).")
        if not (isinstance(measures, list) and lo_m <= len(measures) <= hi_m) or any(m not in self.catalogue
                                                                                      for m in measures):
            return self._error(name, arguments, f"{kind} needs {lo_m}-{hi_m} measure id(s) from the list.")
        ranking = arguments.get("ranking", arguments.get("rank_blocks"))  # its name before CHG-1327
        if ranking not in (None, True, False):
            return self._error(name, arguments, "ranking must be true or false.")
        both = str(arguments.get("scenario")).strip().casefold() == "both"
        spec, slots, chosen, errors = self._selection_slots({"scenario": None if both else arguments.get("scenario"),
                                                             "period": arguments.get("period")}, written_scenarios)
        if errors:  # CHG-1327 (review B5): "worst case" and "ssp370" gave a note for intermediate emissions
            both_too = " For a note on both, give \"both\"." if _SCENARIO_HELP in errors else ""
            return self._error(name, arguments, "; ".join(errors) + both_too)
        if not both and "scenario" not in spec and (question_back := self._which_scenario()):
            return self._error(name, arguments, question_back)
        scenarios = list(FUTURE_SCENARIOS) if both else [spec.get("scenario", DEFAULTS["scenario"])]
        period = spec.get("period", DEFAULTS["period"])
        not_published = [k for k in arguments.get("not_published") or [] if k in wu.NOT_PUBLISHED]
        earlier_levels = set(self.levels_seen)  # before this call's own series are read (CHG-1234)
        facts, allowed, listed = [], [], []
        parts: dict[str, list[wu.PlaceSeries]] = {s: [] for s in scenarios}
        for raw in places:
            place, labels, _ = self._place(str(raw))
            if place is None and labels:  # CHG-1235: ambiguous names were reported as "no match"
                return self._error(name, arguments, self._several_text(str(raw), labels))
            if place is None:
                return self._error(name, arguments, f"No published place matches \"{raw}\"; use find_places.")
            if any(place.key == other.key for other in listed):
                return self._error(name, arguments, f"{place.label} is listed twice; give each place once.")  # CHG-1264
            listed.append(place)
            site = self.sites.get(place.key)
            if place.block:
                where = f"{place.block} block, {place.district}"
            else:
                where = f"{place.district}, {place.state}"
            row_label = (f"{site}, {where}" if "(" in site else f"{site} ({where})") if site else where
            series: dict[str, list[wu.Series]] = {s: [] for s in scenarios}
            for slug in measures:
                entry = self.catalogue[slug]
                outcome = self._unshown("change_over_time", {"place": place.key, "measure": slug,
                                                             "scenarios": scenarios}, question)
                if outcome.error:
                    return self._error(name, arguments, f"{entry.name} for {place.label}: {outcome.error}")
                facts += outcome.facts
                allowed += outcome.allowed
                card = CARDS_BY_SLUG.get(slug)
                for scenario in scenarios:
                    values, changes, models = _published_values(outcome.payload.get("rows") or [], scenario)
                    if wu.REFERENCE not in values or period not in values:
                        return self._error(name, arguments, f"{entry.name} has no 1990-2010 and {period} values for "
                                                            f"{place.label}; a write-up needs both.")
                    series[scenario].append(wu.Series(
                        entry.name, _units(entry), values, changes, models, lower_is_worse=not entry.higher_is_worse,
                        # Aridity also counts evaporation, so it is not "rainfall-based" (CHG-1327).
                        drought=bool(card and card.family in ("drought", "wet and dry spells") and entry.higher_is_worse),
                        limit=WRITE_UP_LIMITS.get(slug, "")))
            for scenario in scenarios:
                parts[scenario].append(wu.PlaceSeries(row_label, site or (place.block or place.district),
                                                      series[scenario], is_site=bool(site), is_block=bool(place.block)))
        for i, place in enumerate(listed):  # CHG-1263
            for scenario in scenarios:
                parts[scenario][i].holds_listed_blocks = not place.block and any(
                    other.block and other.state == place.state and other.district == place.district for other in listed)
        sections = [x for slug in measures for x in terms.metric_sections(slug)] + ["4.2", "4.3"]
        title = str(arguments.get("title") or "").strip()
        title_note = None
        title_problems = self._text_problems(title, facts, allowed) if title else []
        named = named_scenarios(title) & set(FUTURE_SCENARIOS)
        if named and named != set(scenarios):  # CHG-1327: "(SSP5-8.5)" over a note for SSP2-4.5
            title_problems.append("names another emissions scenario than the note covers")
        if title_problems:
            # CHG-1240: a write-up is shown exactly as code wrote it, so words the model put into it pass the same
            # checks as a reply (probe 2026-12-24: the title "Nagpur faces 73% more heat deaths by 2031" was shown as
            # the heading of a code-written note with no unverified number). A failing title gives way to the
            # standard one; nothing else changes.
            title_note = ("Your title was not used (" + "; ".join(title_problems) + "); the note has the standard "
                          "title.")
            title = ""
        names = " and ".join(wu._lower_first(self.catalogue[m].name) for m in measures)
        first = {s: own[0] for s, own in parts.items()}
        label = first[scenarios[0]].label
        no_ranking = None
        if kind == "board_note":
            text = wu.board_note(title or f"Climate hazard screening: {names}", parts, period, sections, not_published,
                                 ranking=bool(ranking))
            if ranking and sum(not p.holds_listed_blocks for p in parts[scenarios[0]]) < 2:
                no_ranking = "a district is not ranked against its own block."
        elif kind == "memo":
            rankings: dict[str, str] = {}
            for scenario in scenarios if ranking else ():
                line, ranked = self._blocks_in_order(listed[0], measures[0], scenario, period, question)
                facts += ranked.facts
                allowed += ranked.allowed
                rankings[scenario], no_ranking = line, no_ranking or ranked.error
            text = wu.memo(title or f"{self.catalogue[measures[0]].name} in {label}", first, sections, rankings,
                           not_published)
        else:
            no_ranking = "a citizen card holds no ranking." if ranking else None
            text = wu.citizen_card(title or f"{names[:1].upper()}{names[1:]} in {label}: what the climate models show",
                                   first, period, not_published)
        self.scenarios_seen += [s for s in scenarios if s not in self.scenarios_seen]
        origins = self._origins(spec, slots, chosen)
        shown = ["scenario"] if len(scenarios) == 1 else []  # with both, nothing was left out
        standard = origins["period"].origin == DEFAULT
        if kind != "memo" or (ranking and not standard):  # a memo's table has every period; only its ranking is for one
            shown.append("period")
        lines = self.assistant._lead("", Plan("analysis", task="change_over_time", scenario=scenarios[0], period=period,
                                              origins={k: origins[k] for k in shown}), about_call=True)
        if kind == "memo" and ranking and standard:
            lines.append(f"The blocks are ranked for {period}, IRT's standard choice: no time period was chosen.")
        if missing := unpublished_scenarios(question):  # the user's name for it, which the tool's choices cannot hold
            lines.insert(0, f"IRT does not publish {' or '.join(missing)}, only "
                            f"{' and '.join(wu.SCENARIO_WORDS[s] for s in FUTURE_SCENARIOS)}.")
        names_noted = self._namesake_lines(listed)
        lines += [*self._write_up_level_lines(listed, earlier_levels), *names_noted]
        lines += self._limit_lines(self.catalogue[m] for m in measures)
        # Live check 2026-12-23: with only {"written": true} the model called write_up five times in one reply.
        # CHG-1236: the lead-in names no position (CHG-1227 live check: "the memo above" for a note shown below).
        # CHG-1327: the model is told what its call left open, and decides; code cannot read "both" or "ranked".
        open_ = [*([] if both or "scenario" in spec else ["another scenario or both (your call gave none, so it covers "
                                                          "IRT's standard one)"]),
                 *(["a rank order (ranking true adds it)"] if not ranking and (
                     kind == "board_note" or kind == "memo" and not listed[0].block) else [])]
        again = f" unless the user asked for {' or '.join(open_)}: the new one then replaces it" if open_ else ""
        payload = {"format": kind,
                   "covers": " and ".join(wu.SCENARIO_WORDS[s] for s in scenarios) + ("" if kind == "memo" else f", {period}"),
                   "write_up": text,
                   "instruction": "Done: code shows this write-up after your reply exactly as here. Do not call "
                                  f"write_up again for it{again}. Do not paste it; write one short sentence introducing "
                                  f"it, such as \"Here is the {kind.replace('_', ' ')} you asked for.\", without saying "
                                  "where it appears (not above or below)."}  # CHG-1266: the format written
        if lines:
            payload["pass_on"] = lines
        if title_note:
            payload["title_note"] = title_note
        if no_ranking:
            payload["ranking"] = f"Not included: {no_ranking}"
        what = (kind, frozenset(p.key for p in listed), frozenset(measures), period)
        return ToolOutcome(name, arguments, payload, allowed=allowed, facts=facts, document=text, pass_on=lines,
                           written_for=(what, frozenset(scenarios if both or "scenario" in spec else ())), once=names_noted)

    def _which_scenario(self) -> Optional[str]:
        """What to tell the model when its call gives a write-up no scenario although the conversation holds another than the
        standard one (CHG-1327, review B39: five recorded notes were for the wrong scenario); None when it does not, or when
        this was said in this turn, so that a note is never lost over it.

        Code reads only that the user's words name the scenario or that a result was computed for it alone; whether it
        belongs in the note is for the model to say. Being told once the note was written was not enough: of the five wrong
        turns, Qwen then left two as they were.
        """
        others = [s for s in FUTURE_SCENARIOS if s != DEFAULTS["scenario"]
                  and (s in self.scenarios_seen or s in named_scenarios(self._user_words()))]
        if not others or self.scenario_asked == self.turns:
            return None
        self.scenario_asked = self.turns
        # Worded as an instruction: inkling handed a question on to the user (live, 2026-12-30).
        return (f"Your call gave no scenario, but {' and '.join(wu.SCENARIO_WORDS[s] for s in others)} came up in this "
                f"conversation. Call write_up again and give one: {' or '.join(others)} or both if the user wants that in it, "
                f"otherwise {DEFAULTS['scenario']}, IRT's standard choice.")

    def _unshown(self, name: str, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """A tool result read for a write-up (CHG-1327, review B10). It is not shown, so a same-name note in it, given
        once in a conversation, is still to be given."""
        noted = set(self.namesakes_noted)
        outcome = self.run_tool(name, arguments, question)
        self.namesakes_noted = noted
        return outcome

    def _blocks_in_order(self, place: Place, slug: str, scenario: str, period: str,
                         question: str) -> tuple[str, ToolOutcome]:
        """A memo's block ranking as one line ("" when there is none), and the ranking result or its error (CHG-1327).

        The district goes by its id: by name, the five names two states share had no ranking, without a word.
        """
        if place.block:
            return "", self._error("rank_places", {}, "IRT has no values below block level.")
        entry = self.catalogue[slug]
        outcome = self._unshown("rank_places", {"measure": slug, "area": place.key, "level": "block",
                                                "limit": MAX_RANK_LIMIT, "scenario": scenario, "period": period}, question)
        if outcome.error or outcome.result is None or not outcome.result.rows:
            return "", outcome if outcome.error else self._error("rank_places", {}, "no block has a value.")
        rows, facts = outcome.result.rows, outcome.result.facts
        total, count = outcome.result.coverage.get("units_total", len(rows)), facts.get("block_spread_count")
        what = f"Blocks ({len(rows)} of {total})" if len(rows) < total else "Blocks"
        spread = facts.get("block_spread")
        return wu.rank_line(f"{what}, {period}", entry.name, [(str(r["block"]), float(r["value"])) for r in rows],
                            lowest_first=not entry.higher_is_worse, units=entry.units,
                            spread=(f"The top {count} blocks are within {spread:g} {_units(entry)} of each other."
                                    if spread is not None and count else None)), outcome

    def _write_up_level_lines(self, places: list[Place], earlier: set[str]) -> list[str]:
        """Code-written facts about the places of a write-up (CHG-1234; persona run 4 r4b/r4c PD-04).

        Says when the note uses a level that no earlier result in the conversation used (a board note of district
        values after a block discussion), and when a district used shares its name with one of its own blocks
        ("Nuapada" is read as the district; the block has its own id). Nothing is refused: the user may mean the
        district, and the model can call again with the block id. CHG-1327: one line for all such districts, and one
        for all places the user did not name (47 recorded notes; each place had its own line under other results).
        """
        lines = []
        for level in ("district", "block"):
            named = [p.label for p in places if p.level == level]
            other = "block" if level == "district" else "district"
            if named and level not in earlier and other in earlier:
                lines.append(f"This note uses {level} values ({'; '.join(named)}); earlier results in this "
                             f"conversation were for {other}s.")
        twins = [(p.district, twin.key) for p in places if p.level == "district" and (twin := self._twin_block(p))]
        self._bare_twins -= {p.key for p in places}  # said here; not again under the next result
        if len(twins) == 1:
            (district, key), = twins
            lines.append(f"{district} is also the name of a block in {district} district; this note uses the district. "
                         f"For the block use id {key}.")
        elif twins:
            lines.append(f"{wu._names([district for district, _ in twins])} are also the names of blocks in those "
                         "districts; this note uses the districts.")
        unnamed = [(p, note) for p in places if p.key not in self.sites and (note := self._reading_note(p))]
        if len(unnamed) == 1:
            lines.append(unnamed[0][1])
        elif unnamed:
            lines.append(f"{wu._names([p.block or p.district for p, _ in unnamed])} are not places named in your "
                         "messages: they are the assistant's reading of the places you meant.")
        return lines

    def _namesake_lines(self, places: Iterable[Any]) -> list[str]:
        """The same-name notes (``_namesake_note``) for the places a result used, each place once (CHG-1257)."""
        lines: list[str] = []
        for place in places:
            if isinstance(place, Place) and (note := self._namesake_note(place)):
                lines.append(note)
        return lines

    def _screen_places(self, arguments: dict[str, Any], question: str) -> ToolOutcome:
        """Places meeting every user-stated condition (phase 1 B5, CHG-1223; ``ops.screen_metrics``).

        Each cutoff must be a number written in the user's messages (CHG-1015: code never chooses a cutoff); the
        measures must differ; a place missing an input is reported as not checkable, never as passing or failing.
        """
        name = "screen_places"
        raw = arguments.get("conditions")
        if not isinstance(raw, list) or not 2 <= len(raw) <= 4:
            return self._error(name, arguments, "Give 2-4 conditions; for one measure use rank_places.")
        words = self._user_words()
        stated = [float(x) for x in NUMBER_RE.findall(words.replace(",", ""))]
        symbols = {">=": "≥", "≥": "≥", ">": ">", "<=": "≤", "≤": "≤", "<": "<"}
        conditions = []
        for item in raw:
            item = item if isinstance(item, dict) else {}
            measure, comparator = item.get("measure"), symbols.get(str(item.get("comparator") or "").strip())
            if measure not in self.catalogue:
                return self._error(name, arguments, self._unknown_measure(measure))
            if comparator is None:
                return self._error(name, arguments, "comparator must be >=, >, <= or <.")
            try:
                value = float(item.get("value"))
            except (TypeError, ValueError):
                return self._error(name, arguments, "Each condition needs a number as value.")
            if words and not any(abs(value - x) <= 1e-9 for x in stated):
                return self._error(name, arguments, f"{value:g} is not a number the user wrote. Use only cutoffs "
                                                    "the user stated; ask the user for one, never choose it yourself.")
            conditions.append({"metric": measure, "comparator": comparator, "value": value})
        if len({c["metric"] for c in conditions}) != len(conditions):
            return self._error(name, arguments, "Each condition must be on a different measure.")
        level = {"districts": "district", "blocks": "block"}.get(arguments.get("level"), arguments.get("level"))
        level = level or "district"
        if level not in ("district", "block"):
            return self._error(name, arguments, "level must be district or block.")
        spec, slots, chosen, errors = self._selection_slots(arguments)
        if errors:
            return self._error(name, arguments, "; ".join(errors))
        spec.update(task="screen", metrics=[c["metric"] for c in conditions], conditions=conditions, level=level,
                    places=[])
        area, note = str(arguments.get("area") or "").strip(), None
        if area and area.casefold() not in _NO_STATE:
            resolved = self._rank_area(area, level)  # CHG-1313: a district too, for its blocks, as the schema says
            if isinstance(resolved, str):
                return self._error(name, arguments, resolved)
            (state, district), note = resolved
            spec.update({"places": [self._spec_place(self._district_keys[district])]} if district else {"state": state})
        elif level == "block":
            return self._error(name, arguments, "A block screen needs a state or a district as area.")
        outcome = self._run_plan(name, arguments, spec, slots, question, chosen=tuple(chosen), place_note=note)
        if outcome.error:  # CHG-1320: the cutoffs are the user's, each for its measure, also when the screen cannot run
            outcome.facts = [Fact(c["value"], c["metric"], frozenset(), "cutoff") for c in conditions]
        return outcome


def result_groups(facts: Iterable[Fact]) -> list[Group]:
    """The values of each measure, column and period for the places one result listed (CHG-1357): one value per place."""
    by_key: dict[tuple[Any, ...], dict[frozenset[str], float]] = {}
    for fact in facts:
        if fact.places and fact.measure is not None:
            by_key.setdefault((fact.measure, fact.label, fact.period), {}).setdefault(fact.places, fact.value)
    return [Group(key[0], tuple(values.values()), tuple(values)) for key, values in by_key.items() if len(values) >= 2]


def plain_table(columns: list[str], rows: list[dict[str, Any]]) -> str:
    """Rows as one pipe-separated text table, header first; columns blank in every row are left out (CHG-1205)."""
    def cell(value: Any) -> str:
        return "" if value is None else str(value).replace("|", "/").replace("\n", " ")

    kept = [c for c in columns if any(cell(row.get(c)) for row in rows)]
    return "\n".join([" | ".join(kept)] + [" | ".join(cell(row.get(c)) for c in kept) for row in rows])


@dataclass(frozen=True)
class ScreenView:
    """What the model and the user are shown of a screen (CHG-1313)."""

    #: The rows whose values the model is sent, and the part of the result that holds them.
    rows: list[dict[str, Any]]
    payload: dict[str, Any]
    #: Every place, for the user's table and chart.
    table_rows: list[dict[str, Any]]
    #: For each cutoff, the place that meets all the others and misses it by the least (when places are left out).
    misses: list[dict[str, Any]] = field(default_factory=list)
    #: Matches in each state (each district, for blocks), when there are too many to send with their values.
    counts: dict[str, int] = field(default_factory=dict)
    finding: str = ""
    disclosure: str = ""


def screen_view(plan: Any, result: Any) -> ScreenView:
    """The part of a screen the model is sent (CHG-1313, review B1); the user's table and chart keep every place.

    Every place checked with its values, when there are at most ``MAX_SCREEN_ROWS``. Otherwise every place that meets
    all the cutoffs, and the closest misses. When the matches are too many as well, their names by state (by district,
    for blocks), and values only for the ``MAX_BARS`` furthest past the user's first cutoff, the ones the text chart
    shows.
    """
    tally = result.coverage
    columns = [c for c in result.columns if c != "Criteria met"]
    entry, condition = plan.conditions[0]
    column = next(c for c in columns if c.startswith(f"{entry.name} ("))
    # CHG-1349 (review B36): the places that meet every cutoff, furthest past the first cutoff first, as the chart orders
    # them; before, a table of at most 75 places started in the order of state names. The sort is stable: ties keep it.
    met_all = [str(r.get("Criteria met", "")).startswith(f"{len(plan.conditions)} of") for r in result.rows]
    matches = sorted((r for r, m in zip(result.rows, met_all) if m), key=lambda r: r[column],
                     reverse=condition.comparator in (">", "≥"))
    rows = matches + [r for r, m in zip(result.rows, met_all) if not m]
    if len(rows) <= MAX_SCREEN_ROWS:
        met, lacking = tally["units_qualifying"], tally["units_missing"]
        listed = (f"every {plan.level} checked: {met} meet every cutoff, {tally['units_evaluated'] - met} miss at "
                  "least one" + (f", {lacking} lack a value" if lacking else ""))
        return ScreenView(rows, {"table": plain_table(result.columns, rows), "listed": listed}, rows)
    level, area = plan.level, "district" if plan.level == "block" else "state"
    misses = [{k: n[k] for k in ("block", "district", "state") if k in n} | {n["indicator"]: round(n["value"], 2)}
              for n in result.facts.get("near_cutoff") or [] if not n["meets_cutoff"]]
    closest = ({"closest_misses": misses, "closest_misses_rule": "each meets every other cutoff and misses the one "
                                                                 "shown by the least (values are rounded)"}
               if misses else {})
    others = f"a {level} not named misses a cutoff or has no value"
    if len(matches) <= MAX_SCREEN_ROWS:
        listed = f"every {level} that meets all the cutoffs; {others}" if matches else f"no {level} meets every cutoff"
        return ScreenView(matches, {"table": plain_table(columns, matches), "listed": listed, **closest}, rows, misses)
    names: dict[str, list[str]] = {}
    for row in (r for r, m in zip(result.rows, met_all) if m):  # by state and name, as screen_metrics orders them
        names.setdefault(str(row[area]), []).append(str(row[level]))
    names = dict(sorted(names.items(), key=lambda item: -len(item[1])))
    counts = {name: len(places) for name, places in names.items()}
    first, total = matches[:MAX_BARS], tally["units_total"]
    top = ", ".join(f"{name} {n}" for name, n in list(counts.items())[:5])
    more = f" and {len(counts) - 5} more {area}s" if len(counts) > 5 else ""
    return ScreenView(
        first,
        {f"matches_by_{area}": "\n".join(f"{name} ({len(places)}): {', '.join(places)}"
                                         for name, places in names.items()),
         "table": plain_table(columns, first),
         "listed": (f"matches_by_{area} names every {level} that meets all the cutoffs; {others}. The table has the "
                    f"values of the {len(first)} furthest past the first cutoff ({entry.name}); the other "
                    f"{len(matches) - len(first)} are only named. Say how many meet the cutoffs and where most of them "
                    f"are; name them all only if the user asks for the full list. For the values in one {area}, call "
                    "screen_places with it as area."),
         **closest},
        rows, misses, counts,
        f"{len(matches)} of {total} {level}s meet every cutoff, in {len(counts)} {area}s: {top}{more}. All inputs were "
        f"available for {tally['units_evaluated']} of {total} {level}s.",
        f"{len(matches)} {level}s meet the cutoffs. Ask for the full list of names, or about one {area} for its "
        "values.")


#: CHG-1205: the key that marks a shortened earlier result in the history.
EARLIER_KEY = "earlier_result"


def _section_mark(section_id: str) -> str:
    """'§5.3.3' for a numbered section, 'A.3' for an appendix one (the approved citation form, 2026-12-23)."""
    return f"§{section_id}" if section_id[0].isdigit() else section_id


#: CHG-1271: the live note's own subsection for measures whose family section is only an introduction (§5.3 drought,
#: §5.4 heat stress), by id prefix; sea level, absent from the old repo copy, is §5.6 and A.7. Live probe 2026-12-27
#: (U6): given §5.4 and A.1 for outdoor WBGT, the model read the §5.4 introduction, not §5.4.3.
_SUBSECTIONS = (("relative_sea_level_change_mm", ("5.6", "A.7")), ("pr_consecutive_dry_days", ("5.3.1", "A.3")),
                ("aridity_index", ("5.3.2", "A.3")), ("spi", ("5.3.3", "A.3")), ("wbgt_shade", ("5.4.2", "5.4.4", "A.1")),
                ("wbgt_outdoor", ("5.4.3", "5.4.4", "A.1")), ("twb_", ("5.4.1", "A.1")))


def note_sections(slug: str) -> tuple[str, ...]:
    """The Technical Guidance Note sections defining a published measure, for ``list_measures``."""
    return next((found for prefix, found in _SUBSECTIONS if slug.startswith(prefix)), terms.metric_sections(slug))


def compact_tool_content(content: str) -> Optional[str]:
    """The short form of a profile or ranking result for the history, or None to leave it as it is (CHG-1205)."""
    try:
        payload = json.loads(content)
    except (TypeError, ValueError):
        return None
    if isinstance(payload, dict) and EARLIER_KEY not in payload and payload.get("write_up"):
        # CHG-1227: the write-up itself stays in the assistant's message the user saw; the tool copy is dropped.
        return json.dumps({EARLIER_KEY: "shortened: the write-up is in the reply above", "format": payload.get("format")},
                          ensure_ascii=False)
    if isinstance(payload, dict) and EARLIER_KEY not in payload and payload.get("section") and payload.get("text"):
        # CHG-1271: an earlier note section keeps its id and title; the model can read it again.
        return json.dumps({EARLIER_KEY: "shortened: call read_guidance again to read it", "section": payload["section"],
                           "title": payload.get("title")}, ensure_ascii=False)
    if isinstance(payload, dict) and EARLIER_KEY not in payload and payload.get("term") and payload.get("text"):
        # CHG-1227: an earlier reviewed text keeps its term; the model can call explain_term again to read it.
        return json.dumps({EARLIER_KEY: "shortened: call explain_term again to read it", "term": payload["term"],
                           "label": payload.get("label")}, ensure_ascii=False)
    if isinstance(payload, dict) and EARLIER_KEY not in payload and isinstance(payload.get("measures"), list):
        # CHG-1216: an earlier card lookup keeps the ids and names; the model can look them up again.
        return json.dumps({EARLIER_KEY: "shortened: measure descriptions dropped; call list_measures again to read "
                                        "them", "measures": [{"id": m.get("id"), "name": m.get("name")}
                                                             for m in payload["measures"]]}, ensure_ascii=False)
    if (not isinstance(payload, dict) or EARLIER_KEY in payload or "error" in payload
            or not ("rows" in payload or "table" in payload)):
        return None
    rows = payload.get("rows") or []
    columns = payload.get("columns") or (list(rows[0]) if rows else [])
    short = {EARLIER_KEY: "shortened: notes and method dropped; the rows are as computed",
             "finding": payload.get("finding"), "selection": payload.get("selection"),
             "table": payload.get("table") or plain_table(list(columns), list(rows))}
    # CHG-1313: the names that meet a screen, what its table holds and the closest misses, for a follow-up question; and how
    # far compared places are apart (CHG-1333, review B48).
    short |= {k: v for k, v in payload.items() if k.startswith(("listed", "matches_by_", "closest_misses", "differences"))}
    if payload.get("units_note"):
        short["units_note"] = payload["units_note"]
    # CHG-1303: a place's "no value is published" notes stay, so a gap stays tied to its result and place.
    gaps = [n for n in payload.get("notes") or [] if isinstance(n, str) and "no value is published" in n]
    if gaps:
        short["gaps"] = gaps
    return json.dumps(short, ensure_ascii=False, default=str)


def shrink_tool_content(content: str) -> Optional[str]:
    """A shortened earlier result without its table, or None when it has none (CHG-1205 stage 2)."""
    try:
        payload = json.loads(content)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict) or EARLIER_KEY not in payload or "table" not in payload:
        return None
    small = {EARLIER_KEY: "finding only, to save space: call the tool again for the rows",
             "finding": payload.get("finding"), "selection": payload.get("selection"),
             **({"gaps": payload["gaps"]} if payload.get("gaps") else {})}  # CHG-1303
    return json.dumps(small, ensure_ascii=False, default=str)


def last_versions(outcomes: list[ToolOutcome]) -> list[ToolOutcome]:
    """A turn's results without the write-ups a later one replaces (CHG-1327): for the same format, places, measures and
    period, a note whose scenario the call left open, or whose scenarios the later note covers too. The later note takes
    over the lines that are given once in a conversation."""
    kept: list[ToolOutcome] = []
    for outcome in outcomes:
        if outcome.written_for is not None:
            what, scenarios = outcome.written_for
            old = [o for o in kept if o.written_for is not None and o.written_for[0] == what and o.written_for[1] <= scenarios]
            kept = [o for o in kept if not any(o is gone for gone in old)]
            once = [line for gone in old for line in gone.once]
            outcome = dataclasses.replace(outcome, pass_on=[*outcome.pass_on, *once], once=[*outcome.once, *once])
        kept.append(outcome)
    return kept


def _published_values(rows: list[dict[str, Any]], scenario: str) -> tuple[dict[str, float], dict[str, float],
                                                                         dict[str, str]]:
    """(values, changes from 1990-2010, models showing an increase) by period, for one scenario of a
    ``change_over_time`` result; a period without a value is left out."""
    label = ops.SCENARIO_SHORT[scenario]
    values, changes, models = {}, {}, {}
    for row in rows:
        period = str(row.get("period") or "").replace(" (reference)", "")
        if row.get(label) is None:
            continue
        values[period] = float(row[label])
        if row.get(f"change, {label}") is not None:
            changes[period] = float(row[f"change, {label}"])
        if row.get(f"models showing an increase, {label}"):
            models[period] = str(row[f"models showing an increase, {label}"])
    return values, changes, models


_SITE_NOUNS = frozenset("site plant plot unit factory office warehouse depot location project".split())


def site_names(name: str, all_names: Iterable[str]) -> list[str]:
    """The ways a reply may name the user's site (CHG-1320): "Plot A - Mahape, Navi Mumbai" -> "plot a", "mahape",
    "navi mumbai"; "Plot 1 Mahape" -> also "mahape", without the words another site of the user has too. A bare "site"
    or "plant" names no one site."""
    def words(text: str) -> list[str]:
        return re.split(r"[\s,;:()/-]+", plain_line(text))
    shared = {w for other in all_names if plain_line(other) != plain_line(name) for w in words(other)}
    parts = [p for p in re.split(r"\s*[,;:()/]\s*|\s+-\s+", plain_line(name)) if p]
    return list(dict.fromkeys(q for p in parts for q in (
        p, " ".join(w for w in p.split() if w not in shared and len(w) > 2)) if q and q not in _SITE_NOUNS))


def _numeric_leaves(value: Any) -> list[float]:
    """Every number inside nested dicts and lists (coverage counts, spreads, model counts)."""
    if isinstance(value, bool):
        return []
    if isinstance(value, (int, float)):
        return [float(value)]
    if isinstance(value, dict):
        return [x for v in value.values() for x in _numeric_leaves(v)]
    if isinstance(value, (list, tuple)):
        return [x for v in value for x in _numeric_leaves(v)]
    return []


def _word_count(text: str) -> int:
    return sum(bool(re.search(r"\w", word)) for word in text.split())


def make_reply(text: str = "", tool_calls: Optional[list[dict[str, Any]]] = None) -> ModelReply:
    """A scripted model reply (tests): text and optional ``[{"name", "arguments"}]`` tool calls."""
    return ModelReply(text=text, seconds=0.0, tool_calls=list(tool_calls or []))
