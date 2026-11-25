"""Request context: what the user actually asked for, kept in code (assessment R2-P01, CHG-0872/0873).

The model fills plan fields, but a filled field does not mean the user chose it: in round 2
the model wrote "2040-2060" into plans for questions that named no period (R03, R05), and
dropped "Nagpur" from an advice question (R10). This module derives each selection's value
and *origin* from the question wording, the conversation and the declared defaults, so
disclosures and attached evidence follow the user rather than the model's JSON.

Origins:

- ``user``: stated in the question (or in a reply to a clarification);
- ``default``: a declared draft default, because nothing was stated;
- ``model``: a non-default value the model proposed without support in the wording.

A choice carried over from an earlier turn keeps its origin and is marked ``inherited``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable, Optional

from india_resilience_tool.assistant.data import Place
from india_resilience_tool.utils.naming import alias

USER, DEFAULT, MODEL = "user", "default", "model"
SELECTION_FIELDS = ("scenario", "period", "statistic")

_PERIOD_PHRASES: tuple[tuple[re.Pattern, str], ...] = (
    (re.compile(r"\bmid[- ]?century\b|\bmiddle of the century\b|\b2050s\b", re.IGNORECASE), "2040-2060"),
    (re.compile(r"\bnear[- ]term\b|\bcoming (?:two )?decades\b|\bnext (?:two decades|20 years)\b|\b2030s\b",
                re.IGNORECASE), "2020-2040"),
    (re.compile(r"\blate[- ]century\b|\bend of (?:the )?century\b|\b2070s\b", re.IGNORECASE), "2060-2080"),
)
_PERIOD_LITERAL = re.compile(r"\b(\d{4})\s*(?:-|–|to)\s*(\d{4})\b")
_PERIOD_PAIR = re.compile(
    rf"(?:\bfrom\s+|\bbetween\s+|\bcompare\s+[^.!?]*?)({_PERIOD_LITERAL.pattern})\s*"
    rf"(?:to|and|with|vs\.?|versus|against)\s*({_PERIOD_LITERAL.pattern})", re.IGNORECASE)
_CROSSING_COUNT = re.compile(
    r"(more than|greater than|over|at least|no fewer than|>=|≥|>)\s*(\d+(?:\.\d+)?)"
    r"\s+(?:[\w-]+\s+){0,2}(?:days|nights|months)\b", re.IGNORECASE)
_YEAR = re.compile(r"\b(20[1-9]\d|2100)\b")
_DECADE = re.compile(r"\b(20[1-9])0s\b")
_SCENARIO_WORDS: dict[str, re.Pattern] = {
    "ssp585": re.compile(r"\bssp\s*5\s*-?\s*8\.?5\b|\bssp585\b|\brcp\s*8\.?5\b|\b(?:very )?high(?:est)?[- ]emissions?\b"
                         r"|\bworst[- ]case\b|\bbusiness[- ]as[- ]usual\b", re.IGNORECASE),
    "ssp245": re.compile(r"\bssp\s*2\s*-?\s*4\.?5\b|\bssp245\b|\brcp\s*4\.?5\b|\bintermediate(?:[- ]emissions?)?\b"
                         r"|\bmoderate[- ]emissions?\b|\bmiddle[- ]of[- ]the[- ]road\b", re.IGNORECASE),
    "historical": re.compile(r"\bhistorical\b|\bbaseline\b|\breference (?:period|climate)\b|\b1990\s*(?:-|–|to)\s*2010\b",
                             re.IGNORECASE),
}
_STATISTIC_WORDS: dict[str, re.Pattern] = {
    "median": re.compile(r"\bmedian\b", re.IGNORECASE),
    "mean": re.compile(r"\bensemble mean\b|\bmean\b", re.IGNORECASE),
}


@dataclass(frozen=True)
class Choice:
    """One selection and where it came from."""

    value: str
    origin: str
    inherited: bool = False

    def describe(self) -> str:
        """Plain-language origin for disclosures."""
        text = {USER: "from your question", DEFAULT: "draft default, not in your question",
                MODEL: "chosen by the assistant, not in your question"}[self.origin]
        return text + (", carried over from the earlier question" if self.inherited else "")


def stated_period(text: str, periods: Iterable[str]) -> Optional[str]:
    """Keep a named interval so availability can be checked. Map lone years to published periods."""
    published = set(periods)
    found = {f"{start}-{end}" for start, end in _PERIOD_LITERAL.findall(text)}
    for pattern, period in _PERIOD_PHRASES:
        if pattern.search(text):
            found.add(period)
    if not found:
        future = sorted(p for p in published if int(p[:4]) >= 2015)
        years = [int(d + "5") for d in _DECADE.findall(text)]  # "the 2060s" -> 2065
        years += [int(y) for y in _YEAR.findall(text)]
        for year in years:
            found.update(p for p in future if int(p[:4]) < year <= int(p[5:]))
    return found.pop() if len(found) == 1 else None


def stated_comparison_periods(text: str) -> Optional[tuple[str, str]]:
    """Read two explicit windows in the order the user gives for a comparison."""
    match = _PERIOD_PAIR.search(text)
    return (f"{match[2]}-{match[3]}", f"{match[5]}-{match[6]}") if match else None


def stated_crossing_count(text: str) -> Optional[tuple[str, float]]:
    """Read an explicitly qualified annual event count for a crossing question."""
    matches = _CROSSING_COUNT.findall(text)
    if len(matches) != 1:
        return None
    qualifier, value = matches[0]
    return ((">" if qualifier.lower() in (">", "more than", "greater than", "over") else "≥"), float(value))


def stated_scenario(text: str) -> Optional[str]:
    """Return the scenario the wording names, or None when it names none or several."""
    named = [scenario for scenario, pattern in _SCENARIO_WORDS.items() if pattern.search(text)]
    return named[0] if len(named) == 1 else None


def stated_statistic(text: str) -> Optional[str]:
    """Return the ensemble statistic the wording names, or None."""
    named = [stat for stat, pattern in _STATISTIC_WORDS.items() if pattern.search(text)]
    return named[0] if len(named) == 1 else None


def choose(stated: Optional[str], inherited: Optional[Choice], model_value: Optional[str], default: str) -> Choice:
    """Decide one selection in code: wording, then conversation, then model proposal, then default."""
    if stated:
        return Choice(stated, USER)
    if inherited is not None:
        return Choice(inherited.value, inherited.origin, inherited=True)
    if model_value and model_value != default:
        return Choice(model_value, MODEL)
    return Choice(default, DEFAULT)


#: A reply accepting the proposed option ("yes", "the proposed one").
ACCEPT_RE = re.compile(r"^\s*(yes|yeah|yep|ok(?:ay)?|sure|go ahead|that one|the proposed(?: one)?|proposed)\b",
                       re.IGNORECASE)


def metric_named(text: str, label: str, slug: str, intents: Iterable[str] = ()) -> bool:
    """True if ``text`` names the metric by its label, id or a registered intent phrase.

    Used to check that a metric filled in while answering a clarification came from the
    user's reply, not from the model (R2-P01).
    """
    padded = f" {alias(text)} "
    candidates = {alias(label.split("(")[0]), alias(slug.replace("_", " "))}
    candidates |= {alias(phrase) for intent in intents for phrase in intent.split(",")}
    return any(c and f" {c} " in padded for c in candidates)


_POSSESSIVE = re.compile(r"(\w)['’]s\b")


def places_named_in(text: str, places: list[Place]) -> list[tuple[Place, ...]]:
    """Districts named as whole words in ``text``, grouped by name.

    Each group holds every district sharing that name; a group with more than one member is
    ambiguous unless the text also names one of their states, in which case the group is
    narrowed to it. A name contained in a longer matched name ("Chennai" in "Chennai North")
    is dropped. The caller decides what to do with several groups; nothing is reduced here.
    A possessive ("Patna's") counts as the name.
    """
    unpossessed = _POSSESSIVE.sub(r"\1", text)
    padded = f" {alias(unpossessed)} "
    by_name: dict[str, list[Place]] = {}
    for place in places:
        name = alias(place.district)
        if name and f" {name} " in padded:
            by_name.setdefault(name, []).append(place)
    names = [n for n in by_name if not any(n != other and f" {n} " in f" {other} " for other in by_name)]
    groups: list[tuple[Place, ...]] = []
    for name in names:
        members = by_name[name]
        in_named_state = [p for p in members if f" {alias(p.state)} " in padded]
        groups.append(tuple(in_named_state if len(members) > 1 and in_named_state else members))
    return groups


_NEW_QUESTION = re.compile(r"^\s*(?:new question|different question|start over)\s*[:.!-]?\s*", re.IGNORECASE)
_EXPLICIT_TASK = re.compile(r"^\s*(?:please\s+)?(rank|compare|contrast|profile)\b", re.IGNORECASE)


def fresh_question(text: str, pending_operation: Optional[str], places: list[Place]) -> Optional[str]:
    """Recognize a deliberate restart or a complete request for a different operation."""
    restart = _NEW_QUESTION.match(text)
    if restart and text[restart.end():].strip():
        return text[restart.end():].strip()
    task = _EXPLICIT_TASK.match(text)
    if not task:
        return None
    verb = task[1].lower()
    districts = places_named_in(text, places)
    if verb in ("compare", "contrast"):
        if len(districts) >= 2:
            operation = "compare_places"
        elif len(districts) == 1 and stated_comparison_periods(text):
            operation = "compare"
        else:
            return None
    elif verb == "profile" and len(districts) == 1:
        operation = verb
    elif verb == "rank" and re.search(r"\bdistricts\b", text, re.IGNORECASE):
        operation = verb
    else:
        return None
    return text if operation != pending_operation else None
