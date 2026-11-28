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


USER, DEFAULT, MODEL = "user", "default", "model"
SELECTION_FIELDS = ("scenario", "period", "statistic")
#: Defaults the user has reviewed; disclosed as "default" rather than "draft default".
REVIEWED_DEFAULTS = frozenset({"statistic", "compare_period"})  # median 2026-11-28; baseline 1990-2010

_PERIOD_PHRASES: tuple[tuple[re.Pattern, str], ...] = (
    (re.compile(r"\bmid[- ]?century\b|\bmiddle of the century\b|\b2050s\b", re.IGNORECASE), "2040-2060"),
    (re.compile(r"\bnear[- ]term\b|\bcoming (?:two )?decades\b|\bnext (?:two decades|20 years)\b|\b2030s\b",
                re.IGNORECASE), "2020-2040"),
    (re.compile(r"\blate[- ]century\b|\bend of (?:the )?century\b|\b2070s\b", re.IGNORECASE), "2060-2080"),
)
_PERIOD_LITERAL = re.compile(r"\b(\d{4})\s*(?:-|–|to)\s*(\d{4})\b")
_YEAR = re.compile(r"\b(20[1-9]\d|2100)\b")
_DECADE = re.compile(r"\b(20[1-9])0s\b")
_SCENARIO_WORDS: dict[str, re.Pattern] = {
    "ssp585": re.compile(r"\bssp\s*5\s*-?\s*8\.?5\b|\bssp585\b|\brcp\s*8\.?5\b|\b(?:very )?high(?:est)?[- ]emissions?\b"
                         r"|\bworst[- ]case\b|\bbusiness[- ]as[- ]usual\b", re.IGNORECASE),
    "ssp245": re.compile(r"\bssp\s*2\s*-?\s*4\.?5\b|\bssp245\b|\brcp\s*4\.?5\b|\bintermediate(?:[- ]emissions?)?\b"
                         r"|\bmoderate[- ]emissions?\b|\bmiddle[- ]of[- ]the[- ]road\b", re.IGNORECASE),
}
#: Wording that names the 1990-2010 reference: the comparison when a future time or scenario is
#: also named, otherwise the selection itself (CHG-1036).
_BASELINE_WORDS = re.compile(r"\bhistorical\b|\bbaseline\b|\breference (?:period|climate)\b"
                             r"|\b1990\s*(?:-|–|to)\s*2010\b", re.IGNORECASE)
BASELINE = ("historical", "1990-2010")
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

    def describe(self, *, draft: bool = True) -> str:
        """Plain-language origin for disclosures; ``draft`` marks a default not yet reviewed."""
        default = "draft default" if draft else "default"
        text = {USER: "from your question", DEFAULT: f"{default}, not in your question",
                MODEL: "chosen by the assistant, not in your question"}[self.origin]
        return text + (", carried over from the earlier question" if self.inherited else "")


def stated_period(text: str, periods: Iterable[str]) -> Optional[str]:
    """Return the one later period the wording names, or None.

    Named intervals are kept so availability can be checked; lone years and decades map to
    published future periods. The 1990-2010 reference is not a later period: it is reported by
    ``stated_selections`` as the baseline (CHG-1036).
    """
    published = set(periods)
    found = {f"{start}-{end}" for start, end in _PERIOD_LITERAL.findall(text)}
    for pattern, period in _PERIOD_PHRASES:
        if pattern.search(text):
            found.add(period)
    found.discard(BASELINE[1])
    if not found:
        future = sorted(p for p in published if int(p[:4]) >= 2015)
        years = [int(d + "5") for d in _DECADE.findall(text)]  # "the 2060s" -> 2065
        years += [int(y) for y in _YEAR.findall(_PERIOD_LITERAL.sub(" ", text))]
        for year in years:
            found.update(p for p in future if int(p[:4]) < year <= int(p[5:]))
    return found.pop() if len(found) == 1 else None


def stated_scenario(text: str) -> Optional[str]:
    """Return the future scenario the wording names, or None when it names none or several."""
    named = [scenario for scenario, pattern in _SCENARIO_WORDS.items() if pattern.search(text)]
    return named[0] if len(named) == 1 else None


@dataclass(frozen=True)
class StatedSelections:
    """What the wording says about scenario, period and the 1990-2010 reference (CHG-1036).

    ``baseline_only``: the reference is the selection itself ("hot days in the baseline period").
    ``baseline_comparison``: the reference is what a named future time or scenario is compared
    with ("change from the baseline by mid-century"). ``scenario`` and ``period`` are the later
    (main) selection; for ``baseline_only`` they are the reference.
    """

    scenario: Optional[str]
    period: Optional[str]
    baseline_only: bool = False
    baseline_comparison: bool = False


def named_scenarios(text: str) -> set[str]:
    """Every scenario the wording names, including ``historical`` for reference wording."""
    named = {scenario for scenario, pattern in _SCENARIO_WORDS.items() if pattern.search(text)}
    return named | ({BASELINE[0]} if _BASELINE_WORDS.search(text) else set())


def named_periods(text: str, periods: Iterable[str]) -> set[str]:
    """Every published period the wording names: intervals, phrases, lone years and the reference."""
    published = set(periods)
    found = {f"{start}-{end}" for start, end in _PERIOD_LITERAL.findall(text)}
    found |= {period for pattern, period in _PERIOD_PHRASES if pattern.search(text)}
    years = [int(d + "5") for d in _DECADE.findall(text)] + [int(y) for y in _YEAR.findall(_PERIOD_LITERAL.sub(" ", text))]
    found |= {p for p in published if int(p[:4]) >= 2015 for y in years if int(p[:4]) < y <= int(p[5:])}
    return (found & published) | ({BASELINE[1]} if _BASELINE_WORDS.search(text) else set())


def stated_selections(text: str, periods: Iterable[str]) -> StatedSelections:
    """Read scenario, period and the reference from the wording, each in its role."""
    scenario, period = stated_scenario(text), stated_period(text, periods)
    if not _BASELINE_WORDS.search(text):
        return StatedSelections(scenario, period)
    if scenario is None and period is None:
        return StatedSelections(*BASELINE, baseline_only=True)
    return StatedSelections(scenario, period, baseline_comparison=True)


def stated_statistic(text: str) -> Optional[str]:
    """Return the ensemble statistic the wording names, or None."""
    named = [stat for stat, pattern in _STATISTIC_WORDS.items() if pattern.search(text)]
    return named[0] if len(named) == 1 else None
