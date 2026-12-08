"""Request context: what the user actually asked for, kept in code (assessment R2-P01, CHG-0872/0873).

The model fills plan fields, but a filled field does not mean the user chose it: in round 2
the model wrote "2040-2060" into plans for questions that named no period (R03, R05), and
dropped "Nagpur" from an advice question (R10). This module derives each selection's value
and *origin* from the question wording, the conversation and the declared defaults, so
disclosures and attached evidence follow the user rather than the model's JSON.

Origins:

- ``user``: stated in the question (or in a reply to a clarification);
- ``default``: a declared default ("IRT's standard choice" once reviewed), because nothing was stated;
- ``model``: a non-default value the model proposed without support in the wording.

A choice carried over from an earlier turn keeps its origin and is marked ``inherited``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from typing import Iterable, Optional


USER, DEFAULT, MODEL = "user", "default", "model"
SELECTION_FIELDS = ("scenario", "period", "statistic")
#: Defaults the user has reviewed; disclosed as "IRT's standard choice" rather than "a provisional choice".
#: Median 2026-11-28; baseline 1990-2010; SSP2-4.5 and 2040-2060 approved 2026-12-08 (CHG-1082 decision D4).
REVIEWED_DEFAULTS = frozenset({"statistic", "compare_period", "scenario", "period"})

_PERIOD_PHRASES: tuple[tuple[re.Pattern, str], ...] = (
    (re.compile(r"\bmid[- ]?century\b|\bmiddle of the century\b|\b2050s\b", re.IGNORECASE), "2040-2060"),
    # "Next 20 years" is a span, read from today's date below (ruling O5, CHG-1079), not a fixed phrase.
    (re.compile(r"\bnear[- ]term\b|\b2030s\b", re.IGNORECASE), "2020-2040"),
    (re.compile(r"\blate[- ]century\b|\b2070s\b", re.IGNORECASE), "2060-2080"),
)
#: Spans counted from today: "next 30 years", "next decade", "in 15 years", "two decades from now" (CHG-1079).
_N = (r"(?P<n>\d+|a|an|one|two|three|four|five|six|seven|eight|nine|ten|fifteen|twenty|thirty|forty|fifty|sixty"
      r"|seventy)")
_NUMBER_WORDS = {"a": 1, "an": 1, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7,
                 "eight": 8, "nine": 9, "ten": 10, "fifteen": 15, "twenty": 20, "thirty": 30, "forty": 40,
                 "fifty": 50, "sixty": 60, "seventy": 70}
_SPANS = (
    re.compile(rf"\bnext\s+(?:{_N}\s+)?(?P<unit>years?|decades?)\b", re.IGNORECASE),
    re.compile(rf"\bin\s+{_N}\s+(?P<unit>years?|decades?)\b", re.IGNORECASE),
    re.compile(rf"\b{_N}\s+(?P<unit>years?|decades?)\s+from\s+now\b", re.IGNORECASE),
)
#: After the last published period (ruling O1): shown as 2060-2080 with a disclosure.
_AFTER_LAST = re.compile(r"\bend of (?:the |this )?century\b|\bby 2100\b|\b20[89]0s\b", re.IGNORECASE)
LAST_PERIOD = "2060-2080"
NEAREST_PERIOD = "2020-2040"
#: Disclosures for time readings (user rulings O1 and O3, 2026-12-03).
AFTER_LAST_NOTE = ("The latest published period is 2060-2080, so it is shown for a time after 2080, such as the end "
                   "of the century.")
SHORT_HORIZON_NOTE = ("Climate projections are 20-year averages: they cannot say what one particular year or the "
                      "next few years will be like (that needs a seasonal forecast). This shows the typical value "
                      "for 2020-2040.")
CLOSE_PERIOD_NOTE = "Projections are published as 20-year periods, so {asked} is shown as the published {period} period."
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
    #: The user's words behind a value the model read (CHG-1084), shown with an interpretation.
    quote: Optional[str] = None

    def describe(self, *, draft: bool = True) -> str:
        """Plain-language origin for disclosures; ``draft`` marks a default not yet reviewed."""
        default = "a provisional choice" if draft else "IRT's standard choice"
        reading = (f"the assistant's reading of \u201c{self.quote}\u201d, not a default" if self.quote
                   else "the assistant's interpretation, not a default")
        text = {USER: "from your question", DEFAULT: f"{default}, not in your question", MODEL: reading}[self.origin]
        return text + (", carried over from the earlier question" if self.inherited else "")


def _time_reading(text: str, periods: Iterable[str], year: Optional[int] = None) -> tuple[set[str], tuple[str, ...]]:
    """Later periods the wording names, and the disclosures its time words need (CHG-1036, CHG-1079).

    Named intervals are kept so availability can be checked. Phrases, lone years and decades map to
    published periods; a span counted from today maps to the period containing its end year (ruling
    (i)); a year on a boundary belongs to the period it ends. A horizon under ten years maps to
    2020-2040 and a time after 2080 to 2060-2080, each with its disclosure (rulings O3 and O1). The
    1990-2010 reference is not a later period.
    """
    published = set(periods)
    future = sorted(p for p in published if int(p[:4]) >= 2015)
    year = year or date.today().year
    found = set()
    notes: list[str] = []
    for start, end in _PERIOD_LITERAL.findall(text):
        literal = f"{start}-{end}"
        close = [p for p in published if literal not in published
                 and abs(int(start) - int(p[:4])) <= 2 and abs(int(end) - int(p[5:])) <= 2]
        if len(close) == 1:
            # "2041-2060" is the published 2040-2060 period, said so (user ruling 2026-12-05).
            found.add(close[0])
            notes.append(CLOSE_PERIOD_NOTE.format(asked=literal, period=close[0]))
        else:
            found.add(literal)
    found |= {period for pattern, period in _PERIOD_PHRASES if pattern.search(text)}
    ends = [int(d + "5") for d in _DECADE.findall(text)]  # "the 2060s" -> 2065
    ends += [int(y) for y in _YEAR.findall(_PERIOD_LITERAL.sub(" ", text))]
    for pattern in _SPANS:
        for match in pattern.finditer(text):
            count = match.group("n")
            count = 1 if count is None else int(count) if count.isdigit() else _NUMBER_WORDS[count.lower()]
            span = count * (10 if match.group("unit").lower().startswith("decade") else 1)
            if span < 10:
                found.add(NEAREST_PERIOD)
                notes.append(SHORT_HORIZON_NOTE)
            else:
                ends.append(year + span)
    if _AFTER_LAST.search(text):
        ends.append(2100)
    for end in ends:
        within = {p for p in future if int(p[:4]) < end <= int(p[5:])}
        if within:
            found |= within
        elif future and end > max(int(p[5:]) for p in future):
            found.add(LAST_PERIOD)
            notes.append(AFTER_LAST_NOTE)
    found.discard(BASELINE[1])
    return found, tuple(dict.fromkeys(notes))


def stated_period(text: str, periods: Iterable[str], year: Optional[int] = None) -> Optional[str]:
    """Return the one published later period the wording names, or None (see ``_time_reading``).

    A literal interval that is not a published period ("2041-2060", the years of a daily calculation) is
    not a stated period: demanding it made every answer fail ("the user asked for period 2041-2060", T36).
    """
    found, _ = _time_reading(text, periods, year)
    found &= set(periods)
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
    #: Disclosures the time wording needs (rulings O1 and O3, CHG-1079).
    notes: tuple[str, ...] = ()


def named_scenarios(text: str) -> set[str]:
    """Every scenario the wording names, including ``historical`` for reference wording."""
    named = {scenario for scenario, pattern in _SCENARIO_WORDS.items() if pattern.search(text)}
    return named | ({BASELINE[0]} if _BASELINE_WORDS.search(text) else set())


def named_periods(text: str, periods: Iterable[str], year: Optional[int] = None) -> set[str]:
    """Every published period the wording names: intervals, phrases, years, spans and the reference."""
    found, _ = _time_reading(text, periods, year)
    return (found & set(periods)) | ({BASELINE[1]} if _BASELINE_WORDS.search(text) else set())


def stated_selections(text: str, periods: Iterable[str], year: Optional[int] = None) -> StatedSelections:
    """Read scenario, period, the reference and time disclosures from the wording, each in its role."""
    scenario, period = stated_scenario(text), stated_period(text, periods, year)
    _, notes = _time_reading(text, periods, year)
    if not _BASELINE_WORDS.search(text):
        return StatedSelections(scenario, period, notes=notes)
    if scenario is None and period is None:
        return StatedSelections(*BASELINE, baseline_only=True, notes=notes)
    return StatedSelections(scenario, period, baseline_comparison=True, notes=notes)


def stated_statistic(text: str) -> Optional[str]:
    """Return the ensemble statistic the wording names, or None."""
    named = [stat for stat, pattern in _STATISTIC_WORDS.items() if pattern.search(text)]
    return named[0] if len(named) == 1 else None


#: Scenario names written as codes (SSP5-8.5, ssp245, RCP 8.5): literal values, not everyday wording (CHG-1084).
_SCENARIO_CODES: dict[str, re.Pattern] = {
    "ssp585": re.compile(r"\bssp\s*5\s*-?\s*8\.?5\b|\bssp585\b|\brcp\s*8\.?5\b", re.IGNORECASE),
    "ssp245": re.compile(r"\bssp\s*2\s*-?\s*4\.?5\b|\bssp245\b|\brcp\s*4\.?5\b", re.IGNORECASE),
}
_QUOTE_MARKS = str.maketrans({"\u2018": "'", "\u2019": "'", "\u201c": '"', "\u201d": '"', "\u2013": "-", "\u2014": "-"})


def normalise_quote(text: str) -> str:
    """Lower case, straight quotes and dashes, single spaces, no punctuation at the edges (CHG-1084)."""
    text = " ".join(text.translate(_QUOTE_MARKS).lower().split())
    return text.strip(" \"'.,;:!?()[]")


def quote_in(quote: str, words: str) -> bool:
    """True when ``quote`` is a non-empty span of the user's ``words`` after normalising both (check 1)."""
    wanted = normalise_quote(quote)
    return bool(wanted) and wanted in normalise_quote(words)


def literal_value(field: str, quote: str, periods: Iterable[str], year: Optional[int] = None) -> Optional[str]:
    """The value a quote states literally or as a definite time, else None (checks 4 and 5, CHG-1084).

    Scenario codes, "mean" or "median", and time values the converter reads (period literals, years,
    decades, spans counted from today) are literal. Everyday wording returns None: the model reads it.
    """
    if field == "scenario":
        named = [s for s, pattern in _SCENARIO_CODES.items() if pattern.search(quote)]
    elif field == "statistic":
        named = [s for s, pattern in _STATISTIC_WORDS.items() if pattern.search(quote)]
    elif field == "period":
        named = sorted(_time_reading(quote, periods, year)[0] & set(periods))
    else:
        return None
    return named[0] if len(named) == 1 else None


#: Words a follow-up may carry beside its selection wording without naming a new measure (CHG-1069c).
_SELECTION_FILLER = frozenset("""
a about again also an and are be but by can case do for from give how i if in instead is it just let's lets look
me now of ok okay one only please rather same scenario period statistic show so than that the then this those to
too try under use using value values version what what's whats with would you emissions model models year years
decade decades century
""".split())


def selection_only(text: str) -> bool:
    """True when the wording changes only the statistic, period or scenario (CHG-1069c).

    "And with the mean instead?" or "What about mid-century?" names a selection and nothing else,
    so a follow-up keeps the earlier metric. Any other content word (a hazard, a place, a number
    such as a threshold) returns False and leaves the metric to the model.
    """
    patterns = [pattern for pattern, _ in _PERIOD_PHRASES] + list(_SPANS) + [
        _AFTER_LAST, _PERIOD_LITERAL, _DECADE, _YEAR, _BASELINE_WORDS,
        *_SCENARIO_WORDS.values(), *_STATISTIC_WORDS.values()]
    rest, matched = text, False
    for pattern in patterns:
        rest, count = pattern.subn(" ", rest)
        matched = matched or count > 0
    words = re.findall(r"[a-z0-9']+", rest.lower().replace("’", "'"))
    return matched and all(word in _SELECTION_FILLER for word in words)
