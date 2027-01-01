"""Write-ups written by code from tool results: board note, memo, citizen card (phase 1 B6, CHG-1224).

Formats approved by the user on 2026-12-23 (``assistant/design_b6_write_up.md``): English only; ordering sentences
read off the table are kept; source line "India Resilience Tool, developed by the Foundation for Resilience
Actions" with the Technical Guidance Note citation. Every number comes from the series passed in (published values
returned by the agent's tools); the sentences are fixed templates, never model prose. No recommendation, combined
score or choice between places is ever written.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from functools import partial
from typing import Iterable, Optional

from india_resilience_tool.assistant.operations import decimals
from india_resilience_tool.assistant.about import TGN_URL
from india_resilience_tool.assistant.attribution import plain_line

#: C3 (user decision 2026-12-21): scenario words first, the code in brackets.
SCENARIO_WORDS = {"ssp245": "intermediate emissions (SSP2-4.5)", "ssp585": "very high emissions (SSP5-8.5)"}
REFERENCE = "1990-2010"
SOURCE = "India Resilience Tool, developed by the Foundation for Resilience Actions"
#: What a user may have asked for that IRT does not publish (``about.RECORDS['not_published']``), as code words.
NOT_PUBLISHED = {
    "groundwater": "IRT publishes no groundwater or water-supply measure.",
    "landslides": "IRT publishes no landslide measure.",
    "observed_weather": "IRT holds no observed weather records.",
    "risk_score": "IRT gives no overall or combined risk score.",
    "below_block": "IRT has no values below block level.",
    "after_2080": "IRT's projections end with 2060-2080.",
}
_NUMBER_WORDS = {2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven", 8: "eight", 9: "nine", 10: "ten"}


@dataclass
class Series:
    """One measure at one place: published values by period and the change from 1990-2010."""

    name: str
    units: str
    values: dict[str, float]
    changes: dict[str, float] = field(default_factory=dict)
    models: dict[str, str] = field(default_factory=dict)
    lower_is_worse: bool = False
    drought: bool = False
    #: CHG-1327: a limit of the measure that must travel with a pasted note (``catalogue.WRITE_UP_LIMITS``).
    limit: str = ""


@dataclass
class PlaceSeries:
    """A place as the write-up names it (``label`` in tables, ``short`` in sentences) and its series by measure."""

    label: str
    short: str
    series: list[Series]
    is_site: bool = False
    #: CHG-1263: a district whose own blocks are also in the write-up; it is left out of the ordering sentence.
    holds_listed_blocks: bool = False
    is_block: bool = False


def without_copies(text: str, documents: Iterable[str]) -> str:
    """A reply without a pasted copy of a write-up that code shows itself (CHG-1224; before the checks, CHG-1320).

    The copy runs from the write-up's title, or from the first of three or more copied lines, to the last copied line.
    What the model wrote around it stays ("What you still need to check yourselves ..."). When nothing but the title
    is copied, the text under it is the model's own version of the write-up and goes with it.
    """
    lines = (text or "").splitlines()
    for document in documents:
        own = [plain_line(line) for line in document.splitlines() if re.search(r"\w", line)]
        plain = [plain_line(line) for line in lines]
        copied = [i for i, line in enumerate(plain) if line in own]
        title = next((i for i in copied if plain[i] == own[0]), None)
        if title is None and len(copied) < 3:
            continue
        start, end = copied[0] if title is None else title, copied[-1]
        filled = [i for i, line in enumerate(lines) if re.search(r"\w", line)]
        if title is None:  # the model's own heading over the copied block
            above = max((i for i in filled if i < start), default=None)
            if above is not None and re.fullmatch(r"\s*(?:#+\s.*|\*\*[^*]+\*\*:?)\s*", lines[above]):
                start = above
        elif end == title:
            end = len(lines) - 1
        below = min((i for i in filled if i > end), default=None)
        if below is not None and plain[below].startswith(plain_line(f"Source: {SOURCE}")):
            end = below  # its source line, reworded
        before = lines[:max((i + 1 for i in filled if i < start), default=0)]
        after = lines[min((i for i in filled if i > end), default=len(lines)):]
        lines = [*before, *([""] if before and after else []), *after]
    return "\n".join(lines).strip()


def _num(value: float, units: str = "") -> str:
    return f"{value:.{decimals(units)}f}".replace("-", "−")


def _signed(value: float, units: str = "") -> str:
    return ("+" if value >= 0 else "−") + f"{abs(value):.{decimals(units)}f}"


def _per_year(units: str) -> str:
    return "days a year" if units == "days" else units


def _lower_first(text: str) -> str:
    return text[:1].lower() + text[1:] if text[:1].isupper() and not text[:2].isupper() else text


def _plural(name: str) -> bool:
    """Whether a measure name is a plural count ("Heat-stress days ...") for verb agreement."""
    return any(w in name.lower().split() for w in ("days", "nights", "events", "months"))


def _count(n: int) -> str:
    return _NUMBER_WORDS.get(n, str(n))


def _all_places(n: int) -> str:
    return "both places" if n == 2 else f"all {_count(n)} places"


def _span(low: float, high: float, show) -> str:
    """"by between 22.5 and 44.5", or "by 34.7" when the two ends are the same as shown (CHG-1327)."""
    return f"by {show(low)}" if show(low) == show(high) else f"by between {show(low)} and {show(high)}"


def _names(names: list[str]) -> str:
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


def _leaders(items: list[tuple[str, float]], unit: str, show) -> str:
    """Every place at the top value as shown, so a tie is never given to one place (CHG-1263)."""
    best = max(v for _, v in items)
    names = [name for name, v in items if show(v) == show(best)]
    return f"{_names(names)} ({show(best)} {unit}{' each' if len(names) > 1 else ''})"


def _direction(series: Iterable[Series]) -> str:
    """The sentence for the measures where a lower value is worse, as the replies word it (CHG-1217); "" for none."""
    names = [_lower_first(s.name) for s in series if s.lower_is_worse]
    return f"For {_names(names)}, a lower value means more of the hazard." if names else ""


def rank_line(what: str, measure: str, values: list[tuple[str, float]], *, lowest_first: bool = False,
              spread: Optional[str] = None, units: str = "") -> str:
    """Places in rank order on one line: "**Blocks, 2040-2060: hot nights, highest first:** 1. Bisanda (144.6); ...".

    Places equal as shown share a number, as in the ranking tool (CHG-1327: a memo numbered ties 2, 3).
    """
    ordered = sorted(values, key=lambda item: round(item[1], decimals(units)), reverse=not lowest_first)
    shown = [round(value, decimals(units)) for _, value in ordered]
    listed = "; ".join(f"{shown.index(round(value, decimals(units))) + 1}. {name} ({_num(value, units)})" for name, value in ordered)
    return (f"**{what}: {_lower_first(measure)}, {'lowest' if lowest_first else 'highest'} first:** {listed}."
            + (f" {spread}" if spread else ""))


def source_line(sections: list[str], *, method: bool = True) -> str:
    """The approved source line; with ``method`` it cites the Technical Guidance Note sections."""
    if not method or not sections:
        return f"Source: {SOURCE} ({TGN_URL})."
    marks = ", ".join(f"§{s}" if s[0].isdigit() else s for s in dict.fromkeys(sections))
    return f"Source: {SOURCE}; method in IRT's Technical Guidance Note, {marks} ({TGN_URL})."


def _screening(places: list[PlaceSeries], scenario: str, period: str) -> list[str]:
    """The paragraph and the table of a board note for one scenario."""
    n = len(places)
    sentences = []
    for i, first in enumerate(places[0].series):
        changes = [(p.short, p.series[i].changes[period], p.series[i].values[period]) for p in places]
        values = [c for _, c, _ in changes]
        unit = _per_year(first.units)
        num, signed = partial(_num, units=first.units), partial(_signed, units=first.units)
        name = _lower_first(first.name)
        lead = (f"Under {SCENARIO_WORDS.get(scenario, scenario)}, by {period} compared with {REFERENCE}, "
                if i == 0 else "")
        if all(v > 0 for v in values):
            verb = "rise" if _plural(first.name) else "rises"
            text = f"{name} {verb} at {_all_places(n)}, {_span(min(values), max(values), num)} {unit}."
        elif all(v < 0 for v in values):
            text = (f"{name} {'fall' if _plural(first.name) else 'falls'} at {_all_places(n)}, "
                    f"{_span(abs(max(values)), abs(min(values)), num)} {unit}.")
        elif {signed(v) for v in values} == {signed(0.0)}:  # "changes by between +0.0 and +0.0 ratio" (CHG-1327)
            text = f"{name} {'stay' if _plural(first.name) else 'stays'} the same, to {'two decimals' if decimals(first.units) > 1 else 'one decimal'}, at {_all_places(n)}."
        else:
            text = (f"{name} {'change' if _plural(first.name) else 'changes'} {_span(min(values), max(values), signed)} "
                    f"{unit} across the {_count(n)} places.")
        sentence = lead + (text if lead else text[:1].upper() + text[1:])
        ordered = [c for c, p in zip(changes, places) if not p.holds_listed_blocks]
        if all(v > 0 for v in values) and len(ordered) > 1:  # as approved: only when every place rises
            # CHG-1263: ties are all named; a district listed with its own blocks is not ordered against them (g1q
            # PD-03: "the largest increase is at Banda" beside Banda's blocks, three places tied at +11.2).
            left_out = [p.short for p in places if p.holds_listed_blocks]
            if not left_out:
                among = "The"
            elif all(p.is_block for p in places if not p.holds_listed_blocks):
                among = f"Among the {_count(len(ordered))} blocks, the"
            else:
                among = f"Leaving out {_names(left_out)}, whose blocks are also listed, the"
            sentence += (f" {among} largest increase is at {_leaders([(c[0], c[1]) for c in ordered], unit, signed)};"
                         f" the highest level is at {_leaders([(c[0], c[2]) for c in ordered], unit, num)}.")
        sentences.append(sentence)
    header = ["Place"] + [f"{s.name} ({s.units}): {REFERENCE} → {period}" for s in places[0].series]
    rows = [[p.label] + [f"{_num(s.values[REFERENCE], s.units)} → {_num(s.values[period], s.units)} "
                         f"({_signed(s.changes[period], s.units)})"
                         for s in p.series] for p in places]
    return [" ".join(sentences), "", "| " + " | ".join(header) + " |", "|" + "---|" * len(header),
            *("| " + " | ".join(r) + " |" for r in rows)]


def _rank_order(places: list[PlaceSeries], period: str) -> list[str]:
    """The places of a board note in rank order, one line per measure, from the values in its table (CHG-1327). A
    district listed with its own blocks is not ranked against them (CHG-1263)."""
    ranked = [p for p in places if not p.holds_listed_blocks]
    if len(ranked) < 2:
        return []
    what = f"{'Blocks' if all(p.is_block for p in ranked) else 'Rank order'}, {period}"
    return [line for i, s in enumerate(places[0].series) for line in (
        "", rank_line(what, s.name, [(p.short, p.series[i].values[period]) for p in ranked],
                      lowest_first=s.lower_is_worse, units=s.units))]


def board_note(title: str, parts: dict[str, list[PlaceSeries]], period: str, sections: list[str],
               not_published: Iterable[str] = (), *, ranking: bool = False) -> str:
    """One paragraph and one small table for each scenario in ``parts`` (one, or both since CHG-1327), with the places
    in rank order when asked, then three caveat lines and the source line."""
    body = [line for scenario, places in parts.items() for line in (
        "", *_screening(places, scenario, period), *(_rank_order(places, period) if ranking else []))]
    places = next(iter(parts.values()))
    series = places[0].series
    where = ("the block containing each site" if any(p.is_site for p in places) else "each district or block")
    extra = " ".join([*(["Drought and dry-spell measures are rainfall-based."] if any(s.drought for s in series) else []),
                      *filter(None, [_direction(series), *(s.limit for s in series)]),
                      *(NOT_PUBLISHED[k] for k in not_published if k in NOT_PUBLISHED)])
    caveats = ["These are climate hazard measures, not a risk score; they do not include exposure or vulnerability.",
               f"Values are averages for {where}, from climate-model projections (median of the models), not "
               "observations." + (f" {extra}" if extra else ""),
               source_line(sections)]
    return "\n".join([f"**{title}**", *body, "", *(f"- {c}" for c in caveats)])


def memo(title: str, parts: dict[str, PlaceSeries], sections: list[str], rankings: Optional[dict[str, str]] = None,
         not_published: Iterable[str] = ()) -> str:
    """Heading, purpose, then for each scenario in ``parts`` a period table for the place and an optional block ranking
    (``rankings``: a ``rank_line`` by scenario), what it does not cover, source."""
    place = next(iter(parts.values()))
    lines = [f"**{title}**", "", f"*Purpose:* the projected change in {_lower_first(place.series[0].name)} in {place.label}, "
                                 "from the India Resilience Tool."]
    for scenario, own in parts.items():
        s = own.series[0]
        # CHG-1327: blocks and the longest-drought measures have no model counts; the column was shown empty.
        counts = [" Models showing an increase |"] if any(s.models.values()) else []
        lines += ["", f"**{own.short}:** {_lower_first(s.name)}, {SCENARIO_WORDS.get(scenario, scenario)}"
                  + ("; a lower value means more of the hazard" if s.lower_is_worse else ""), "",
                  f"| Period | {s.units.capitalize()} | Change from {REFERENCE} |" + "".join(counts),
                  "|---|---|---|" + "---|" * len(counts)]
        for p, value in s.values.items():
            row = (f"| {REFERENCE} (reference) | {_num(value, s.units)} | |" if p == REFERENCE else
                   f"| {p} | {_num(value, s.units)} | {_signed(s.changes[p], s.units)} |")
            if counts:
                row += f" {s.models[p]} |" if s.models.get(p) else " |"
            lines.append(row)
        if rankings and rankings.get(scenario):
            lines += ["", rankings[scenario]]
    cover = ("observed weather, what will happen in a particular year, and plan actions or advice; IRT measures "
             "hazards, not risk.")
    extra = " ".join([*filter(None, [place.series[0].limit]),
                      *(NOT_PUBLISHED[k] for k in not_published if k in NOT_PUBLISHED)])
    lines += ["", f"**What this does not cover:** {cover}" + (f" {extra}" if extra else ""), "",
              f"*{source_line(sections)}* Values are climate-model projections (median of the models)."]
    return "\n".join(lines)


def _card_bullets(place: PlaceSeries, period: str) -> list[str]:
    """One plain sentence for each measure of a citizen card."""
    bullets = []
    for s in place.series:
        ref, fut, change = s.values[REFERENCE], s.values[period], s.changes[period]
        unit = "days a year" if s.units == "days" else s.units
        # CHG-1327: whole numbers said "about 2 months, up from about 2 (+0)" and gave an aridity ratio of 0.6 as 1.
        small = min(abs(ref), abs(fut)) < 10

        def about(value: float) -> str:
            return _num(value, s.units) if small else f"{value:.0f}".replace("-", "−")

        models = s.models.get(period, "")
        agree = ""
        if models and " of " in models:
            k, total = (int(x) for x in models.split(" of "))
            agree = (f" The models are split ({models} show an increase)." if 0.25 <= k / total <= 0.75
                     else f" {k} of {total} climate models show an increase." if k / total > 0.75
                     else f" Only {k} of {total} climate models show an increase." if k
                     else f" None of the {total} climate models shows an increase.")
        agree += " A lower value means more of the hazard." if s.lower_is_worse else ""
        if ref and abs(change) / abs(ref) < 0.05:
            bullets.append(f"{s.name} {'stay' if _plural(s.name) else 'stays'} about the same: about {about(fut)} {unit} by {period}, against {about(ref)} in "
                           f"{REFERENCE}.{agree}")
        else:
            word = "up" if change > 0 else "down"
            bullets.append(f"{s.name} {'are' if _plural(s.name) else 'is'} projected to be about {about(fut)} {unit} by {period}, {word} from about "
                           f"{about(ref)} in {REFERENCE} ({'+' if change > 0 else '−'}{about(abs(change))}).{agree}")
    return bullets


def citizen_card(title: str, parts: dict[str, PlaceSeries], period: str, not_published: Iterable[str] = ()) -> str:
    """Three or four plain bullets, for each scenario in ``parts``, what the card cannot tell, and the source line. No
    tables, no codes."""
    place = next(iter(parts.values()))
    bullets: list[str] = []
    for scenario, own in parts.items():
        words = SCENARIO_WORDS.get(scenario, scenario)
        sentences = _card_bullets(own, period)
        bullets += [f"Under {words}: {_lower_first(b)}" for b in sentences] if len(parts) > 1 else sentences
    bullets.append(f"These figures are for the whole of {place.label}"
                   + ("." if len(parts) > 1 else f", under {SCENARIO_WORDS.get(next(iter(parts)), next(iter(parts)))}."))
    cannot = ("what will happen in any particular year, conditions on your own street or plot, or what you should "
              "decide.")
    extra = " ".join([*filter(None, (s.limit for s in place.series)),
                      *(NOT_PUBLISHED[k] for k in not_published if k in NOT_PUBLISHED)])
    return "\n".join([f"**{title}**", "", *(f"- {b}" for b in bullets), "",
                      f"**What this cannot tell you:** {cannot}" + (f" {extra}" if extra else ""), "",
                      f"*{source_line([], method=False)}*"])
