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
from typing import Iterable, Optional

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


def _num(value: float) -> str:
    return f"{value:.1f}".replace("-", "−")


def _signed(value: float) -> str:
    return ("+" if value >= 0 else "−") + f"{abs(value):.1f}"


def _per_year(units: str) -> str:
    return "days a year" if units == "days" else units


def _lower_first(text: str) -> str:
    return text[:1].lower() + text[1:] if text[:1].isupper() and not text[:2].isupper() else text


def _plural(name: str) -> bool:
    """Whether a measure name is a plural count ("Heat-stress days ...") for verb agreement."""
    return any(w in name.lower().split() for w in ("days", "nights", "events", "months"))


def _count(n: int) -> str:
    return _NUMBER_WORDS.get(n, str(n))


def _names(names: list[str]) -> str:
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


def _leaders(items: list[tuple[str, float]], unit: str, show) -> str:
    """Every place at the top value as shown (one decimal), so a tie is never given to one place (CHG-1263)."""
    best = max(round(v, 1) for _, v in items)
    names = [name for name, v in items if round(v, 1) == best]
    return f"{_names(names)} ({show(best)} {unit}{' each' if len(names) > 1 else ''})"


def source_line(sections: list[str], *, method: bool = True) -> str:
    """The approved source line; with ``method`` it cites the Technical Guidance Note sections."""
    if not method or not sections:
        return f"Source: {SOURCE} ({TGN_URL})."
    marks = ", ".join(f"§{s}" if s[0].isdigit() else s for s in dict.fromkeys(sections))
    return f"Source: {SOURCE}; method in IRT's Technical Guidance Note, {marks} ({TGN_URL})."


def board_note(title: str, places: list[PlaceSeries], scenario: str, period: str, sections: list[str],
               not_published: list[str] = ()) -> str:
    """One paragraph, one small table, three caveat lines and the source line."""
    n = len(places)
    sentences = []
    for i, first in enumerate(places[0].series):
        changes = [(p.short, p.series[i].changes[period], p.series[i].values[period]) for p in places]
        values = [c for _, c, _ in changes]
        unit = _per_year(first.units)
        name = _lower_first(first.name)
        lead = (f"Under {SCENARIO_WORDS.get(scenario, scenario)}, by {period} compared with {REFERENCE}, "
                if i == 0 else "")
        if all(v > 0 for v in values):
            verb = "rise" if _plural(first.name) else "rises"
            text = f"{name} {verb} at all {_count(n)} places, by between {_num(min(values))} and {_num(max(values))} {unit}."
        elif all(v < 0 for v in values):
            text = (f"{name} {'fall' if _plural(first.name) else 'falls'} at all {_count(n)} places, by between {_num(abs(max(values)))} and "
                    f"{_num(abs(min(values)))} {unit}.")
        else:
            text = (f"{name} {'change' if _plural(first.name) else 'changes'} by between {_signed(min(values))} and {_signed(max(values))} {unit} across the "
                    f"{_count(n)} places.")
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
            sentence += (f" {among} largest increase is at {_leaders([(c[0], c[1]) for c in ordered], unit, _signed)};"
                         f" the highest level is at {_leaders([(c[0], c[2]) for c in ordered], unit, _num)}.")
        sentences.append(sentence)
    header = ["Place"] + [f"{s.name} ({s.units}): {REFERENCE} → {period}" for s in places[0].series]
    rows = [[p.label] + [f"{_num(s.values[REFERENCE])} → {_num(s.values[period])} ({_signed(s.changes[period])})"
                         for s in p.series] for p in places]
    table = "\n".join(["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
                      + ["| " + " | ".join(r) + " |" for r in rows])
    where = ("the block containing each site" if any(p.is_site for p in places) else "each district or block")
    extra = " ".join([*(["Drought and dry-spell measures are rainfall-based."] if any(s.drought for s in places[0].series)
                        else []), *(NOT_PUBLISHED[k] for k in not_published if k in NOT_PUBLISHED)])
    caveats = ["These are climate hazard measures, not a risk score; they do not include exposure or vulnerability.",
               f"Values are averages for {where}, from climate-model projections (median of the models), not "
               "observations." + (f" {extra}" if extra else ""),
               source_line(sections)]
    return "\n".join([f"**{title}**", "", " ".join(sentences), "", table, "", *(f"- {c}" for c in caveats)])


def memo(title: str, place: PlaceSeries, scenario: str, period: str, sections: list[str],
         ranking: Optional[tuple[str, list[tuple[str, float]], Optional[str]]] = None,
         not_published: list[str] = ()) -> str:
    """Heading, purpose, a period table for the place, an optional block ranking, what it does not cover, source.

    ``ranking`` is (heading, [(block, value)], spread sentence or None), in the tool's order.
    """
    s = place.series[0]
    lines = [f"**{title}**", "",
             f"*Purpose:* the projected change in {_lower_first(s.name)} in {place.label}, from the India "
             "Resilience Tool.", "",
             f"**{place.short}:** {_lower_first(s.name)}, {SCENARIO_WORDS.get(scenario, scenario)}", "",
             f"| Period | {s.units.capitalize()} | Change from {REFERENCE} | Models showing an increase |",
             "|---|---|---|---|"]
    for p, value in s.values.items():
        if p == REFERENCE:
            lines.append(f"| {REFERENCE} (reference) | {_num(value)} | | |")
        else:
            lines.append(f"| {p} | {_num(value)} | {_signed(s.changes[p])} | {s.models.get(p, '')} |")
    if ranking:
        heading, ranked, spread = ranking
        listed = "; ".join(f"{i}. {name} ({_num(value)})" for i, (name, value) in enumerate(ranked, start=1))
        lines += ["", f"**{heading}:** {listed}." + (f" {spread}" if spread else "")]
    cover = ("observed weather, what will happen in a particular year, and plan actions or advice; IRT measures "
             "hazards, not risk.")
    extra = " ".join(NOT_PUBLISHED[k] for k in not_published if k in NOT_PUBLISHED)
    lines += ["", f"**What this does not cover:** {cover}" + (f" {extra}" if extra else ""), "",
              f"*{source_line(sections)}* Values are climate-model projections (median of the models)."]
    return "\n".join(lines)


def citizen_card(title: str, place: PlaceSeries, scenario: str, period: str, not_published: list[str] = ()) -> str:
    """Three or four plain bullets, what the card cannot tell, and the source line. No tables, no codes."""
    bullets = []
    for s in place.series:
        ref, fut, change = s.values[REFERENCE], s.values[period], s.changes[period]
        unit = "days a year" if s.units == "days" else s.units
        models = s.models.get(period, "")
        agree = ""
        if models and " of " in models:
            k, total = (int(x) for x in models.split(" of "))
            agree = (f" The models are split ({models} show an increase)." if 0.25 <= k / total <= 0.75
                     else f" {k} of {total} climate models show an increase." if k / total > 0.75
                     else f" Only {k} of {total} climate models show an increase.")
        if ref and abs(change) / abs(ref) < 0.05:
            bullets.append(f"{s.name} {'stay' if _plural(s.name) else 'stays'} about the same: about {fut:.0f} {unit} by {period}, against {ref:.0f} in "
                           f"{REFERENCE}.{agree}")
        else:
            word = "up" if change > 0 else "down"
            bullets.append(f"{s.name} {'are' if _plural(s.name) else 'is'} projected to be about {fut:.0f} {unit} by {period}, {word} from about "
                           f"{ref:.0f} in {REFERENCE} ({'+' if change > 0 else '−'}{abs(change):.0f}).{agree}")
    bullets.append(f"These figures are for the whole of {place.label}, under {SCENARIO_WORDS.get(scenario, scenario)}.")
    cannot = ("what will happen in any particular year, conditions on your own street or plot, or what you should "
              "decide.")
    extra = " ".join(NOT_PUBLISHED[k] for k in not_published if k in NOT_PUBLISHED)
    return "\n".join([f"**{title}**", "", *(f"- {b}" for b in bullets), "",
                      f"**What this cannot tell you:** {cannot}" + (f" {extra}" if extra else ""), "",
                      f"*{source_line([], method=False)}*"])
