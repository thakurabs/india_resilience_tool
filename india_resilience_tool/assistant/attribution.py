"""Per-number attribution for written replies (N2, CHG-1190).

The earlier check accepted a number when it appeared anywhere in the tool results (a bag of numbers), so a real
value given for the wrong measure or place passed: on 2026-12-20 a reply gave Bhopal's "days at or above 35 °C"
value as its days at or above 30 °C. Here each number must belong to what its sentence names.

Facts, not meaning (README "Non-negotiable"): code reads only literal anchors.
- A tool result becomes facts ``(value, measure, places)``: every number in a ranked or profile row.
- A reply is cut into segments: a sentence of prose, a list item (read with the line above the list), a table row
  (read with the table's header row and the line above the table).
- A segment strongly names a measure with every published threshold and its unit beside a word of the name ("days
  at or above 35 °C"), or with a published phrase (the name without its bracket, the bracket, a hazard label of two
  words or more). It names a place when it contains a published place name.
- A number passes when it is a threshold of a measure the segment names, a free number (counts, years, model
  counts, the user's own numbers, numbers in code-written notes), or the value of a fact whose place agrees with the
  places the segment names and whose measure is either strongly named there or mentioned by one of its specific
  words ("flood", "wet-bulb", "daytime"). When the segment names no measure, or no place, that side is not checked.
- Replayed on the 2026-12-20 phase 0 runs: 1 of 48 accepted Qwen replies flagged (Hinglish "din" for days); the
  invented model count and both Bhopal mislabels (GPT-OSS) and a computed difference (Qwen) caught. Not caught:
  values in Devanagari, and a real threshold used in an unreviewed explanation.

CHG-1193 (P0-02.4: invented drought rows "10.0 -> 10.0 months", "6.0 -> 6.0", "3.0 -> 3.0" passed):
- Value claims: a number followed by a published unit ("10.0 months", "23.4 mm"; units from the catalogue) is a
  value. It must be the value of a fact, whatever its size, and a free number of the same size does not excuse it.
  An arrow or range chain ("65.6 -> 66.4 days", "23.4-141.6 mm") shares the unit written at its end.
- Thresholds by position: a threshold passes only where it is written as one. A number with its unit passes when the
  same number and unit are in the published name or definition of a measure the segment names or mentions ("35 °C"
  in "days at or above 35 °C", "20 mm" for very heavy rain days; number words read as digits); a word-unit threshold in its "6-month" form, for any measure with that threshold; a slash list
  ("3/6/12-month") shares the last number's unit. A threshold number written elsewhere is checked like any number.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable, Optional

#: A number as the reply writes it; "5th" gives 5, "SSP2" gives nothing.
NUMBER = re.compile(r"(?<![A-Za-z0-9_.])\d+(?:,\d{3})*(?:\.\d+)?")
_DASHES = str.maketrans({"\u2010": "-", "\u2011": "-", "\u2012": "-", "\u2013": "-", "\u2014": "-", "\u2212": "-",
                         "\u202f": " ", "\u00a0": " ", "\u2009": " "})
#: Scenario names carry digits that are not values ("SSP2-4.5", "SSP5-8.5").
_SCENARIO_NAME = re.compile(r"\bssp\s*[1-5]\s*-\s*\d\.\d\b", re.IGNORECASE)
_LIST_ITEM = re.compile(r"^\s*(?:[-*\u2022]|\d+[.)])\s+")
_LIST_NUMBER = re.compile(r"^\s*\d+[.)]\s+")
_SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[A-Z*\"(])")
_TABLE_RULE = re.compile(r"^\|?[\s:|-]+\|?$")
_LABEL = re.compile(r"(?<![\w.])(\d+(?:\.\d+)?)(\s*°\s*c|\s*mm|\s*%|-[a-z]+)?")
_STOP = frozenset({"the", "of", "at", "or", "in", "a", "an", "and", "above", "below", "year", "per", "from", "with",
                   "for", "to", "on", "by", "its", "is", "share", "area"})
#: Whole-number values this small are not checked (ranks 1-3, "two", "a third"), as before, unless written with a unit.
_SMALL = 3
#: Connectors of an arrow or range chain ("a -> b", "a → b", "a-b"); the unit written last is shared. Not "to":
#: "82.5 days in 1990-2010 to 103.3 days" would join the period to the value.
_CHAIN = r"\s*(?:->|\u2192|-)\s*"


def normalise(text: str) -> str:
    """Lower case, one kind of dash and space, no Markdown emphasis, "℃" as "°c"."""
    text = (text or "").translate(_DASHES).replace("\u2103", "°c")
    return re.sub(r"[*_`]+", "", text).lower()


def close(value: float, reference: float) -> bool:
    """The tolerance of the earlier check: within 0.051, or the reference rounded to a whole number."""
    reference = abs(reference)
    return abs(value - reference) <= 0.051 or round(reference) == value


@dataclass(frozen=True)
class Fact:
    """One number in a tool result, with the measure and places it belongs to."""

    value: float
    measure: Optional[str]
    places: frozenset[str]
    label: str = ""
    #: CHG-1219: the published period the value is for ("1990-2010", "2040-2060"); None when it has none.
    period: Optional[str] = None


#: Words too common in replies to tie a number to one measure.
GENERIC = frozenset({"days", "day", "nights", "night", "heat", "rain", "rainfall", "precipitation", "temperature", "hot",
                     "warm", "year", "years", "annual", "mean", "maximum", "minimum", "highest", "lowest", "number",
                     "share", "total", "events", "event", "spell", "spells", "very", "extreme", "wet", "more", "than",
                     "index", "change", "value", "values"})


@dataclass(frozen=True)
class MeasureAnchor:
    """What names one measure in a reply (CHG-1190).

    Strong naming: every published threshold with its unit beside a word of the name ("days at or above 35 °C"),
    or a published phrase: the name without its bracket, the bracket, or a hazard label of two words or more
    ("cold nights", "longest dry spell", "daytime heat"). A weak mention is any of the name's specific words
    ("flood", "wet-bulb", "daytime"): it does not exclude other measures, it only lets a number of this measure stand
    in a sentence that strongly names another.
    """

    slug: str
    name: str
    labels: tuple[tuple[str, str], ...]
    words: frozenset[str]
    weak: frozenset[str]
    phrases: tuple[str, ...]
    #: CHG-1193: the published name texts (normalised), where a written threshold must appear with its unit.
    text: str = ""

    def named_in(self, context: str) -> bool:
        """True when ``context`` (normalised) strongly names the measure."""
        if any(re.search(_phrase_pattern(p), context) for p in self.phrases):
            return True
        # CHG-1193: thresholds without a unit ("hot spells of 6 days") name the measure only with one of its
        # specific words; "within 23 and 6 days of each other" named warm-spell days.
        return (bool(self.labels) and _any_word(context, self.words)
                and all(_has_label(context, number, unit) for number, unit in self.labels)
                and (any(unit for _, unit in self.labels) or _any_word(context, self.weak)))

    def mentioned_in(self, context: str) -> bool:
        """True when ``context`` names the measure strongly or by one of its specific words."""
        return self.named_in(context) or _any_word(context, self.weak)

    def label_values(self) -> set[float]:
        return {float(number) for number, _ in self.labels}


def _any_word(context: str, words: Iterable[str]) -> bool:
    return any(re.search(rf"(?<![\w-]){_flexible(w)}(?![\w-])", context) for w in words)


def _flexible(text: str) -> str:
    """A regex for ``text`` where a hyphen may also be a space ("wet-bulb", "wet bulb"), and a space a hyphen
    ("very-heavy rain days", CHG-1193)."""
    return re.escape(text).replace(r"\-", "[- ]?").replace(r"\ ", r"[\s-]+")


def _phrase_pattern(phrase: str) -> str:
    return rf"(?<![\w-]){_flexible(phrase)}(?![\w-])"


def _has_label(context: str, number: str, unit: str) -> bool:
    pattern = rf"(?<![\d.]){re.escape(number)}(?![\d])"
    if unit.startswith("-"):
        word = unit[1:]
        # "1-in-100-year" is also written "1-in-100 flood"; "3-month" also "3 month".
        return bool(re.search(rf"in-{re.escape(number)}(?![\d])", context)
                    or re.search(pattern + rf"\s*-?\s*{re.escape(word[:2])}", context))
    if unit:
        return bool(re.search(pattern + r"\s*" + re.escape(unit.replace(" ", "")).replace("°", r"°\s*"), context))
    return bool(re.search(pattern, context))


_NUMBER_WORDS = {"one": "1", "two": "2", "three": "3", "four": "4", "five": "5", "six": "6", "seven": "7",
                 "eight": "8", "nine": "9", "ten": "10", "eleven": "11", "twelve": "12"}


def _digits(text: str) -> str:
    """Number words as digits ("wettest five days" -> "wettest 5 days"), for threshold text only."""
    return re.sub(r"\b(" + "|".join(_NUMBER_WORDS) + r")\b", lambda m: _NUMBER_WORDS[m.group(1)], text)


def build_anchors(names: dict[str, list[str]],
                  definitions: Optional[dict[str, str]] = None) -> dict[str, MeasureAnchor]:
    """Anchors for every measure from its published name and hazard labels (``{slug: [name, hazard, ...]}``).

    Args:
        definitions: Published one-line definitions (metric cards), read only for written thresholds (CHG-1193:
            "20 mm or more" for very heavy rain days, whose short name has no number).
    """
    anchors = {}
    definitions = definitions or {}
    for slug, texts in names.items():
        text = normalise(" ".join(texts))
        words = {w.strip("-") for w in re.findall(r"[a-z][a-z-]+", text)}
        words = {w for w in words if w not in _STOP and len(w) > 2}
        labels = set()
        for match in _LABEL.finditer(text):
            number, unit = match.group(1), (match.group(2) or "").replace(" ", "")
            if float(number) <= _SMALL and float(number) == int(float(number)) and (not unit or unit == "-in"):
                continue  # "1-in-100": the 1 is not a threshold
            labels.add((number, unit))
        phrases = []
        for raw in texts:
            raw = normalise(raw)
            # The name before its threshold is a phrase too: "hot nights above 25 °c" -> "hot nights".
            lead = re.sub(r"\b(?:at or above|above|at or below|below|or more|of)\s*$", "", re.split(r"\d", raw)[0]).strip()
            for part in (re.sub(r"\([^)]*\)", " ", raw), *re.findall(r"\(([^)]*)\)", raw), lead):
                part = re.sub(r"\s+", " ", part).strip(" ,.")
                if len(part.split()) >= 2 and not re.search(r"\d", part):
                    phrases.append(part)
        anchors[slug] = MeasureAnchor(slug, texts[0], tuple(sorted(labels)), frozenset(words),
                                      frozenset(words - GENERIC), tuple(dict.fromkeys(phrases)),
                                      _digits(normalise(" ".join([*texts, definitions.get(slug, "")]))))
    return anchors


def unit_pattern(units: Iterable[str]) -> Optional[str]:
    """A regex for the published units as a reply writes them after a number (CHG-1193).

    Word units take the singular too ("1 day"); "°C" may carry a space. ``None`` when there are no units.
    """
    forms = set()
    for unit in units:
        unit = normalise(str(unit)).strip()
        if not unit:
            continue
        if re.fullmatch(r"[a-z]+", unit) and len(unit) > 2:
            forms.add(re.escape(unit.rstrip("s")) + "s?")
        else:
            forms.add(re.escape(unit).replace("°", r"°\s*"))
    if not forms:
        return None
    return "(?:" + "|".join(sorted(forms, key=len, reverse=True)) + r")(?![\w°])"


def value_claims(segment: str, units: Optional[str]) -> list[tuple[int, str, str]]:
    """(position, number, unit) for each number written as a value with a unit, chains included (CHG-1193)."""
    if not units:
        return []
    text = _SCENARIO_NAME.sub(lambda m: " " * len(m.group(0)), segment)
    number = r"(?<![a-z0-9_.])\d+(?:,\d{3})*(?:\.\d+)?"
    claims = []
    for match in re.finditer(rf"{number}(?:{_CHAIN}{number})*(?=\s*(?P<unit>{units}))", text):
        unit = re.sub(r"\s+", "", match.group("unit"))
        for part in re.finditer(number, match.group(0)):
            claims.append((match.start() + part.start(), part.group(0), unit))
    return claims


def _unit_regex(unit: str) -> str:
    """A regex for one written unit; "°c" may carry a space after the degree sign."""
    return re.escape(unit).replace("°", r"°\s*")


def _written_threshold(segment: str, position: int, token: str, unit: str, named: Iterable[MeasureAnchor],
                       word_labels: dict[str, set[float]]) -> bool:
    """True when ``token`` at ``position`` is written as a threshold (CHG-1193, thresholds by position)."""
    value = float(token.replace(",", ""))
    if unit:
        written = r"(?<![\d.])" + re.escape(token) + r"\s*" + _unit_regex(unit)
        for anchor in named:
            for match in re.finditer(r"(?<![\d.])(\d+(?:\.\d+)?)\s*" + _unit_regex(unit), anchor.text):
                if float(match.group(1)) == value and re.match(written, segment[position:]):
                    return True
        return False
    # Word units: "6-month" or "6 month" (not "6 months"), or a list sharing the last unit ("3/6/12-month",
    # "3-, 6- or 12-month").
    tail = segment[position + len(token):]
    if re.search(r"\bin[- ]$", segment[:position]) and any(value in v for v in word_labels.values()):
        return True  # "1-in-100 flood" for "1-in-100-year"
    for word, values in word_labels.items():
        if value not in values:
            continue
        if re.match(r"(?:-?\s*(?:/|,|\bor\b|\band\b)\s*\d+(?:\.\d+)?)*\s*-?\s*" + re.escape(word)
                    + r"(?!s\b)(?![a-z])", tail):
            return True
    return False


def segments(text: str) -> list[tuple[str, str]]:
    """(segment, context) pairs: prose sentences, list items with their lead line, table rows with header and title."""
    out: list[tuple[str, str]] = []
    lead = ""
    header: Optional[str] = None
    title = ""
    for raw in normalise(text).splitlines():
        line = raw.strip()
        if not line:
            header = None
            continue
        if line.startswith("|"):
            if _TABLE_RULE.match(line):
                continue
            if header is None:
                header, title = line, lead
            out.append((line, " ".join((line, header, title))))
            continue
        header = None
        if _LIST_ITEM.match(line):
            out.append((_LIST_NUMBER.sub("", line), f"{line} {lead}"))
            continue
        for sentence in _SENTENCE.split(line):
            if sentence.strip():
                out.append((sentence, sentence))
        lead = line
    return out


def code_numbers(text: str, names: Iterable[str]) -> list[float]:
    """Numbers in code-written text that may be quoted freely: measure names and scenario names removed first.

    Code-written lines name the measure ("Days at or above 35 °C."); its threshold is not a free number, or "≈ 35 °C"
    in an unrelated sentence would pass (P0-07.2).
    """
    text = (text or "").translate(_DASHES)
    for name in sorted(names, key=len, reverse=True):
        if name:
            text = text.replace(name.translate(_DASHES), " ")
    return [float(x.replace(",", "")) for x in numbers_in(text)]


def numbers_in(segment: str) -> list[str]:
    """The numbers a segment states (scenario names removed)."""
    return NUMBER.findall(_SCENARIO_NAME.sub(" ", segment))


#: CHG-1219: a published period written in a reply (dashes already normalised).
_PERIOD = re.compile(r"(?<!\d)(1990-2010|2020-2040|2040-2060|2060-2080)(?!\d)")
#: A period then its value, nothing numeric between ("1990-2010 (reference): heatwave days: 43.8").
_PERIOD_THEN_VALUE = 40
#: A value then its period ("43.8 days in 1990-2010", "80 days by 2040-2060").
_VALUE_THEN_PERIOD = re.compile(r"^\s*(?:in|by|for|during|over)?\s*$")
#: A list's lead line that is only a period: "1990-2010 (reference):", "2040-2060:".
_PERIOD_HEADING = re.compile(r"^\s*(1990-2010|2020-2040|2040-2060|2060-2080)\s*(?:\([^()\d]{0,20}\))?\s*:?\s*$")
#: The gap of a period used as a label: "1990-2010 (reference): ", "1990-2010: heatwave days: ", a table cell.
_PERIOD_LABEL_GAP = re.compile(r"^\s*(?:\([^()\d]{0,20}\))?\s*(?::\s*(?:[^\d:|]{0,30}:\s*)?|\|\s*)$")


#: CHG-1267: a multiplier written after a number ("3.1 times", "3 se 4 guna", "×3", "threefold").
_MULTIPLIER = re.compile(r"\s*(?:×|x(?![a-z])|times\b|-?fold\b|guna\b|गुना)", re.IGNORECASE)


def _unit_fits(fact: Fact, unit: str, measure_units: dict[str, str]) -> bool:
    """Whether a number written with ``unit`` can be ``fact``: its measure's unit (CHG-1219); a % change only in %,
    a multiple ("times 1990-2010") never with a unit (CHG-1267: "211 days" is not the 211 % change)."""
    if fact.label.startswith("% change"):
        return unit_key(unit) == unit_key("%")
    if fact.label.startswith("times "):
        return False
    return (fact.measure is None or fact.measure not in measure_units
            or unit_key(measure_units[fact.measure]) == unit_key(unit))


def unit_key(unit: str) -> str:
    """A written or published unit in one form for comparison: lower case, no spaces, singular; nights as days."""
    unit = re.sub(r"\s+", "", normalise(str(unit)))
    unit = unit[:-1] if re.fullmatch(r"[a-z]{3,}s", unit) else unit
    return "day" if unit == "night" else unit


def period_pairs(segment: str) -> dict[int, str]:
    """The period each number of ``segment`` is written with, by position (CHG-1219).

    Two forms only. A value then its period: "43.8 days in 1990-2010", "80 days by 2040-2060". A period used as a
    label, then its value with a colon or a table bar between and no other number: "1990-2010 (reference): heatwave
    days: 43.8", "| 2040-2060 | 207.3". A sentence that merely names a period ("80 days by 2040-2060, up from 50")
    pairs the 80, not the 50; "from 50 days in 1990-2010 to 80 days by 2060-2080" pairs each with its own period.
    """
    text = _SCENARIO_NAME.sub(lambda m: " " * len(m.group(0)), segment)
    periods = [(m.start(), m.end(), m.group(1)) for m in _PERIOD.finditer(text)]
    if not periods:
        return {}
    inside = [(a, b) for a, b, _ in periods]
    numbers = [(m.start(), m.end()) for m in NUMBER.finditer(text)
               if not any(a <= m.start() < b for a, b in inside)]
    pairs: dict[int, str] = {}
    for start, _, period in periods:  # a value then its period
        before = [n for n in numbers if n[1] <= start]
        if before:
            gap = text[before[-1][1]:start]
            unit_then_gap = re.sub(r"^\s*[a-z°%]*", "", gap, count=1)  # the unit written after the number
            if _VALUE_THEN_PERIOD.match(unit_then_gap) and not re.search(r"\d", gap):
                pairs.setdefault(before[-1][0], period)
    for _, end, period in periods:  # a period as a label, then its value
        after = [n for n in numbers if n[0] >= end and n[0] - end <= _PERIOD_THEN_VALUE]
        if after and after[0][0] not in pairs:
            gap = text[end:after[0][0]]
            if _PERIOD_LABEL_GAP.match(gap):
                pairs[after[0][0]] = period
    return pairs


def attribution_errors(text: str, facts: Iterable[Fact], free: Iterable[float],
                       anchors: dict[str, MeasureAnchor],
                       units: Iterable[str] = (), *,
                       measure_units: Optional[dict[str, str]] = None,
                       quoted: Iterable[tuple[float, str]] = ()) -> tuple[list[str], list[str]]:
    """(numbers that fail, one message per failure) for a written reply.

    Args:
        units: The published units (catalogue); a number written with one is a value claim (CHG-1193).
        measure_units: Each measure's published unit. CHG-1219: a value claim's unit must be its measure's unit
            ("84 days" is not the value of a measure published in mm).
        quoted: (value, unit) pairs written in reviewed texts returned in the conversation (CHG-1222); such a
            pair passes as written.
    """
    facts = list(facts)
    free = list(free)
    unit_re = unit_pattern(units)
    reviewed = {(round(v, 6), u) for v, u in quoted}
    word_labels: dict[str, set[float]] = {}
    for anchor in anchors.values():
        for number, unit in anchor.labels:
            if unit.startswith("-") and unit != "-in":
                word_labels.setdefault(unit[1:], set()).add(float(number))
    places = sorted({p for f in facts for p in f.places if p}, key=len, reverse=True)
    bad: list[str] = []
    messages: list[str] = []
    for segment, context in segments(text):
        named_measures = {slug for slug, anchor in anchors.items() if anchor.named_in(context)}
        # A written threshold may belong to a measure the segment names or mentions ("heavy rain days (20 mm or
        # more)" for very heavy rain days).
        named = [anchor for anchor in anchors.values() if anchor.mentioned_in(context)]
        named_places = {p for p in places if re.search(rf"(?<!\w){re.escape(p)}(?!\w)", context)}
        claims = {position: unit for position, _, unit in value_claims(segment, unit_re)}
        paired = period_pairs(segment) if not segment.lstrip().startswith("|") or "period" in context else {}
        own = segment.strip()
        lead = context[context.find(own) + len(own):] if own and own in context else ""
        heading = (_PERIOD_HEADING.match(lead) if lead.strip() and not own.startswith("|")
                   and not _PERIOD.search(segment) else None)
        if heading:  # a list under a heading that is only a period ("1990-2010 (reference):")
            for match in NUMBER.finditer(_SCENARIO_NAME.sub(lambda m: " " * len(m.group(0)), segment)):
                paired.setdefault(match.start(), heading.group(1))
        scrubbed = _SCENARIO_NAME.sub(lambda m: " " * len(m.group(0)), segment)
        for match in NUMBER.finditer(scrubbed):
            token, position = match.group(0), match.start()
            value = float(token.replace(",", ""))
            unit = claims.get(position)
            if unit is not None:
                # A value claim: a threshold written as one, or the value of a fact (no size or free exemption).
                if _written_threshold(segment, position, token, unit, named, word_labels):
                    continue
                # CHG-1222: a quantity written in a reviewed text the conversation returned ("3, 6 or 12 months" in
                # the SPI record) is that text's, not a measure's value.
                if (round(value, 6), unit) in reviewed:
                    continue
            else:
                if value <= _SMALL and value == int(value):
                    continue
                # A threshold's own unit counts even when no published measure is in that unit ("35 °C" with only
                # day counts in the catalogue).
                written = re.match(r"\s*(°\s*c|mm|%)(?![\w°])", scrubbed[match.end():])
                if _written_threshold(segment, position, token,
                                      re.sub(r"\s+", "", written.group(1)) if written else "", named, word_labels):
                    continue
                # CHG-1212: a free number passes only as written. The rounding tolerance of ``close`` is for tool
                # values; on free numbers it let a free 0.65 (a threshold in a note) pass 0.6 and 0.7 for any place.
                if any(abs(value - abs(a)) <= 1e-6 for a in free):
                    continue
            candidates = [f for f in facts if close(value, f.value)]
            if unit is None:
                # CHG-1267: a bare number is a % change only if written with %, and a multiple only if followed by
                # a multiplier ("3.1 times", "3-4 guna"); otherwise "(+9.4)", a change in days, matched a ×9.4.
                multiplier = bool(_MULTIPLIER.match(scrubbed[match.end():]))
                candidates = [f for f in candidates if not f.label.startswith("% change")
                              and (multiplier or not f.label.startswith("times "))]
            if not candidates:
                bad.append(token)
                messages.append(f"{token} {unit} is not in any tool result." if unit
                                else f"{token} is not in any tool result.")
                continue
            # CHG-1219 (C1b): a number written next to a period must be a value for that period.
            period = paired.get(position)
            if period is not None:
                same = [f for f in candidates if f.period in (None, period)]
                if not same:
                    bad.append(token)
                    messages.append(f"{token} is a value for {candidates[0].period}, not for {period}: "
                                    f"\"{segment.strip()[:90]}\".")
                    continue
                candidates = same
            # CHG-1219 (C1a): a number written with a unit must be a value of a measure published in that unit.
            if unit is not None and measure_units:
                fitting = [f for f in candidates if _unit_fits(f, unit, measure_units)]
                if not fitting:
                    owner = candidates[0]
                    what = anchors[owner.measure].name if owner.measure in anchors else "its measure"
                    bad.append(token)
                    messages.append(f"{token} {unit}: {token} is a value of {what}, which is in "
                                    f"{measure_units[owner.measure]}, not {unit}.")
                    continue
                candidates = fitting
            if any((not named_measures or f.measure is None or f.measure in named_measures
                    or (f.measure in anchors and anchors[f.measure].mentioned_in(context)))
                   and (not named_places or not f.places or f.places & named_places) for f in candidates):
                continue
            bad.append(token)
            owner = candidates[0]
            where = ", ".join(sorted(owner.places)) or "another result"
            what = anchors[owner.measure].name if owner.measure in anchors else "another measure"
            messages.append(f"{token} is the value of {what} for {where}, not of what this sentence names: "
                            f"\"{segment.strip()[:90]}\".")
    return bad, messages
