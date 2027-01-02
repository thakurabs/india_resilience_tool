"""Per-number attribution for written replies (N2, CHG-1190).

The earlier check accepted a number when it appeared anywhere in the tool results (a bag of numbers), so a real
value given for the wrong measure or place passed: on 2026-12-20 a reply gave Bhopal's "days at or above 35 °C"
value as its days at or above 30 °C. Here each number must belong to what its sentence names.

Facts, not meaning (README "Non-negotiable"): code reads only literal anchors.
- A tool result becomes facts ``(value, measure, places)``: every number in a ranked or profile row.
- A reply is cut into segments: a paragraph of prose, a list item (read with the line above the list), a table row
  (read with the table's header row and the line above the table). A paragraph is judged whole: names often come
  after the number (one sentence at a time, 4 correct recorded replies were refused, measured 2026-12-30).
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

CHG-1320 (review B6: 68% of 244 refused drafts held only correct numbers). Still facts only; each rule was measured on
1,534 recorded texts and with 3,500 planted errors:
- Lines and sentences copied from a write-up code wrote in this conversation (``written``) are not checked again.
- A published °C cutoff of a measure in use passes in any language ("35 °C ya upar ke din") when the segment names no
  measure with values or a cutoff in °C, and not as part of a range. Not in days ("5 days" is a count) or mm ("20 mm
  heavier" is a change).
- "Hosur floods far less (3.9 % vs 13.4 %)": the second number may be another place's value of the same measure and
  period when the first is the value of the only place named.
- A row's or list's own running number, the tools' limits as written ("2-5 places"), both ends of a range of multiples
  ("3.1 se 3.8 guna") and millimetres written in cm are read as what they are.
- A number written with decimals is never a rounded whole number ("97.0" is not 96.5); a half rounds either way.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

#: A number as the reply writes it; "5th" gives 5, "SSP2" gives nothing.
NUMBER = re.compile(r"(?<![A-Za-z0-9_.])\d+(?:,\d{3})*(?:\.\d+)?")
_DASHES = str.maketrans({"\u2010": "-", "\u2011": "-", "\u2012": "-", "\u2013": "-", "\u2014": "-", "\u2212": "-",
                         "\u202f": " ", "\u00a0": " ", "\u2009": " "})
#: Scenario names carry digits that are not values ("SSP2-4.5", "SSP5-8.5").
_SCENARIO_NAME = re.compile(r"\bssp\s*[1-5]\s*-\s*\d\.\d\b", re.IGNORECASE)
_LIST_ITEM = re.compile(r"^\s*(?:[-*\u2022]|\d+[.)])\s+")
_LIST_NUMBER = re.compile(r"^\s*\d+[.)]\s+")
#: Where a write-up's sentences end, on its own capitals (a normalised text has none).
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


def close(value: float, reference: float, whole: bool = True) -> bool:
    """Within 0.051 or, for a number written without decimals (``whole``), the reference rounded to a whole number.

    A half rounds either way (CHG-1320): 58.5 is written 59 as often as 58, the only one Python's ``round`` gives.
    """
    reference = abs(reference)
    return abs(value - reference) <= 0.051 or (
        whole and value in (round(reference), math.floor(reference + 0.5)))


def _close_to(token: str, fact: "Fact", measure_units: Optional[dict[str, str]]) -> bool:
    """``close`` for a number as written and a fact. A ratio is given with two decimals (CHG-1344, review B42), so a number
    written with two must agree to the second: 0.65 is not 0.62. One decimal is still its rounded value."""
    value = float(token.replace(",", ""))
    if re.search(r"\.\d\d", token) and unit_key((measure_units or {}).get(fact.measure or "", "")) == "ratio":
        return abs(value - abs(fact.value)) <= 0.0051
    return close(value, fact.value, "." not in token)


@dataclass(frozen=True)
class Fact:
    """One number in a tool result, with the measure and places it belongs to."""

    value: float
    measure: Optional[str]
    places: frozenset[str]
    label: str = ""
    #: CHG-1219: the published period the value is for ("1990-2010", "2040-2060"); None when it has none.
    period: Optional[str] = None


@dataclass(frozen=True)
class Group:
    """The values of one measure and column for the places one tool result listed (CHG-1357, speed rank 2).

    A range over them and a count of places sharing one of them are facts of the result, accepted only as pairs (``_group_pair``):
    as loose facts of the measure they would pass beside any place.
    """

    measure: Optional[str]
    values: tuple[float, ...]
    #: The names of the place each value belongs to, in the same order (empty in states saved without them).
    places: tuple[frozenset[str], ...] = ()


#: CHG-1357: two numbers written as a range ("22.5 to 44.5", "173.7-207.3", "between 22.5 and 44.5", "22.5 se 44.5").
_RANGE = re.compile(r"(?<![\d.,])(\d[\d,]*(?:\.\d+)?)\s*(?:-|to|and|se)\s*(\d[\d,]*(?:\.\d+)?)(?![\d.])")


#: CHG-1357: the most characters between the count of places sharing a value and the value ("15 blocks tie at 1.7").
_TIE_GAP = 40


def _group_pair(segment: str, position: int, token: str, groups: Iterable[Group], fits: Callable[[Optional[str]], bool],
                places: Iterable[str] = ()) -> bool:
    """True for a number written as a fact of a listed set, as a pair (CHG-1357): one end of a range whose ends are the set's lowest
    and highest value, or a value shared by several listed places written just after the number of places that share it ("15
    blocks tie at 1.7"), with no other number, bracket or place name between them. ``fits`` says whether a group's measure may stand
    in this segment; ``places`` are the names of places in play."""
    def near(written: str, value: float) -> bool:
        return close(float(written.replace(",", "")), value, "." not in written)

    usable = [g for g in groups if len(g.values) >= 2 and fits(g.measure)]
    for m in _RANGE.finditer(segment):
        if m.start(1) <= position < m.end(1) or m.start(2) <= position < m.end(2):
            a, b = m.group(1), m.group(2)
            for g in usable:
                low, high = min(g.values), max(g.values)
                if low != high and ((near(a, low) and near(b, high)) or (near(a, high) and near(b, low))):
                    return True
    numbers = list(NUMBER.finditer(segment))
    names = [p for p in places if p]

    def beside(first: re.Match, second: re.Match) -> bool:
        if first.end() > second.start():  # the count comes first: "37.6 °C is 10th" is no tie of ten
            return False
        gap = segment[first.end():second.start()]
        return (0 <= len(gap) <= _TIE_GAP and not re.search(r"[\d()\[\]]", gap)  # "the top 10 (X 37.6" is no tie
                and not any(re.search(rf"(?<!\w){re.escape(n)}(?!\w)", gap) for n in names))
    here = next((n for n in numbers if n.start() == position), None)
    if here is None:
        return False
    for g in usable:
        for shared in set(g.values):
            count = sum(1 for v in g.values if v == shared)
            if count < 2 or float(count) == shared:
                continue
            # Places named after the value, in its clause ("10 blocks tie at 8 months — Ambabhona, Attabira ..."), must be
            # among those that share it: a planted 7 -> 8 passed while the blocks listed were the ones at 7.
            clause = re.split(r"[.;\n]", segment[here.end():], maxsplit=1)[0]
            listed = [i for i, own in enumerate(g.places) if any(
                re.search(rf"(?<!\w){re.escape(n)}(?!\w)", clause) for n in own)]
            if listed and any(g.values[i] != shared for i in listed):
                continue
            if near(token, shared) and any("." not in n.group(0) and float(n.group(0).replace(",", "")) == count
                                           and beside(n, here) for n in numbers):
                return True
            if "." not in token and float(token.replace(",", "")) == count and any(
                    near(n.group(0), shared) and beside(here, n) for n in numbers if n is not here):
                return True
    return False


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


_ONES = ("one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen "
         "eighteen nineteen").split()
_TENS = "twenty thirty forty fifty sixty seventy eighty ninety".split()
_NUMBER_WORDS = {**{w: n for n, w in enumerate(_ONES, 1)}, **{w: 10 * n for n, w in enumerate(_TENS, 2)}}
_SPELLED = re.compile(rf"\b(?:(?:{'|'.join(_TENS)})[ -](?:{'|'.join(_ONES[:9])})|{'|'.join(_NUMBER_WORDS)})\b",
                      re.IGNORECASE)


def digits(text: str) -> str:
    """Number words as digits: "wettest five days" -> "wettest 5 days", "twenty to thirty-five" -> "20 to 35"."""
    return _SPELLED.sub(lambda m: str(sum(_NUMBER_WORDS[w] for w in re.split(r"[ -]", m.group(0).lower()))), text or "")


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
                                      digits(normalise(" ".join([*texts, definitions.get(slug, "")]))))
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
    # CHG-1350 (review B40): a published period is never a value. In "121.2 days in 1990-2010 → 128.8 days" the chain
    # "1990-2010 → 128.8 days" made 1990 and 2010 days.
    text = _PERIOD.sub(lambda m: " " * len(m.group(0)), text)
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
    if re.search(r"\bin[- ]$", segment[:position]) and value in word_labels.get("year", ()):
        return True  # "1-in-100 flood" for "1-in-100-year"; not "in 6 districts" (CHG-1320)
    for word, values in word_labels.items():
        if value not in values:
            continue
        if re.match(r"(?:-?\s*(?:/|,|\bor\b|\band\b)\s*\d+(?:\.\d+)?)*\s*-?\s*" + re.escape(word)
                    + r"(?!s\b)(?![a-z])", tail):
            return True
    return False


#: A number that opens an entry of a list written in one line: "1. Araria (31.8) · 2. Katihar (30.8) · 3. Purnia".
_INLINE_NUMBER = re.compile(r"(?<![\w.,])(\d{1,2})[.)]\s+(?=[^\W\d_])")


#: "hot spells of 6+ days" for the published "of 6 days or more" (CHG-1320): the number still has its unit.
_PLUS_UNIT = re.compile(r"(\d)\+\s*(?=(?:days?|nights?|months?|mm|°\s*c|%)(?!\w))")


#: CHG-1353 (review B49): the number a table row's first cell begins with, words after it or not ("4 (sabse kam sukha)").
_RANK_LEAD = re.compile(r"^\|\s*#?(\d{1,3})(?:st|nd|rd|th)?[.)]?(?=\s|\|)")


def _ranked_rows(lines: list[str]) -> set[int]:
    """Lines of table rows whose first cells begin with a ranking: 1 first, then each the same as the one before (a
    tie), one more, or the row's own position (CHG-1353, review B49). Their leading numbers are running numbers."""
    ranked: set[int] = set()
    block: list[int] = []
    for at, raw in enumerate([*lines, ""]):
        line = raw.strip()
        if line.startswith("|"):
            if not _TABLE_RULE.match(line):
                block.append(at)
            continue
        body = block[1:]  # the first line of a table is its header
        leads = [_RANK_LEAD.match(lines[k].strip()) for k in body]
        if len(body) >= 2 and all(leads):
            ranks = [int(m.group(1)) for m in leads]
            if ranks[0] == 1 and all(r in (ranks[i - 1], ranks[i - 1] + 1, i + 1) for i, r in enumerate(ranks) if i):
                ranked.update(body)
        block = []
    return ranked


def segments(text: str) -> list[tuple[str, str, int]]:
    """(segment, context, line number): a paragraph, a list item with its lead line, a table row with header and title.

    The running numbers of a list, of a table's rows and of a list written in one line are left out (CHG-1320).
    """
    out: list[tuple[str, str, int]] = []
    lead = ""
    header: Optional[str] = None
    title = ""
    row = 0
    lines = normalise(text).splitlines()
    ranked = _ranked_rows(lines)
    for at, raw in enumerate(lines):
        line = _PLUS_UNIT.sub(r"\1 ", raw.strip())
        if not line:
            header = None
            continue
        if line.startswith("|"):
            if _TABLE_RULE.match(line):
                continue
            if header is None:
                header, title, row = line, lead, 0
            else:
                row += 1
                line = (_RANK_LEAD.sub("|", line, count=1) if at in ranked
                        else re.sub(rf"^\|\s*#?{row}[.)]?\s*\|", "| |", line))
            out.append((line, " ".join((line, header, title)), at))
            continue
        header = None
        entries = [int(m.group(1)) for m in _INLINE_NUMBER.finditer(line)]
        if len(entries) > 2 and entries == list(range(1, len(entries) + 1)):  # the 1 stays: it may open a list item
            line = _INLINE_NUMBER.sub(lambda m: m.group(0) if m.group(1) == "1" else "", line)
        if _LIST_ITEM.match(line):
            out.append((_LIST_NUMBER.sub("", line), f"{line} {lead}", at))
            continue
        out.append((line, line, at))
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
#: A change since a period, not a value of it: "49 vs 1990-2010", "+24.6 from 1990-2010" (CHG-1320).
_SINCE_PERIOD = re.compile(r"^\s*(?:vs\.?|versus|from|since|against|above|below|than)\s*$")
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
            if (_VALUE_THEN_PERIOD.match(unit_then_gap) and not re.search(r"\d", gap)
                    and not _SINCE_PERIOD.match(gap)):
                pairs.setdefault(before[-1][0], period)
    for start, end, period in periods:  # a period as a label, then its value
        if any(b <= start and re.fullmatch(rf"{_CHAIN}|\s+to\s+", text[b:start]) for _, b, _ in periods):
            continue  # "1990-2010 -> 2060-2080 | 39.0 -> 40.4": the row's label, not one cell's
        after = [n for n in numbers if n[0] >= end and n[0] - end <= _PERIOD_THEN_VALUE]
        if after and after[0][0] not in pairs:
            gap = text[end:after[0][0]]
            if _PERIOD_LABEL_GAP.match(gap):
                pairs[after[0][0]] = period
    return pairs


_NUM = r"\d+(?:,\d{3})*(?:\.\d+)?"
#: The lower end of a range of multiples: "3.1 to 3.8 times", "3.1 se 3.8 guna", "1.2-1.3x" (CHG-1320).
_MULTIPLE_RANGE = re.compile(rf"\s*(?:-|to\b|se\b)\s*{_NUM}{_MULTIPLIER.pattern}", re.IGNORECASE)
#: "3.9 % vs 13.4 %", "268 days a year against ~41-76": the first number, up to the second (CHG-1320).
_VERSUS = re.compile(rf"({_NUM})[^\d.;:|]{{0,40}}\b(?:vs\.?|versus|against|compared (?:with|to))\s*[~a-z ]{{0,12}}"
                     rf"(?:{_NUM}\s*-\s*)?$")


def plain_line(text: str) -> str:
    """A line or sentence in the form copies are compared in: normalised, without bullets, quote marks or headings."""
    return re.sub(r"\s+", " ", re.sub(r"^\s*(?:[-\u2022>#]+\s*)+", "", normalise(text))).strip()


def _copied(segment: str, known: set[str]) -> list[tuple[int, int]]:
    """Where ``segment`` repeats a whole line or sentence of ``known`` (``plain_line`` forms) word for word."""
    if plain_line(segment) in known:
        return [(0, len(segment))]
    return [m.span() for k in known if len(k) > 20 and k in segment
            for m in re.finditer(rf"(?:^|(?<=[.!?:]\s)){re.escape(k)}(?=\s|$)", segment)]


def _tool_limit(segment: str, start: int, end: int, limits: frozenset[tuple[int, int]]) -> bool:
    """True for a number of a range the tools state as their limit, written as one ("2-5 of them", "up to 4")."""
    return any((int(m.group(1)), int(m.group(2))) in limits and m.start() <= start and end <= m.end()
               for m in re.finditer(r"(?<![\d.])(\d{1,2})\s*(?:-|to)\s*(\d{1,2})(?!\.?\d)", segment)) or (
        segment[start:end] in {str(high) for _, high in limits} and segment[:start].endswith("up to "))


def _versus(segment: str, position: int, candidates: list[Fact], facts: list[Fact], named: set[str]) -> bool:
    """True for the second number of "Hosur floods far less of its area (3.9 % vs 13.4 %)": the first is the value of
    the only place named, the second another place's value of the same measure and period."""
    first = _VERSUS.search(segment[:position]) if named else None
    return first is not None and any(
        named <= own.places and close(float(first.group(1).replace(",", "")), own.value, "." not in first.group(1))
        and any(c.measure == own.measure and c.period == own.period and c.places and not c.places & named
                for c in candidates) for own in facts)


def attribution_errors(text: str, facts: Iterable[Fact], free: Iterable[float],
                       anchors: dict[str, MeasureAnchor],
                       units: Iterable[str] = (), *,
                       measure_units: Optional[dict[str, str]] = None,
                       quoted: Iterable[tuple[float, str]] = (), written: Iterable[str] = (),
                       limits: frozenset[tuple[int, int]] = frozenset(),
                       groups: Iterable[Group] = (),
                       spots: Optional[list[tuple[int, str, int]]] = None) -> tuple[list[str], list[str]]:
    """(numbers that fail, one message per failure) for a written reply.

    Args:
        units: The published units (catalogue); a number written with one is a value claim (CHG-1193).
        measure_units: Each measure's published unit. CHG-1219: a value claim's unit must be its measure's unit
            ("84 days" is not the value of a measure published in mm).
        quoted: (value, unit) pairs written in reviewed texts returned in the conversation (CHG-1222); such a
            pair passes as written.
        written: The write-ups code wrote in this conversation; numbers in lines or sentences copied from them pass
            (CHG-1320).
        limits: The ranges the tools state as their own limits, as (lowest, highest) (CHG-1320).
        groups: The values of each measure for the places one result listed, for a range over them or a shared value beside
            its count, written as a pair (CHG-1357).
        spots: Filled with where each failed number stands: (line of ``text``, number, how many times that number has
            been written in the line up to there) (CHG-1324).
    """
    facts = list(facts)
    free = list(free)
    groups = list(groups)
    unit_re = unit_pattern(units)
    reviewed = {(round(v, 6), u) for v, u in quoted}
    word_labels: dict[str, set[float]] = {}
    for anchor in anchors.values():
        for number, unit in anchor.labels:
            if unit.startswith("-") and unit != "-in":
                word_labels.setdefault(unit[1:], set()).add(float(number))
        for match in re.finditer(r"(?<![\d.-])(\d+) (day|month)s?\b", digits(normalise(anchor.name))):
            word_labels.setdefault(match.group(2), set()).add(float(match.group(1)))  # "5-day rain" (CHG-1320)
    used = [anchors[slug] for slug in {f.measure for f in facts} if slug in anchors]
    known = {plain_line(part) for document in written for line in document.splitlines()
             for part in (line, *_SENTENCE.split(line)) if re.search(r"\d", part)}
    places = sorted({p for f in facts for p in f.places if p}, key=len, reverse=True)
    bad: list[str] = []
    messages: list[str] = []

    def fail(message: str) -> None:
        bad.append(token)
        messages.append(message)
        if spots is not None:
            spots.append((line, token, sum(m.group(0) == token for m in NUMBER.finditer(scrubbed)
                                             if m.start() <= match.start())))

    for segment, context, line in segments(text):
        named_measures = {slug for slug, anchor in anchors.items() if anchor.named_in(context)}
        # A written threshold may belong to a measure the segment names or mentions ("heavy rain days (20 mm or
        # more)" for very heavy rain days).
        named = [anchor for anchor in anchors.values() if anchor.mentioned_in(context)]
        # Whether these measures have values or a cutoff in °C: then no other measure's cutoff may stand here.
        celsius = any(unit_key((measure_units or {}).get(a.slug, "")) == "°c" or re.search(r"\d\s*°\s*c", a.text)
                      for a in named)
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
        copied = _copied(segment, known) if known else []
        for match in NUMBER.finditer(scrubbed):
            token, position = match.group(0), match.start()
            if any(a <= position < b for a, b in copied):
                continue
            value, whole = float(token.replace(",", "")), "." not in token
            unit = claims.get(position)
            if unit is not None:
                # A value claim: a threshold written as one, or the value of a fact (no size or free exemption).
                if _written_threshold(segment, position, token, unit, named, word_labels):
                    continue
                if (unit == "°c" and whole and not celsius
                        and not re.search(rf"\d(?:\s*°\s*c)?{_CHAIN}$", segment[:position])
                        and not re.match(rf"(?:\s*°\s*c)?{_CHAIN}\d", segment[match.end():])
                        and _written_threshold(segment, position, token, unit, used, {})):
                    continue  # CHG-1320: "35 °C ya upar ke din", "the 35 °C cutoff"
                # CHG-1222: a quantity written in a reviewed text the conversation returned ("3, 6 or 12 months" in
                # the SPI record) is that text's, not a measure's value.
                if (round(value, 6), unit) in reviewed:
                    continue
            else:
                if value <= _SMALL and value == int(value):
                    continue
                # A threshold's own unit counts even when no published measure is in that unit ("35 °C" with only
                # day counts in the catalogue).
                own_unit = re.match(r"\s*(°\s*c|mm|%)(?![\w°])", scrubbed[match.end():])
                if _written_threshold(segment, position, token,
                                      re.sub(r"\s+", "", own_unit.group(1)) if own_unit else "", named, word_labels):
                    continue
                if _tool_limit(scrubbed, position, match.end(), limits):
                    continue
                # CHG-1212: a free number passes only as written. The rounding tolerance of ``close`` is for tool
                # values; on free numbers it let a free 0.65 (a threshold in a note) pass 0.6 and 0.7 for any place.
                if any(abs(value - abs(a)) <= 1e-6 for a in free):
                    continue
            after = scrubbed[match.end():]
            candidates = [f for f in facts if _close_to(token, f, measure_units)]
            if unit is None and re.match(r"\s*cm(?!\w)", after):  # CHG-1320: "about 42 cm" for 416 mm
                candidates = [f for f in facts if close(value, f.value / 10, whole)
                              and unit_key((measure_units or {}).get(f.measure or "", "")) == "mm"]
            elif unit is None:
                # CHG-1267: a bare number is a % change only if written with %, and a multiple only if followed by
                # a multiplier ("3.1 times", "3-4 guna"); otherwise "(+9.4)", a change in days, matched a ×9.4.
                multiplier = bool(_MULTIPLIER.match(after) or _MULTIPLE_RANGE.match(after))
                candidates = [f for f in candidates if not f.label.startswith("% change")
                              and (multiplier or not f.label.startswith("times "))]

            def fits(measure: Optional[str]) -> bool:
                return (not named_measures or measure is None or measure in named_measures
                        or (measure in anchors and anchors[measure].mentioned_in(context)))
            if not candidates:
                if groups and _group_pair(scrubbed, position, token, groups, fits, places):
                    continue  # CHG-1357: "25 other blocks sit at 0.9": the count of a shared value
                fail(f"{token} {unit} is not in any tool result." if unit else f"{token} is not in any tool result.")
                continue
            # CHG-1219 (C1b): a number written next to a period must be a value for that period.
            period = paired.get(position)
            if period is not None:
                same = [f for f in candidates if f.period in (None, period)]
                if not same:
                    fail(f"{token} is a value for {candidates[0].period}, not for {period}: "
                         f"\"{segment.strip()[:90]}\".")
                    continue
                candidates = same
            # CHG-1219 (C1a): a number written with a unit must be a value of a measure published in that unit.
            if unit is not None and measure_units:
                fitting = [f for f in candidates if _unit_fits(f, unit, measure_units)]
                if not fitting:
                    owner = candidates[0]
                    what = anchors[owner.measure].name if owner.measure in anchors else "its measure"
                    fail(f"{token} {unit}: {token} is a value of {what}, which is in "
                         f"{measure_units[owner.measure]}, not {unit}.")
                    continue
                candidates = fitting
            if any((not named_measures or f.measure is None or f.measure in named_measures
                    or (f.measure in anchors and anchors[f.measure].mentioned_in(context)))
                   and (not named_places or not f.places or f.places & named_places) for f in candidates):
                continue
            if _versus(scrubbed, position, candidates, facts, named_places):
                continue
            if groups and _group_pair(scrubbed, position, token, groups, fits, places):
                continue  # CHG-1357: "between 22.5 and 44.5 days", "15 blocks tie at 1.7"
            owner = candidates[0]
            where = ", ".join(sorted(owner.places)) or "another result"
            what = anchors[owner.measure].name if owner.measure in anchors else "another measure"
            fail(f"{token} is the value of {what} for {where}, not of what this sentence names: "
                 f"\"{segment.strip()[:90]}\".")
    return bad, messages
