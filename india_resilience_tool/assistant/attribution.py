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
#: Whole-number values this small are not checked (ranks 1-3, "two", "a third"), as before.
_SMALL = 3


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

    def named_in(self, context: str) -> bool:
        """True when ``context`` (normalised) strongly names the measure."""
        if any(re.search(_phrase_pattern(p), context) for p in self.phrases):
            return True
        return bool(self.labels) and _any_word(context, self.words) and all(
            _has_label(context, number, unit) for number, unit in self.labels)

    def mentioned_in(self, context: str) -> bool:
        """True when ``context`` names the measure strongly or by one of its specific words."""
        return self.named_in(context) or _any_word(context, self.weak)

    def label_values(self) -> set[float]:
        return {float(number) for number, _ in self.labels}


def _any_word(context: str, words: Iterable[str]) -> bool:
    return any(re.search(rf"(?<![\w-]){_flexible(w)}(?![\w-])", context) for w in words)


def _flexible(text: str) -> str:
    """A regex for ``text`` where a hyphen may also be a space ("wet-bulb", "wet bulb")."""
    return re.escape(text).replace(r"\-", "[- ]?").replace(r"\ ", r"\s+")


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


def build_anchors(names: dict[str, list[str]]) -> dict[str, MeasureAnchor]:
    """Anchors for every measure from its published name and hazard labels (``{slug: [name, hazard, ...]}``)."""
    anchors = {}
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
                                      frozenset(words - GENERIC), tuple(dict.fromkeys(phrases)))
    return anchors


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


def attribution_errors(text: str, facts: Iterable[Fact], free: Iterable[float],
                       anchors: dict[str, MeasureAnchor]) -> tuple[list[str], list[str]]:
    """(numbers that fail, one message per failure) for a written reply."""
    facts = list(facts)
    free = list(free)
    places = sorted({p for f in facts for p in f.places if p}, key=len, reverse=True)
    bad: list[str] = []
    messages: list[str] = []
    for segment, context in segments(text):
        named_measures = {slug for slug, anchor in anchors.items() if anchor.named_in(context)}
        thresholds = {v for slug in named_measures for v in anchors[slug].label_values()}
        # A threshold with a word unit ("3/6/12-month drought") may be named in passing; °C and mm ones may not.
        thresholds |= {float(n) for a in anchors.values() for n, unit in a.labels
                       if unit.startswith("-") and re.search(rf"(?<![\w]){re.escape(unit[1:3])}", segment)}
        named_places = {p for p in places if re.search(rf"(?<!\w){re.escape(p)}(?!\w)", context)}
        for token in numbers_in(segment):
            value = float(token.replace(",", ""))
            if value <= _SMALL and value == int(value):
                continue
            if value in thresholds or any(close(value, a) for a in free):
                continue
            candidates = [f for f in facts if close(value, f.value)]
            if not candidates:
                bad.append(token)
                messages.append(f"{token} is not in any tool result.")
                continue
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
