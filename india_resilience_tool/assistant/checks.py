"""Checks on any text the assistant publishes (assessment R2-P03, CHG-0875).

Round 2 checked only the model's explanation; a model-written assumption shown in the notes
still claimed "heat-stress risk for outdoor workers" (R04). These checks apply to every
public field. A blanket ban on the word "risk" would also reject legitimate limits ("hazard
does not establish overall risk"), so a sentence is flagged only when it mentions risk or
vulnerability without one of the caveat forms below.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

from india_resilience_tool.assistant.operations import OperationResult

RISK_TERMS = re.compile(r"\brisk(?:s|y)?\b|\bvulnerab\w*", re.IGNORECASE)
_NEGATION = r"(?:cannot|can't|can not|unable to|does not|doesn't|do not|don't|did not|is not|isn't|are not|aren't|not)"
_LIMIT_VERBS = (r"(?:measure|measures|assess|assesses|establish|establishes|show|shows|rank|estimate|estimates|"
                r"capture|captures|represent|represents|tell|determine|indicate|indicates|include|includes|cover|"
                r"covers|explain|compare|mean|means|equal|equals|make|makes|weigh|weighs|invent|hold|holds|compute|"
                r"label|give)")
CAVEATS = re.compile(
    "|".join([
        rf"\b{_NEGATION}\s+(?:\w+\s+){{0,3}}?{_LIMIT_VERBS}\b",   # "cannot measure overall risk"
        r"\bno (?:approved|composite|overall)\b",                  # "there is no approved heat-risk index"
        # CHG-1225: an article is allowed ("not a risk score", persona run 3: r3b PD-01, PD-08 removed it).
        r"\bnot (?:a measure of |the same as )?(?:an? |any )?(?:overall |combined |full )?(?:[\w-]+ )?"
        r"(?:risk|vulnerability)\b",
        # CHG-1225: "not observed weather or overall risk", "not observations or risk" (r3a PD-11, r3b PD-11).
        r"\bnot\b[^.;]{0,50}?\b(?:or|nor)\s+(?:an? )?(?:overall |combined )?(?:heat[- ])?(?:risk|vulnerability)\b",
        # CHG-1225: "no local drainage or risk scoring" (r3b PD-05).
        r"\bno\b[^.;]{0,40}?\brisk[- ](?:scor\w*|index\w*|rating\w*)",
        # CHG-1225: the user's own tolerance for risk is not a claim about IRT's values (r3b PD-05, PD-12).
        r"\brisk (?:tolerance|appetite)\b|\b(?:your|their) (?:own )?risk\b",
        r"\brather than (?:overall )?(?:heat[- ])?risk\b",
        r"\bwithout (?:an? )?(?:approved )?(?:heat[- ])?(?:risk|vulnerability)\b",
        r"\boutside (?:what|the scope)\b",
        # CHG-1190 (N2 phase 0 drafts, 2026-12-20): declines of a score or index ("can't give an overall flood-risk
        # score", "doesn't calculate a combined risk score", "does not provide ... overall risk scores").
        rf"\b{_NEGATION}\s+(?:\w+\s+){{0,2}}?(?:give|provide|calculate|compute|produce|offer|have|publish|create|"
        r"make|build|hold|combine)s?\b[^.;]{0,60}?\b(?:score|index|rating|number|figure)s?\b",
        r"\bnot\b[^.;]{0,40}?\b(?:a|an|any|one)\s+(?:full|overall|combined|composite|single)\s+(?:[\w-]+\s+)?"
        r"risk\s+(?:score|index|rating)s?\b",                  # "not observations or a full risk score"
        # Hinglish: "overall risk ya vulnerability nahi", "overall 'risk score' nahi deta".
        r"\b(?:overall|combined|composite|single)\b[^.;]{0,40}?\b(?:risk|vulnerability)\b[^.;]{0,40}?\bnah(?:i|in|ee)\b",
        # CHG-1265 (user, 2026-12-27, lifting CHG-1211 for this check): Hindi-script declines, "न कोई overall risk
        # score" and "overall risk score नहीं देता/है" (g1q and r5x PD-10: the reviewed not-published sentence in Hindi
        # was flagged twice and the first turn ended in "Sorry"). Only "no ..." and "does not give / is not" straight
        # after the score: "risk नहीं बढ़ेगा" (will not rise) and "risk कम नहीं है" (is not low) stay claims.
        # No \b around Devanagari: its vowel signs are not word characters to the regex engine.
        r"(?<!\S)न\s+(?:तो\s+)?कोई\s+(?:\S+\s+){0,2}?(?:risk|vulnerability)\b",
        r"\b(?:overall|combined|composite|single)\s+(?:risk|vulnerability)(?:\s+(?:score|index|rating|स्कोर))?\s+नहीं\s+"
        r"(?:देता|देती|देते|है|हैं|मापता|मापती|दिखाता|दिखाती|बताता|बताती|बनाता|बनाती)(?=[\s।.,;!?]|$)",
    ]),
    re.IGNORECASE,
)
_SENTENCES = re.compile(r"(?<=[.!?])\s+|\n+")


def unsupported_claims(text: str) -> list[str]:
    """Sentences that assert risk or vulnerability rather than stating a limit."""
    # CHG-1190: Markdown emphasis and curly apostrophes do not hide a caveat ("does **not** mean", "can’t give").
    return [s.strip() for s in _SENTENCES.split(text or "")
            if RISK_TERMS.search(s) and not CAVEATS.search(re.sub(r"[*_`\"\u201c\u201d]+", "", s).replace("\u2019", "'"))]


#: The end of a sentence inside a line: after . ! ? or the Devanagari danda, with closing marks; not before a lower-case
#: letter, nor after "vs.", "e.g.", "i.e.", "approx." or a running number ("1. Nagpur 2. Wardha").
_SENTENCE_BREAK = re.compile(
    r"(?:(?<=[!?\u0964])|(?<=\.)(?<![\s(]\d\.)(?<![\s(]\d\d\.)(?<!\bvs\.)(?<!\be\.g\.)(?<!\bi\.e\.)(?<!approx\.))"
    r"[*_\"\u201d')\]]*\s+(?![a-z])")
#: A heading ("# ..." or a whole line in bold that is no sentence), and a line that introduces what follows ("... :").
_HEADING = re.compile(r"\s*(?:#{1,6}\s.*|(\*\*|__).*[^.!?:\u0964]\1)\s*")
_LEAD = re.compile(r".*:(?:\*\*|__)?\s*")


@dataclass(frozen=True)
class Part:
    """A piece of a reply that can be left out on its own (CHG-1324): a "sentence", a sentence of a list "item", a
    "heading", a "lead" (it ends with a colon), a "block" (a whole table or numbered list) or a "break" (line ends)."""

    text: str
    kind: str


def reply_parts(text: str) -> list[Part]:
    """``text`` cut into parts whose texts joined give it back (CHG-1324).

    A table without one row, or a ranking without its first place, says something else, so a table or numbered list is
    one part.
    """
    parts: list[Part] = []
    block = ""  # "table" or "list" while its lines go on
    for line in (text or "").splitlines(keepends=True):
        body = line.rstrip("\r\n")
        row, numbered = body.lstrip().startswith("|"), bool(re.match(r"\s*\d+[.)]\s", body))
        if not row and not re.search(r"\w", body):
            parts.append(Part(line, "break"))
            block = block if block == "list" else ""
            continue
        goes_on = row if block == "table" else block == "list" and (numbered or body[:1].isspace())
        if goes_on:
            start = max(k for k, part in enumerate(parts) if part.kind == "block")
            parts[start:] = [Part("".join(part.text for part in parts[start:]) + body, "block")]
        elif row or numbered:
            parts.append(Part(body, "block"))
            block = "table" if row else "list"
        else:
            block = ""
            ends = [m.end() for m in _SENTENCE_BREAK.finditer(body) if m.end() < len(body)]
            for start, end in zip([0, *ends], [*ends, len(body)]):
                kind = ("lead" if _LEAD.fullmatch(body, start, end) else "heading" if _HEADING.fullmatch(body) else
                        "item" if re.match(r"\s*[-*\u2022]\s", body) else "sentence")
                parts.append(Part(body[start:end], kind))
        if line != body:
            parts.append(Part(line[len(body):], "break"))
    return parts


def part_at(parts: list[Part], line: int, holds: Callable[[str], int], nth: int) -> Optional[int]:
    """The part of ``line`` with the ``nth`` occurrence of what ``holds`` counts in a text; a block holds its lines."""
    at = 0
    for k, part in enumerate(parts):
        last = at + part.text.count("\n")
        if part.kind != "break" and at <= line <= last:
            nth -= holds(part.text)
            if part.kind == "block" or nth <= 0:
                return k
        at = last
    return None


def _introduced(parts: list[Part], k: int) -> list[int]:
    """The parts of the text that part ``k`` introduces: for a "heading" all up to the next one, for a "lead" the table,
    list or line that comes next."""
    end = next((j for j in range(k + 1, len(parts)) if parts[k].kind == parts[j].kind == "heading"), len(parts))
    below = [j for j in range(k + 1, end) if parts[j].kind in ("sentence", "item", "block")]
    if parts[k].kind == "heading" or not below:
        return below
    if parts[below[0]].kind == "item":
        return below[:next((n for n, j in enumerate(below) if parts[j].kind != "item"), len(below))]
    return below[:next((n for n, j in enumerate(below) if j != below[0] + n), len(below))]


def cut_whole(parts: list[Part], out: set[int]) -> set[int]:
    """``out`` with what goes with it (CHG-1324): a list item goes with its first sentence, which says what the item is
    about, and a heading or introducing line when nothing of what it introduces is left."""
    out, first = set(out), None
    for k, part in enumerate(parts):
        first = None if part.kind != "item" else k if first is None else first
        if first in out:
            out.add(k)
    for k in reversed(range(len(parts))):
        if parts[k].kind in ("heading", "lead") and (after := _introduced(parts, k)) and out.issuperset(after):
            out.add(k)
    return out


def without_parts(parts: list[Part], out: set[int]) -> str:
    """The text of the parts not numbered in ``out``, tidied: no gaps and no half of a bold mark (CHG-1324)."""
    text = "".join(part.text for k, part in enumerate(parts) if k not in out)
    lines = [line.rstrip() for line in text.splitlines()]
    lines = [line.replace("**", "") if line.count("**") % 2 else line for line in lines]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


_BROAD_HAZARD_COMPARISON = re.compile(
    r"\b(?:higher|greater|lower|less|more)\s+(?:overall\s+|extreme[-\u2011 ]+)?heat hazard\b", re.IGNORECASE)
_MODEL_MAGNITUDE = re.compile(
    r"\b(?:models?|ensemble)(?:\s+(?:all|also|largely|unanimously|closely|strongly))*\s+"
    r"(?:agree|agrees|agreed)\s+(?:on|about)\s+"
    r"(?:the |its )?(?:magnitude|size|amount|exact increase|median increase)\b", re.IGNORECASE)
_CROSS_DISTRICT_SUPERLATIVE = re.compile(
    r"\b(?:largest|greatest|highest) (?:projected )?(?:change|increase|warming)\s+"
    r"(?:among|across|of)\s+(?:all )?(?:districts|places)\b", re.IGNORECASE)
_LOCATION_DIRECTION = r"(?:[^.!?]|(?<=\d)\.(?=\d))*?\b(higher|more|greater|lower|less|fewer)\b[^.!?]*?\bthan\b"
_LOCATION_VALUE = (
    r"\s*(?:\([^)]*\)\s*)?(?:has|had|averages|experiences|recorded|is projected to have|at|with)\s+"
    r"(?:(?:about|roughly|approximately)\s+)?([+-]?\d+(?:\.\d+)?)\s+"
    r"(?!more\b|fewer\b|less\b)(?:[a-z-]+\s+){0,2}(?:days|nights|months|°C|percent|percentage points)\b"
    r"(?!\s+(?:more|fewer|less|higher|lower)\b)"
)


def analysis_claim_errors(text: str, result: OperationResult) -> list[str]:
    """Check clear factual claims against the rows and facts for the chosen analysis."""
    if not text.strip():
        return ["State a finding from the result; the explanation is empty."]
    problems = []
    if result.operation == "model_agreement":
        facts = result.facts
        if (facts.get("smallest_change") != facts.get("largest_change")
                and _MODEL_MAGNITUDE.search(text)):
            problems.append("Model agreement here is about direction. The size of the change varies across models.")
        if _CROSS_DISTRICT_SUPERLATIVE.search(text):
            problems.append("This analysis measures agreement for one district only.")
        return problems
    if result.operation != "compare_places":
        return problems
    if _BROAD_HAZARD_COMPARISON.search(text):
        problems.append("Name the compared indicator and avoid a broader heat-hazard comparison.")
    if result.rows and "district" in result.rows[0]:
        locations = [str(row["district"]) for row in result.rows]
        values = {row["district"]: row["value"] for row in result.rows
                  if row["value"] is not None and locations.count(row["district"]) == 1}
    elif len(result.rows) == 1:
        # One indicator compared across places: columns after "units" are "District, State" labels.
        row = result.rows[0]
        values = {name.split(",")[0]: row[name] for name in result.columns[2:]
                  if "," in name and isinstance(row.get(name), (int, float))}
    else:
        values = {}
    if len(values) < 2:
        return problems
    names = "|".join(re.escape(name) for name in sorted(values, key=len, reverse=True))
    canonical = {name.casefold(): value for name, value in values.items()}
    place = rf"(?<!\w)({names})(?!\w)"
    for first, direction, second in re.findall(place + _LOCATION_DIRECTION + r"\s+" + place, text, re.IGNORECASE):
        a, b = canonical[first.casefold()], canonical[second.casefold()]
        higher = direction.lower() in ("higher", "more", "greater")
        if (higher and a <= b) or (not higher and a >= b):
            problems.append("The stated comparison direction conflicts with the district values.")
            break
    for name, number in re.findall(place + _LOCATION_VALUE, text, re.IGNORECASE):
        actual = canonical[name.casefold()]
        if abs(float(number) - actual) > 0.051 and round(actual) != float(number):
            problems.append(f"The quoted value for {name} belongs to a different result.")
            break
    return problems


# ----- reader-facing wording (CHG-1082 phase 1) ------------------------------------------------------
#: ``{metric}__{scenario}__{period}__{statistic}`` master column names.
COLUMN_NAME = re.compile(r"\b[A-Za-z0-9_]+__[a-z0-9]+__[A-Za-z0-9-]+__[a-z0-9_]+\b")
#: Raw scenario codes; "SSP5-8.5" and "SSP2-4.5" are the plain forms.
SCENARIO_CODE = re.compile(r"\bssp\s?(?:245|585)\b", re.IGNORECASE)
#: Data field names that must not reach the reader.
FIELD_NAME = re.compile(r"\b(?:district_key|block_key|compare_period|compare_scenario|change_pct|units_with_values"
                        r"|units_total|key_finding|model_count|n_models|statistic_note)\b")
_PERCENTAGE_POINTS = re.compile(r"\bpercentage[\s‑-]+points?\b", re.IGNORECASE)


def hard_jargon(text: str, metric_ids: Iterable[str] = ()) -> list[str]:
    """Codes and data names a reader should never see: master column names, scenario codes, field names and
    metric ids. Objective patterns over the assistant's own text, not over the user's words."""
    text = text or ""
    found = [m.group(0) for pattern in (COLUMN_NAME, SCENARIO_CODE, FIELD_NAME) for m in pattern.finditer(text)]
    found += [slug for slug in metric_ids if re.search(rf"(?<![\w-]){re.escape(slug)}(?![\w-])", text)]
    return found


def unit_wording_problems(text: str, units: Iterable[str]) -> list[str]:
    """A change in a count or an amount is never "percentage points"; only metrics measured in % use them."""
    if _PERCENTAGE_POINTS.search(text or "") and "%" not in {str(u).strip() for u in units}:
        return ["This measure is not a percentage: give its change in its own unit or as a percent, never as "
                "percentage points."]
    return []


#: Bracketed index codes that must not reach users (user decision 2026-12-10, CHG-1118/CHG-1123). A bracket
#: that starts with a code fails only when it holds no ordinary word, so "(TX ≥ 35°C)" and "(TX90p)" fail but
#: the reviewed gloss "(WBGT, which combines heat, humidity, sun and wind)" passes.
BRACKETED_CODE = re.compile(r"\((?:TX|TN|TR|TM|Rx\d?day|R\d+mm|R9\dp|WSDI|CSDI|CDD|CWD|SPI|Twb|WBGT)[^)]*\)")
_ORDINARY_WORD = re.compile(r"\b[a-z]{3,}\b")


def has_bracketed_code(text: str) -> bool:
    """True when ``text`` shows a metric code in brackets (not a glossed technical term)."""
    return any(not _ORDINARY_WORD.search(match.group(0)) for match in BRACKETED_CODE.finditer(text or ""))


def strip_bracketed_codes(text: str) -> str:
    """Remove metric codes shown in brackets, such as " (TX90p)" (S6, CHG-1167; was a send-back).

    Brackets holding ordinary words (a glossed technical term) are kept, as ``has_bracketed_code`` decides.
    """
    def keep(match: re.Match) -> str:
        return match.group(0) if _ORDINARY_WORD.search(match.group(0)) else ""
    return re.sub(r"\s+([,.;:])", r"\1", re.sub(r"\s?" + BRACKETED_CODE.pattern, lambda m: keep(m) if keep(m) else "",
                                                 text or ""))


_SSP_CODE = re.compile(r"SSP\s?([25])[-‑](\d\.\d)")
_SCENARIO_MEANING = {"2": "intermediate emissions", "5": "very high emissions"}


def unexplained_scenarios(text: str) -> list[str]:
    """Scenario names (SSP2-4.5, SSP5-8.5) used without their meaning anywhere in ``text`` (CHG-1127)."""
    lowered = (text or "").lower()
    found = []
    for match in _SSP_CODE.finditer(text or ""):
        meaning = _SCENARIO_MEANING[match.group(1)]
        if meaning not in lowered and match.group(0) not in found:
            found.append(match.group(0))
    return found


def explain_scenarios(text: str) -> str:
    """Add each scenario's meaning after its first mention when the text never gives it (CHG-1127).

    Code fills it in rather than sending the text back: the model omitted the meaning in over half of first drafts
    and fixed it on the retry, which cost a model call per answer for the same result.
    """
    for code in unexplained_scenarios(text):
        meaning = _SCENARIO_MEANING[_SSP_CODE.match(code).group(1)]
        text = text.replace(code, f"{code} ({meaning})", 1)
    return text


_TERMS = (
    (re.compile(r"wet[-‑ ]bulb(?: temperature)?", re.I), "a measure that combines heat and humidity"),
    (re.compile(r"\bhumid heat\b", re.I), "heat and humidity together"),
    (re.compile(r"\bWBGT\b"), "a heat-stress index that combines heat and humidity"),
)


def explain_terms(text: str) -> str:
    """Add a few plain words after the first mention of wet-bulb or WBGT when the text never explains it
    (CHG-1128; the most common plain-language fault after CHG-1127, filled by code like scenario meanings)."""
    if "humidity" in (text or "").lower():
        return text
    for pattern, gloss in _TERMS:
        match = pattern.search(text or "")
        if match:
            end = match.end()
            if text[end:end + 2] != " (":
                text = f"{text[:end]} ({gloss}){text[end:]}"
            break
    return text
