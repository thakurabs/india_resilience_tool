"""Sections of IRT's Technical Guidance Note for the N2 ``read_guidance`` tool (CHG-1271).

``explain_term`` gives short reviewed summaries; this module gives the note's own text, one section at a time, for
questions that need more: how a measure is calculated, why a method was chosen, what a figure shows. The text is
``technical_guidance_note_live.md``, a snapshot of the live note the assistant cites (irt.resilience.org.in/
technical-documentation, the method source named by the user on 2026-12-23), written by
``tools/docs/snapshot_guidance_note.py``. ``docs/technical_guidance_note.md`` is not used: it lacks the live note's
sea-level sections (§2.5, §5.6, A.7) and other edits. The model picks a section; code returns its text as written,
so the model never explains the method from memory (AE-19). Figures appear as their captions; the References
section is left out.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

#: The snapshot of the live note, beside this module.
NOTE_PATH = Path(__file__).resolve().with_name("technical_guidance_note_live.md")

#: A section longer than this is cut at a paragraph boundary, with a marker (the longest, 5.1, is about 9,500).
MAX_CHARS = 10_000

#: CHG-1274: fixed notes for sections that describe the web app, not what Ask IRT shows. §4.3 says IRT "calculates
#: the ensemble mean" and the webapp defaults to it; Ask IRT shows the median by default (user ruling 2026-11-28,
#: kept 2026-12-27, option 1). Persona run 6: after reading §4.3, PD-07 was told in all three runs that the values
#: were the ensemble mean while every result said median, and in r6a the medians were "corrected" to means.
SECTION_NOTES: dict[str, str] = {
    # CHG-1275: the dashboard's default stated (user, 2026-12-27); the mean on request.
    "4.3": ("IRT publishes both the mean and the median of the climate models. IRT's web dashboard shows the mean by "
            "default. Ask IRT shows the median by default, or the mean when the user asks for it or where only the "
            "mean is published, and says which under each answer."),
}

_HEADING = re.compile(r"^(#{2,4})\s+(?:(\d+(?:\.\d+)*)\.?|([A-Z]\.\d+)|Appendix ([A-Z]):)\s+(.*)$")


@dataclass(frozen=True)
class Section:
    """One numbered section of the note: its id (``5.3.3``, ``A.1``), title and text below the heading."""

    id: str
    title: str
    text: str


def _clean(lines: list[str]) -> str:
    text = "\n".join(lines).strip()
    return re.sub(r"\n{3,}", "\n\n", text)


def parse(markdown: str) -> dict[str, Section]:
    """The numbered sections of the note, in order; text before the first heading is skipped."""
    sections: dict[str, Section] = {}
    current: tuple[str, str] | None = None
    body: list[str] = []
    for line in markdown.splitlines():
        if line.startswith("#"):
            if current:
                sections[current[0]] = Section(current[0], current[1], _clean(body))
            match = _HEADING.match(line)
            current = (match.group(2) or match.group(3) or match.group(4), match.group(5).strip()) if match else None
            body = []
        elif current:
            body.append(line)
    if current:
        sections[current[0]] = Section(current[0], current[1], _clean(body))
    return {key: section for key, section in sections.items() if section.text}


@lru_cache(maxsize=1)
def sections(path: Path = NOTE_PATH) -> dict[str, Section]:
    """The note's sections, read once; an empty dict when the note is missing (the tool then says so)."""
    try:
        return parse(path.read_text(encoding="utf-8"))
    except OSError:
        return {}


def section_text(section: Section) -> str:
    """The section's text, cut at a paragraph boundary when longer than ``MAX_CHARS``."""
    if len(section.text) <= MAX_CHARS:
        return section.text
    cut = section.text.rfind("\n\n", 0, MAX_CHARS)
    return section.text[:cut if cut > 0 else MAX_CHARS].rstrip() + "\n\n[Section continues in the note.]"


def contents() -> list[dict[str, str]]:
    """The section ids and titles, for a call without a section."""
    return [{"section": s.id, "title": s.title} for s in sections().values()]
