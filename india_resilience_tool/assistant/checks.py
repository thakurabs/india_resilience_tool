"""Checks on any text the assistant publishes (assessment R2-P03, CHG-0875).

Round 2 checked only the model's explanation; a model-written assumption shown in the notes
still claimed "heat-stress risk for outdoor workers" (R04). These checks apply to every
public field. A blanket ban on the word "risk" would also reject legitimate limits ("hazard
does not establish overall risk"), so a sentence is flagged only when it mentions risk or
vulnerability without one of the caveat forms below.
"""

from __future__ import annotations

import re

RISK_TERMS = re.compile(r"\brisk(?:s|y)?\b|\bvulnerab\w*", re.IGNORECASE)
_NEGATION = r"(?:cannot|can't|can not|unable to|does not|doesn't|do not|don't|did not|is not|isn't|are not|aren't|not)"
_LIMIT_VERBS = (r"(?:measure|measures|assess|assesses|establish|establishes|show|shows|rank|estimate|estimates|"
                r"capture|captures|represent|represents|tell|determine|indicate|indicates|include|includes|cover|"
                r"covers|explain|compare|mean|means|equal|equals)")
CAVEATS = re.compile(
    "|".join([
        rf"\b{_NEGATION}\s+(?:\w+\s+){{0,2}}?{_LIMIT_VERBS}\b",   # "cannot measure overall risk"
        r"\bno (?:approved|composite|overall)\b",                  # "there is no approved heat-risk index"
        r"\bnot (?:a measure of |the same as )?(?:overall )?(?:heat[- ])?risk\b",
        r"\brather than (?:overall )?(?:heat[- ])?risk\b",
        r"\bwithout (?:an? )?(?:approved )?(?:heat[- ])?(?:risk|vulnerability)\b",
        r"\boutside (?:what|the scope)\b",
    ]),
    re.IGNORECASE,
)
_SENTENCES = re.compile(r"(?<=[.!?])\s+|\n+")


def unsupported_claims(text: str) -> list[str]:
    """Sentences that assert risk or vulnerability rather than stating a limit."""
    return [s.strip() for s in _SENTENCES.split(text or "")
            if RISK_TERMS.search(s) and not CAVEATS.search(s)]
