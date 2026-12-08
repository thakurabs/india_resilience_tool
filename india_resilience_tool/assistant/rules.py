"""Usage rules for the model and the answer (ARCHITECTURE.md section 15.7).

Declarative only. Each rule is one fact with a reason. ``enforcement`` says how it is
applied: ``code`` (validator or checks act on it), ``disclose`` (the answer must carry
``disclosure``), or ``advise`` (prompt text only). All rules here are ``draft``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Sequence


@dataclass(frozen=True)
class UsageRule:
    """One model-facing rule attached to a scope (``global``, a family, or a metric slug)."""

    id: str
    scope: str
    text: str
    enforcement: str
    disclosure: Optional[str] = None
    source: str = "ARCHITECTURE.md 15.7"
    status: str = "draft"


RULES: tuple[UsageRule, ...] = (
    UsageRule(
        id="R-TEMPORAL-MODEL-HISTORY",
        scope="climate-model",
        text=(
            "All values are climate model output. 'historical' means model runs for past years, "
            "not observed weather records; never describe them as observations."
        ),
        enforcement="disclose",
        disclosure="Values are estimates from a set of global climate models (CMIP6), not observed records.",
    ),
    UsageRule(
        id="R-UNSUPPORTED-OBSERVED",
        scope="global",
        text=(
            "Questions about the observed record need observed daily series; where none are installed "
            "for the place and variable, say so instead of answering from model runs."
        ),
        enforcement="advise",
    ),
    UsageRule(
        id="R-NO-CAUSES",
        scope="global",
        text=(
            "Explain differences only with the returned values and calculations; do not offer "
            "causes (urbanisation, land use, policy) that the data does not contain."
        ),
        enforcement="advise",
    ),
    UsageRule(
        id="R-NO-COMPOSITE",
        scope="global",
        text=(
            "There is no approved overall risk score. Never combine metrics with weights; rank on one "
            "metric, or screen on conditions the user states."
        ),
        enforcement="code",
    ),
    UsageRule(
        id="R-HAZARD-NOT-RISK",
        scope="global",
        text=(
            "Every metric measures a climate hazard, not risk: risk also depends on who is exposed "
            "and how vulnerable they are. Never call a metric value 'risk', and never confirm or "
            "deny a claim about risk from one hazard metric; say which place is higher on that metric."
        ),
        enforcement="code",
        source="CHG-0863 assessment R03/R05; CHG-0864",
    ),
    UsageRule(
        id="R-NO-ADVICE",
        scope="global",
        text=(
            "Recommending interventions or policies is out of scope (D3 option A); the request is "
            "declined with the named district's hazard profile and pointers to official plans."
        ),
        enforcement="code",
        source="ARCHITECTURE.md 15.7; CHG-0868",
    ),
    UsageRule(
        id="R-BLOCKS-WITHIN-STATE",
        scope="global",
        text="Block answers rank the blocks of one named state; other analyses are at district level.",
        enforcement="code",
    ),
    UsageRule(
        id="R-HEAT-THRESHOLDS-DISTINCT",
        scope="heat",
        text=(
            "Threshold metrics are not interchangeable: days at or above 30 C, 35 C, wet-bulb "
            "28 C and WBGT 30 C measure different conditions. Say which metric was used; there "
            "is no days-above-40 C metric."
        ),
        enforcement="advise",
    ),
    UsageRule(
        id="R-HEAT-WBGT-OUTDOOR-VS-SHADE",
        scope="heat",
        text=(
            "Outdoor WBGT and shaded WBGT describe different exposure; do not substitute one for "
            "the other. For outdoor work, prefer outdoor WBGT."
        ),
        enforcement="advise",
    ),
    UsageRule(
        id="R-HEAT-HUMIDITY",
        scope="heat",
        text=(
            "Humid-heat metrics come from the published pipeline; never compute a heat index "
            "from separate temperature and humidity values."
        ),
        enforcement="code",
    ),
)


def rules_for(slugs: Sequence[str], families: Sequence[str] = ("heat", "climate-model")) -> list[UsageRule]:
    """Return global rules plus rules for the given families and metric slugs."""
    wanted = {"global", *families, *slugs}
    return [rule for rule in RULES if rule.scope in wanted]
