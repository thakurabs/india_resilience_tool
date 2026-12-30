"""Climate models the assistant must not use, by metric (CHG-1001).

On 2026-10-19 the project ruled that CMCC-CM2-SR5 and TaiESM1 be dropped from every
metric that needs daily mean, maximum or minimum temperature. Their NEX-GDDP-CMIP6 v1.0
temperature files are defective (NASA Tech Note rev 5): both have a historical daily
minimum about 7.8 °C too warm, and TaiESM1's projections jump 7–9 °C in daily maximum
at the 2015 hand-over. Rainfall-only and humidity-only metrics keep them. See
``docs/diagnostics/qdm_applicability/README.md`` §6.2 and the HANDOFF CHG-0714–0719 row.

The published bundle still contains both models, so the assistant filters them out
when it reads per-model values and recomputes period and yearly ensemble statistics
from the remaining models.
"""

from __future__ import annotations

from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

#: Models with defective temperature inputs (ruling of 2026-10-19).
DEFECTIVE_TEMPERATURE_MODELS: frozenset[str] = frozenset({"CMCC-CM2-SR5", "TaiESM1"})
#: Daily input variables covered by the ruling.
TEMPERATURE_VARIABLES: frozenset[str] = frozenset({"tas", "tasmax", "tasmin"})
#: Said when the user asks for the mean, the web dashboard's own statistic, of a temperature measure (CHG-1329). It goes, with
#: the same words in ``about.RECORDS``, once the data are published without the two models (WR-02).
DASHBOARD_MEAN_NOTE = ("IRT's web dashboard still includes two climate models with faulty temperature data. Ask IRT leaves them "
                       "out, so its means for heat and cold can differ from the dashboard's.")


def uses_temperature(slug: str) -> bool:
    """Whether a published metric is computed from daily temperature.

    WBGT metrics combine temperature with humidity, radiation and wind; some registry
    entries leave ``var`` unset, so they are identified by their slug prefix.
    """
    spec = METRICS_BY_SLUG.get(slug)
    if spec is None:
        raise KeyError(f"Unknown metric: {slug}")
    return spec.var in TEMPERATURE_VARIABLES or slug.startswith("wbgt_")


def excluded_models(slug: str) -> frozenset[str]:
    """Models the assistant must leave out for ``slug`` (empty if none)."""
    return DEFECTIVE_TEMPERATURE_MODELS if uses_temperature(slug) else frozenset()


def daily_excluded_models() -> dict[str, frozenset[str]]:
    """Models to leave out of the daily series, by daily variable."""
    return {variable: DEFECTIVE_TEMPERATURE_MODELS for variable in TEMPERATURE_VARIABLES}
