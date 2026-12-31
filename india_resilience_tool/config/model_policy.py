"""Model-exclusion policy for the qdm_v1 release (CHG-0723; contract §1.7).

Contract: ``docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md`` §1.6-§1.7.

Declarative only: constants plus pure functions over them and the metric registry. No
filesystem reads at import time and no dependency on ``tools/``.

Rule: a model listed in :data:`TEMPERATURE_EXCLUDED_MODELS` is dropped from every metric
whose **scientific dependencies** include ``tas``, ``tasmax`` or ``tasmin``. Precipitation-only
metrics keep it. Dependencies are the metric's physical input variables, not its storage
source: corrected wet-bulb is later read as a ``twb`` file (§1.3), but it still descends from
``tas``, so it stays excluded.

Enforced at the compute planner (``SKIP_REASON_DEFECTIVE_TEMPERATURE_INPUTS``), the district
and block ensemble steps, ``master_builder._collect_district_data`` / ``_collect_block_data``
and the WBGT publishers (via :func:`validate_roster`).
"""

from __future__ import annotations

import hashlib
import json
from types import MappingProxyType
from typing import Iterable, Mapping, Sequence

from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

MODEL_POLICY_VERSION = "model-policy-v1"

#: Variables whose defect excludes a model from a metric.
TEMPERATURE_VARIABLES: frozenset[str] = frozenset({"tas", "tasmax", "tasmin"})

#: Models whose NEX-GDDP-CMIP6 temperature files are defective (user decision 2026-10-19,
#: CHG-0719; evidence in docs/diagnostics/qdm_applicability/README.md §6.2).
#:
#: NASA NEX-GDDP-CMIP6 Tech Note, rev. 5, 1 Feb 2024
#: (https://www.nccs.nasa.gov/wp-content/uploads/2024/03/NEX-GDDP-CMIP6-Tech_Note_4.pdf):
#:
#: - CMCC-CM2-SR5: "Original GCM tasmax & tasmin output retracted by CMCC" (the CMCC errata
#:   for the CMIP6 submission). No reprocessed NASA version is listed.
#: - TaiESM1: "The original TaiESM1 tasmax and tasmin outputs from the historical experiment
#:   were retracted and replaced in the CMIP6 archive." NASA reprocessed tas, tasmax and tasmin
#:   as v1.1 (Aug 2023); every file on disk is v1.0.
#:
#: On disk both models carry historical tasmin about 7.8 C too warm and a constant 4.8 C
#: day-night range; ``tas`` is the midpoint of the faulty pair, so tas and wet-bulb inherit it.
#: Their humidity and precipitation are normal.
TEMPERATURE_EXCLUDED_MODELS: Mapping[str, str] = MappingProxyType(
    {
        "CMCC-CM2-SR5": "tasmax/tasmin retracted by CMCC (NASA Tech Note rev 5, CMCC errata); NEX v1.0 defective",
        "TaiESM1": "historical tasmax/tasmin retracted and replaced (NASA Tech Note rev 5); NEX v1.0 defective",
    }
)

#: Metrics whose registry entry declares no input variables, with the inputs they consume.
#: Route B outdoor WBGT reads tas, tasmax and huss for calibration plus rsds and sfcWind
#: (``tools/diagnostics/wbgt_route_b_prepare.py`` ENSEMBLE_MODELS docstring).
DECLARED_DEPENDENCIES: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        slug: ("tas", "tasmax", "huss", "rsds", "sfcWind")
        for slug in (
            "wbgt_outdoor_route_b_days_ge_28",
            "wbgt_outdoor_route_b_days_ge_30",
            "wbgt_outdoor_route_b_days_ge_32",
            "wbgt_outdoor_route_b_annual_mean",
            "wbgt_outdoor_route_b_annual_max",
        )
    }
)

#: Derived variables and the raw variables they descend from.
VARIABLE_ANCESTRY: Mapping[str, tuple[str, ...]] = MappingProxyType({"twb": ("tas", "hurs")})


class ModelPolicyError(ValueError):
    """A model roster violates the model-exclusion policy."""


def _expand(variables: Iterable[str]) -> frozenset[str]:
    out: set[str] = set()
    for var in variables:
        out.add(var)
        out.update(VARIABLE_ANCESTRY.get(var, ()))
    return frozenset(out)


def _dependencies(slug: str, var: object, vars_: object) -> frozenset[str]:
    if slug in DECLARED_DEPENDENCIES:
        return _expand(DECLARED_DEPENDENCIES[slug])
    variables = tuple(vars_ or ()) or ((var,) if var else ())
    return _expand(str(v) for v in variables)


def scientific_dependencies(slug: str) -> frozenset[str]:
    """Return the physical input variables a registered metric depends on, including ancestry.

    Raises ``KeyError`` for a slug unknown to both the registry and
    :data:`DECLARED_DEPENDENCIES`, so an unregistered slug can never bypass the policy.
    """
    if slug in DECLARED_DEPENDENCIES:
        return _dependencies(slug, None, None)
    spec = METRICS_BY_SLUG.get(slug)
    if spec is None:
        raise KeyError(f"Unknown metric slug for model policy: {slug!r}")
    return _dependencies(slug, spec.var, spec.vars)


def metric_dependencies(metric: Mapping[str, object]) -> frozenset[str]:
    """Dependencies of a pipeline metric dict (``slug``, ``var``/``vars``) as the planner holds it."""
    return _dependencies(str(metric.get("slug") or ""), metric.get("var"), metric.get("vars"))


def _excluded_for(dependencies: frozenset[str]) -> frozenset[str]:
    return frozenset(TEMPERATURE_EXCLUDED_MODELS) if dependencies & TEMPERATURE_VARIABLES else frozenset()


def is_temperature_dependent(slug: str) -> bool:
    """True if the metric depends on tas, tasmax or tasmin."""
    return bool(scientific_dependencies(slug) & TEMPERATURE_VARIABLES)


def excluded_models(slug: str) -> frozenset[str]:
    """Return the models the policy excludes from ``slug`` (empty for non-temperature metrics)."""
    return _excluded_for(scientific_dependencies(slug))


def excluded_models_for_metric(metric: Mapping[str, object]) -> frozenset[str]:
    """As :func:`excluded_models`, from a pipeline metric dict rather than a registry lookup."""
    return _excluded_for(metric_dependencies(metric))


def allowed_models(slug: str, candidates: Sequence[str]) -> list[str]:
    """Return ``candidates`` minus the models excluded from ``slug``, order preserved."""
    banned = excluded_models(slug)
    return [m for m in candidates if m not in banned]


def validate_roster(slug: str, models: Iterable[str]) -> None:
    """Raise :class:`ModelPolicyError` if ``models`` contains a model excluded from ``slug``."""
    bad = sorted(set(models) & excluded_models(slug))
    if bad:
        raise ModelPolicyError(
            f"{slug}: roster contains models excluded for defective temperature inputs: {bad}"
        )


def model_policy_hash() -> str:
    """SHA-256 over the canonical policy content; markers and the release matrix record it."""
    payload = {
        "version": MODEL_POLICY_VERSION,
        "temperature_variables": sorted(TEMPERATURE_VARIABLES),
        "temperature_excluded_models": sorted(TEMPERATURE_EXCLUDED_MODELS),
        "declared_dependencies": {k: list(v) for k, v in sorted(DECLARED_DEPENDENCIES.items())},
        "variable_ancestry": {k: list(v) for k, v in sorted(VARIABLE_ANCESTRY.items())},
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest()
