"""Declarative dashboard bundle/domain catalog.

This module is the sole source of truth for dashboard bundle ordering, grouped
selector labels and canonical bundle names. Composites are retired (CHG-0779), so a
bundle is a labelled, grouped dashboard domain with no composite binding.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DashboardBundleSpec:
    """One dashboard-selectable bundle/domain: its group, labels and admin levels."""

    group_key: str
    group_label: str
    canonical_bundle: str
    selector_label: str
    supported_levels: tuple[str, ...]


DASHBOARD_BUNDLES: tuple[DashboardBundleSpec, ...] = (
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Heat Risk",
        selector_label="Thematic - Heat Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Drought Risk",
        selector_label="Thematic - Drought Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Extreme Rainfall | Flash Flood Risk",
        selector_label="Thematic - Extreme Rainfall | Flash Flood Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Riverine Flood",
        selector_label="Thematic - Riverine Flood",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Water Risk",
        selector_label="Thematic - Water Risk",
        supported_levels=("district",),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Heat Stress",
        selector_label="Thematic - Heat Stress",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Cold Risk",
        selector_label="Thematic - Cold Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="thematic",
        group_label="Thematic",
        canonical_bundle="Sea Level Rise",
        selector_label="Thematic - Sea Level Rise",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Agricultural Risk",
        selector_label="Sector-wise - Agricultural Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Health Risk",
        selector_label="Sector-wise - Health Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Industrial Risk",
        selector_label="Sector-wise - Industrial Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Investment / Financial Risk",
        selector_label="Sector-wise - Investment / Financial Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Infrastructure Risk",
        selector_label="Sector-wise - Infrastructure Risk",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Asset Risk (Thermal Power Plants)",
        selector_label="Sector-wise - Asset Risk (Thermal Power Plants)",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Asset Risk (Hydropower Plants)",
        selector_label="Sector-wise - Asset Risk (Hydropower Plants)",
        supported_levels=("district", "block"),
    ),
    DashboardBundleSpec(
        group_key="sector_wise",
        group_label="Sector-wise",
        canonical_bundle="Life & Livelihood Loss Risk",
        selector_label="Sector-wise - Life & Livelihood Loss Risk",
        supported_levels=("district", "block"),
    ),
)

THEMATIC_DASHBOARD_BUNDLES: tuple[DashboardBundleSpec, ...] = tuple(
    spec for spec in DASHBOARD_BUNDLES if spec.group_key == "thematic"
)
SECTOR_WISE_DASHBOARD_BUNDLES: tuple[DashboardBundleSpec, ...] = tuple(
    spec for spec in DASHBOARD_BUNDLES if spec.group_key == "sector_wise"
)
DASHBOARD_BUNDLES_BY_NAME: dict[str, DashboardBundleSpec] = {
    spec.canonical_bundle: spec for spec in DASHBOARD_BUNDLES
}


def get_dashboard_bundle_specs() -> tuple[DashboardBundleSpec, ...]:
    """Return all dashboard bundle specs in canonical selector order."""
    return DASHBOARD_BUNDLES


def get_dashboard_bundle_spec(bundle_name: str) -> DashboardBundleSpec | None:
    """Return one dashboard bundle spec by canonical bundle/domain name."""
    return DASHBOARD_BUNDLES_BY_NAME.get(str(bundle_name or "").strip())


def is_dashboard_bundle(bundle_name: str) -> bool:
    """Return whether a bundle/domain is part of the dashboard bundle catalog."""
    return get_dashboard_bundle_spec(bundle_name) is not None


def is_thematic_bundle(bundle_name: str) -> bool:
    """Return whether a bundle/domain is a Thematic dashboard bundle."""
    spec = get_dashboard_bundle_spec(bundle_name)
    return spec is not None and spec.group_key == "thematic"


def grouped_bundle_label(bundle_name: str) -> str:
    """Return the grouped selector label for a canonical bundle/domain name."""
    spec = get_dashboard_bundle_spec(bundle_name)
    if spec is None:
        return str(bundle_name or "").strip()
    return spec.selector_label


def dashboard_bundle_names(*, level: str | None = None) -> tuple[str, ...]:
    """Return canonical bundle names, optionally filtered to one admin level."""
    level_norm = str(level or "").strip().lower()
    out: list[str] = []
    for spec in DASHBOARD_BUNDLES:
        if level_norm and level_norm not in {v.lower() for v in spec.supported_levels}:
            continue
        out.append(spec.canonical_bundle)
    return tuple(out)


def validate_dashboard_bundle_specs() -> list[str]:
    """Return validation issues for the dashboard bundle catalog."""
    issues: list[str] = []
    seen_names: set[str] = set()
    seen_labels: set[str] = set()
    for spec in DASHBOARD_BUNDLES:
        if spec.canonical_bundle in seen_names:
            issues.append(f"Duplicate dashboard bundle name: {spec.canonical_bundle!r}")
        seen_names.add(spec.canonical_bundle)

        if spec.selector_label in seen_labels:
            issues.append(f"Duplicate dashboard selector label: {spec.selector_label!r}")
        seen_labels.add(spec.selector_label)

        if not spec.supported_levels:
            issues.append(f"Dashboard bundle {spec.canonical_bundle!r} supports no levels.")

    return issues
