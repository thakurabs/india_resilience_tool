"""Runtime helpers for dashboard bundle-domain visibility and labels."""

from __future__ import annotations

from pathlib import Path

import streamlit as st

from india_resilience_tool.app.geography import list_available_states_from_processed_root
from india_resilience_tool.config.dashboard_bundles import (
    DashboardBundleSpec,
    get_dashboard_bundle_spec,
    get_dashboard_bundle_specs,
    grouped_bundle_label,
)
from india_resilience_tool.config.metrics_registry import get_metrics_for_domain
from india_resilience_tool.data.master_loader import resolve_preferred_master_path
from india_resilience_tool.data.optimized_bundle import list_optimized_states_for_metric_root
from paths import get_master_csv_filename, resolve_processed_optimised_root, resolve_processed_root


def _level_norm(level: str) -> str:
    return str(level or "").strip().lower()


def _path_exists(path: Path) -> bool:
    """Return True when a path or its preferred Parquet companion exists."""
    return resolve_preferred_master_path(path).exists()


def _spec_supports_level(spec: DashboardBundleSpec, *, level: str) -> bool:
    supported = {value.lower() for value in spec.supported_levels}
    return _level_norm(level) in supported


def _metric_has_admin_masters(slug: str, *, level: str, data_dir: Path) -> bool:
    """Return True when one metric has at least one admin master for ``level``.

    Checks the optimized bundle first, then the legacy processed tree, matching
    the resolution order used for dashboard master loading. Only file presence
    is tested, so this stays cheap enough to run for every domain member.
    """
    level_norm = _level_norm(level)
    optimized_root = resolve_processed_optimised_root(slug, data_dir=data_dir, mode="portfolio")
    if list_optimized_states_for_metric_root(optimized_root, level=level_norm):
        return True

    legacy_root = resolve_processed_root(slug, data_dir=data_dir, mode="portfolio")
    if not legacy_root.exists():
        return False
    master_name = get_master_csv_filename(level_norm)
    states = list_available_states_from_processed_root(str(legacy_root.resolve()))
    return any(_path_exists(legacy_root / state_name / master_name) for state_name in states)


@st.cache_data(show_spinner=False)
def dashboard_bundle_is_valid_for_level(
    bundle_name: str,
    *,
    level: str,
    data_dir: Path,
) -> bool:
    """Return whether a dashboard bundle domain has data to show for a level.

    A bundle domain is shown when any of its selectable member metrics has admin
    masters for the level. Composites are retired from the dashboard (CHG-0755),
    so the bundle's composite master is no longer consulted.
    """
    spec = get_dashboard_bundle_spec(bundle_name)
    if spec is None or not _spec_supports_level(spec, level=level):
        return False

    member_slugs = get_metrics_for_domain(bundle_name, spatial_family="admin", level=_level_norm(level))
    return any(_metric_has_admin_masters(slug, level=level, data_dir=data_dir) for slug in member_slugs)


def available_dashboard_bundle_names(
    *,
    level: str,
    data_dir: Path,
    landing_only: bool = False,
) -> list[str]:
    """Return canonical dashboard bundle names valid for one admin level."""
    out: list[str] = []
    for spec in get_dashboard_bundle_specs():
        if landing_only and not spec.show_in_landing:
            continue
        if not _spec_supports_level(spec, level=level):
            continue
        if dashboard_bundle_is_valid_for_level(spec.canonical_bundle, level=level, data_dir=data_dir):
            out.append(spec.canonical_bundle)
    return out


def dashboard_bundle_display(bundle_name: str) -> str:
    """Return the grouped display label for one bundle/domain name."""
    return grouped_bundle_label(bundle_name)
