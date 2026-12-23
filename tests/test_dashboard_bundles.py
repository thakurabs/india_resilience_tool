from __future__ import annotations

from india_resilience_tool.config.dashboard_bundles import (
    DASHBOARD_BUNDLES,
    dashboard_bundle_names,
    grouped_bundle_label,
    is_thematic_bundle,
    validate_dashboard_bundle_specs,
)

_BOTH = ("district", "block")


def test_dashboard_bundle_catalog_is_exact() -> None:
    """Pins the ribbon's domain groups, labels, order and levels (CHG-0779)."""
    observed = [
        (spec.group_key, spec.group_label, spec.canonical_bundle, spec.selector_label, spec.supported_levels)
        for spec in DASHBOARD_BUNDLES
    ]
    thematic = [
        ("Heat Risk", _BOTH),
        ("Drought Risk", _BOTH),
        ("Extreme Rainfall | Flash Flood Risk", _BOTH),
        ("Riverine Flood", _BOTH),
        ("Water Risk", ("district",)),
        ("Heat Stress", _BOTH),
        ("Cold Risk", _BOTH),
        ("Sea Level Rise", _BOTH),
    ]
    sector_wise = [
        "Agricultural Risk",
        "Health Risk",
        "Industrial Risk",
        "Investment / Financial Risk",
        "Infrastructure Risk",
        "Asset Risk (Thermal Power Plants)",
        "Asset Risk (Hydropower Plants)",
        "Life & Livelihood Loss Risk",
    ]
    expected = [
        ("thematic", "Thematic", name, f"Thematic - {name}", levels) for name, levels in thematic
    ] + [
        ("sector_wise", "Sector-wise", name, f"Sector-wise - {name}", _BOTH) for name in sector_wise
    ]
    assert observed == expected


def test_dashboard_bundle_helpers_are_exact() -> None:
    assert validate_dashboard_bundle_specs() == []
    assert grouped_bundle_label("Extreme Rainfall | Flash Flood Risk") == "Thematic - Extreme Rainfall | Flash Flood Risk"
    assert grouped_bundle_label("Sea Level Rise") == "Thematic - Sea Level Rise"
    assert grouped_bundle_label("Population Exposure") == "Population Exposure"
    assert is_thematic_bundle("Sea Level Rise")
    assert not is_thematic_bundle("Health Risk")
    assert "Water Risk" not in dashboard_bundle_names(level="block")
