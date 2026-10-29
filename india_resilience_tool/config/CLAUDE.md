# CLAUDE.md — Config Layer (registries, constants, declarative settings)

Applies to: `india_resilience_tool/config/`

Modules: `metrics_registry.py`, `dashboard_bundles.py`, `constants.py`, `variables.py`, `paths.py`

Goal: keep configuration declarative, stable, and safe to import everywhere.

---

## Declarative-only rule

Config modules must remain declarative: constants, registries, and dataclasses only.

- **No side effects at import time** — no filesystem reads, no network calls, no heavy computation.
- **No dependency on `tools/`** or app runtime — config must remain lightweight and importable from any layer.

---

## Stable identifiers

Metric slugs are **effectively public API**. They appear in:
- Processed output paths (`processed/{metric_slug}/...`)
- Saved artifacts and exports
- Dashboard selectors and persisted composites

If a slug or label must change:
- Keep backward compatibility where feasible
- Document the migration explicitly
- Check that all downstream paths and masters are rebuilt

---

## Adding or changing metrics

Every new metric must define:
- Units (explicit)
- Parameters, especially baselines and thresholds
- Which pillar(s) and domain(s) it belongs to in `metrics_registry.py`

`metrics_registry.py` is the **canonical source of truth** for metric definitions. All other config files derive from it.

Any new metric or bundle change must also update registry validation tests if present.

---

## Domain and bundle catalog changes

- `dashboard_bundles.py` declares the ribbon's grouped domains (Thematic / Sector-wise): canonical name, selector label, order and admin levels. Composites are retired (CHG-0779); there are no composite, weight or ruler modules.
- Domain metric lists, including the Sector-wise lists, live in `DOMAINS` in `metrics_registry.py`. A list change changes what the dashboard offers and what `refresh_dashboard_climate_bundles.ps1` refreshes; run `tests/test_metrics_registry.py` and `tests/test_dashboard_bundles.py`.

---

## When to add tests

Config changes are medium risk — misconfiguration propagates quietly into paths and masters.

| Change | Requirement |
|--------|-------------|
| New metric slug or slug rename | Run `tests/test_metrics_registry.py` and `tests/test_config.py`; add a test only if new validation logic is introduced |
| New bundle or composite metric | Run existing tests; confirm downstream masters rebuild correctly |
| Constant or threshold change | Run existing tests; no new test unless the constant feeds scientific logic |
| Import-time side effect introduced | Always fix; add a regression test to confirm clean import |

Run: `python -m pytest -q`
