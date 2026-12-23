# CLAUDE.md — Tools (ops / diagnostics / data prep)

Applies to: `tools/`

Subdirectories: `tools/pipeline/`, `tools/geodata/`, `tools/optimized/`, `tools/runs/`, `tools/data_acquisition/`, `tools/data_prep/`, `tools/diagnostics/`, `tools/legacy/`

Goal: keep non-runtime scripts organized, documented, and safe to run.

---

## Non-negotiables

- `tools/` is **not runtime**: code under `india_resilience_tool/` must never import from `tools/`.
- `tools/legacy/` is **reference-only**: never import from it, never modify it.

---

## Script conventions

- Prefer scripts runnable via `python -m tools.<package>.<module> --help`.
- Use `argparse`; support `IRT_DATA_DIR` / `IRT_PROCESSED_ROOT` via environment variables or explicit flags — no hard-coded paths.
- Keep side effects explicit: document write paths, overwrites, and deletes.
- Add `--dry-run` for any destructive operation.

---

## Destructive flags — always confirm before running

The following flags require explicit user confirmation before Claude Code proposes or runs them:

| Flag | Risk |
|------|------|
| `--full-rebuild` | Wipes entire `processed_optimised/` bundle |
| `--overwrite` on pipeline tools | Overwrites existing processed outputs |
| `--prune-scope` | Deletes stale files inside selected metric/level roots |

Never suggest running these without a `--dry-run` first unless the user has explicitly acknowledged the risk.

---

## Hand-published metrics — never rebuild from `processed`

The five wet-bulb slugs `twb_annual_max`, `twb_annual_mean`, `twb_days_ge_28`, `twb_days_ge_30`,
and `twb_summer_mean` are QDM-corrected in `processed_optimised`. In `processed` they are still
uncorrected (since 2026-10-27; see README.md "Wet-bulb (twb) metrics"). No code guard protects
them yet. Until BL-0031 is done:

- Never propose or run `build_processed_optimised` without `--metric`, with a `twb_*` slug, or with `--full-rebuild`.
- Never propose or run `prepare_dashboard climate-hazards` / `dashboard-package` without an explicit `--metrics` list that leaves out `twb_*`.
- Never recompute `twb_*` into the live `processed` tree and republish it; the routine compute reads uncorrected NEX inputs.
- If a requested task would touch `twb_*` in `processed_optimised`, stop and ask the user first.

---

## Documentation requirement

Every script must be documented in `tools/README.md`:
- Purpose
- Command
- Inputs and outputs

If adding a new script, update `tools/README.md` and `MANIFEST.md` as part of the same change.

---

## Canonical pipeline entry points (quick reference)

```bash
# Full dashboard prep
python -m tools.runs.prepare_dashboard --help

# Climate indices (multiprocess)
python -m tools.pipeline.compute_indices_multiprocess --help

# Build r95p_interannual_variability (Hydropower derived metric)
python -m tools.pipeline.build_r95p_interannual_variability --help

# Build master CSVs
python -m tools.pipeline.build_master_metrics

# Build optimized runtime bundle
python -m tools.optimized.build_processed_optimised --help

# Audit parity
python -m tools.optimized.audit_processed_optimised_parity --help

# Population exposure masters
python -m tools.geodata.build_population_admin_masters --help

# Groundwater district masters
python -m tools.geodata.build_groundwater_district_masters --help
```

For basin, sub-basin, district, and block Atlas preparation and validation, use
the [offline Atlas command reference](../docs/aqueduct_onboarding_methodology.md#command-reference).

---

## Validation

Tools are low testing priority. The right check depends on what the script does:

| Change | Requirement |
|--------|-------------|
| New script or significant refactor | Run with `--help`; run one minimal `--dry-run` path if available |
| Destructive operation added | Always add `--dry-run` support before anything else |
| Shared utility function used by multiple scripts | Run existing tests; add a pytest test if the function implements non-trivial logic |
| CLI argument or path resolution change | Manual `--help` + `--dry-run` check is sufficient |

Run: `python -m pytest -q` after any change that touches shared utilities.
