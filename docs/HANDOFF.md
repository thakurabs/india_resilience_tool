# HANDOFF — India Resilience Tool (IRT)

This file is the **persistent** project handoff + change ledger used by AI agents.

## Update policy (important)

- Agents MUST NOT modify this file unless the user confirms applied work in the format:
  - `Applied CHG-0007`
  - `Applied: CHG-0007, CHG-0008; Rejected: CHG-0006`

Until then, agents should keep the working ledger **in chat** and produce a
**PERFECT HANDOFF POINT** section at the end of any session-ending message.

---

## Current Working Snapshot

- Snapshot Source: git
- Live checkout: branch `add_flood_depth` @ `66ba9a6` + this HANDOFF commit, 56 commits ahead of origin (includes a parallel session's figure and QA-log commits), untracked scratch/diagnostics only
- Release worktree: `D:/projects/irt_release_qdm_v1` (WSL `/mnt/d/projects/irt_release_qdm_v1`), branch `release/qdm_v1` @ `3b7115f`, clean apart from untracked `.scratch/` and the CHG-0727 test fix (uncommitted there)
- Nothing pushed
- Last Updated: 2026-10-29 (UTC); coastal section 2026-11-22 (CHG-0954 at `075da29`, branch then 85+ commits beyond `d1c8098`, not pushed); assistant section 2026-11-22 (CHG-0959, code at `e2fabc3`)
- Notes:
  - Active programme: the qdm_v1 bias-correction release, specified by `docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md` (CHG-0720, rev 6, frozen 2026-10-21). The release-branch copy carries amendments of 2026-10-21 (§1.4) and 2026-10-22 (§2.5).
  - Contract §8 steps 1–6 are done (CHG-0720..0723, CHG-0725, CHG-0726). Resume at **§8 step 7** (builder, then pilot; CHG-0728). Steps 2–9 are committed only on `release/qdm_v1`, never on the live checkout (§1.12).
  - Frozen release matrix: roster hash `023e5921ced898cdfe0dccedb6fdb5203722a092be222a2facdd64f873b43643`; matrix hash `fc961d0ace97f0d2ee12a8bbfed0ce408205996e47a6a89cc34070072a0b5f77` (re-frozen in CHG-0725 for method-version bumps; was `98906f57…`). Model counts: corrected temperature 21, corrected wet-bulb 19, tas-only 22, WBGT 16. Admin units: 784 districts, 7,137 blocks.
  - **processed_optimised vendor cleanup (CHG-0748..0784, 2026-10-28/29) is complete.** Composite indices are fully removed: `processed_optimised` holds no composite, Glance or colour-scale data (archived to `IRT_DATA_DIR/_archive_composites_glance_20261028/`), the 15 `processed/composite_*` source trees were deleted, and no composite, proposal-bundle, bundle-weight or frozen-ruler code remains. Every published metric still has a builder (see Open Threads).
  - The pre-September notes below (Heat Risk pilot, CHG-0349..0361) are historical; the pilot tool was deleted in CHG-0779, so its open CHG-0355..0360 are superseded.

---

## Global Change Ledger

| Change ID | Status | Files | Summary | Tests / Checks | Snapshot | Notes |
|---|---|---|---|---|---|---|
| CHG-0028 | APPLIED (user-confirmed) | `india_resilience_tool/config/proposal_bundles.py`, `tests/test_proposal_bundle_config.py`, `docs/lens_scoring_methodology.md`, `MANIFEST.md` | Industrial Risk bundle rewritten to lens dossier §7 (4 rules: rx1day, rx5day, cdd, txge35) with absolute+change+impact weights, `weight_mode="explicit_normalized"`, `min_available_rule_weight_fraction=0.70`. | `pytest -q` on `tests/test_proposal_bundle_config.py` passes (incl. new `test_industrial_risk_matches_lens_dossier_section_7`). Yearly-ensemble/yearly-model artifacts (4790+2063 tasks) wrote without failure on `--level admin` rebuild. | ea98c3e | Source-masters provenance verified before commit per user constraint. |
| CHG-0029 | APPLIED (user-confirmed) | `india_resilience_tool/compute/extreme_rainfall_gridfirst.py`, `tests/test_extreme_rainfall_gridfirst.py`, `tests/test_metrics_registry.py`, `docs/extreme_rainfall_flash_flood_methodology_v2.md`, `docs/climate_risk_indicator_inventory.md`, `MANIFEST.md` | Migrated CDD (`pr_consecutive_dry_days_lt1mm`) admin path to grid-first compute via new `_cdd` mirror of `_cwd`; added to `EXTREME_RAINFALL_GRIDFIRST_SLUGS`; added dispatcher elif branch; relaxed metric-registry invariant from `==` to `.issubset(...)` since the frozenset is now the dispatcher source-of-truth and may carry co-located non-bundle metrics. | `pytest -q` passes incl. 2 new CDD grid-first tests and the relaxed bundle-membership invariant. Yearly-ensemble CDD artifacts wrote without failure. | ea98c3e | Hydro/sub-basin CDD remains on the legacy polygon-first path (explicitly out of v2 dossier scope). |
| CHG-0031 | SUGGESTED | `tools/optimized/build_processed_optimised.py` | Reconcile builder plan vs. parity auditor plan for `--level admin` non-scoped geometry. `_geometry_tasks` should plan `adm1.geojson` and `admin_block_index.parquet` by default (without requiring `--include-shared-admin-artifacts`) when no `--state` is provided, so the auditor's expected artifacts match the builder's produced artifacts. Last toucher: `2a83461` (CHG-0026 work). | Add a planner test asserting `geometry == 4` for `--level admin` without state scope. Verify `parity_report.json` `issue_count` drops to 0 after re-run. | ea98c3e | Not blocking CHG-0028/CHG-0029 — the issue is in a code path neither CHG touched; surfaced during CHG-0029 verification. `--include-shared-admin-artifacts` does NOT currently cure the issue (geometry remains at 2). |
| CHG-0032 | APPLIED (user-confirmed) | `india_resilience_tool/config/proposal_bundles.py`, `docs/lens_scoring_methodology.md` (new §12 + renumber §12→§13, §13→§14), `tests/test_proposal_bundle_config.py`, `tests/test_proposal_bundle_builder.py`, `tests/test_proposal_bundle_per_lens_persistence.py`, `README.md`, `docs/proposal_bundle_methodology.md`, `docs/bundle_calculation_audit.md`, `MANIFEST.md` | Agricultural Risk lens migration: 7 rules rewritten with absolute+change+impact decomposition, `weight_mode="explicit_normalized"`, `min_available_rule_weight_fraction=0.70`. TXx impact band reset to self-derived 35-45°C (rice/wheat reproductive heat-sterility onset; IMD plains heatwave saturation) replacing the retired 40-45°C human-heatwave band. Six other rules carry self-derived LOW-confidence bands per §4 protocol; TNle10 zone caveat deferred to BL-0020. Rule-weight reshuffle: TXx 0.10→0.15, TNle10 0.20→0.15. | `pytest -q tests/test_proposal_bundle_config.py tests/test_proposal_bundle_builder.py tests/test_proposal_bundle_per_lens_persistence.py` = 37 passed, 0 failed. Full-suite 10 failures are pre-existing baseline (env: openpyxl missing; unrelated code paths: ribbon/master_freshness/timeseries/bundle_scores/SPI smoke/R95p test-spec mismatch) — none introduced by this CHG. | ea98c3e (dirty) | Artifact rebuild deferred to BL-0021 (CHG-0032-RT). This box never carried the upstream `master_metrics_by_*.csv` files for the 6 non-TXx rules (and 3 of those rules — SPI3 episodes, SPI3 longest, TNle10 — are absent from `processed_optimised/metrics/` too), so the rebuild belongs on the data-prod environment. |
| CHG-0230 | APPLIED (user-confirmed) | `docs/dead_code_redundancy_purge_plan.md` | Reachability-inventory amendment: AST import-closure method (dashboard seed `main.py` + 21 pipeline seed modules from `prepare_dashboard`), verified live-feature map (85/98 non-test package modules dashboard-live, 11 pipeline-only live, 1 truly dead: `app/adm2_cache.py`), dynamic-import pitfalls (`app/assets` via `ASSET_PACKAGE`, `compute_indices_bootstrap` via `__import__`), plus new deletion work packages CHG-0231 (orphan code/scripts), CHG-0232 (stale-docs disposition), CHG-0233 (doc-only tools); CHG-0227 sweep list extended; ledger updated. | Evidence commands re-run at 861f44c (adm2_cache refs = 4 expected files; 20 unique `tools.*` planned strings; closure counts match; 4 diagnostics zero-ref). Doc-only change; no pytest per risk table. | 861f44c | CHG-0231/0232/0233 remain SUGGESTED — each executes later under its own approval + CHG-0223 quarantine. `compute_indices.py` retirement is an ASK-USER checkpoint; `compute_indices_bootstrap.py` confirmed LIVE (corrects prior draft). |
| CHG-0349 | APPLIED (user-confirmed) | `tools/diagnostics/heat_risk_national_ruler_pilot.py` | Decoupled roster/area loading from map rendering and state-filtered geometry loading; added strict/degraded geometry modes. | Included in 9/9 targeted tests and successful three-state no-map smoke. | a0ab120 | Review found strict mode did not reject a partially missing requested shard or every unusable district area; follow-up tracked under CHG-0355. |
| CHG-0350 | APPLIED (user-confirmed) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py` | Composite and sub-composite coverage denominators now use total configured bundle weights; added metric fit report and warning for pool-wide missing metrics. | Targeted pilot tests: 9 passed. Smoke fitted 14/14 metrics under both rulers. | a0ab120 | Diagnostic correctness change; does not alter fitted metric rulers. |
| CHG-0351 | APPLIED (user-confirmed) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py` | Scoring and coverage share a finite-value mask, so infinities are not reported as covered. | Targeted pilot tests: 9 passed. | a0ab120 | — |
| CHG-0352 | APPLIED (user-confirmed) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tools/README.md`, `MANIFEST.md` | Removed unsupported block mode; pilot is explicitly district-only. | Targeted tests and `--help` completed successfully. | a0ab120 | — |
| CHG-0353 | APPLIED (user-confirmed) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `docs/national_absolute_scale_pitfalls.md` | Exact empirical mid-rank CDF now drives the CDF ruler; 21-knot approximation error is measured and exact support is written separately. | Smoke support: 5,782 knots across 14 metrics; support counts/monotonicity verified. Max metric grid21 score error: 4.1443. | a0ab120 | Methodology-impacting change. Exact CDF has an open score range by construction. |
| CHG-0354 | APPLIED (user-confirmed) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `tools/README.md`, `MANIFEST.md`, `docs/national_absolute_scale_pitfalls.md` | Canonical geometry roster defines the expected universe; coverage is emitted by state × metric × slice with national totals and roster reconciliation. | Three-state smoke: 413 master/grid rows, zero missing roster districts, zero orphan master keys. | a0ab120 | Reconciliation labels and degraded-mode output need follow-up under CHG-0356. |
| CHG-0355 | SUPERSEDED (by CHG-0779) | — | Original combined follow-up proposal for strict requested-shard and per-district area validation. | — | a0ab120 | The dirty implementation split this proposal into CHG-0356 and CHG-0357. Resolve/supersede this ledger entry when the user rules on that split. |
| CHG-0356 | SUPERSEDED (by CHG-0779) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py` | Fail strict mode when any explicitly requested state geometry shard is missing; allow partial shards only in degraded mode. | New tests are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0357 | SUPERSEDED (by CHG-0779) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `docs/national_absolute_scale_pitfalls.md` | Require finite `area_m2 > 0` for every retained district in strict mode; warn/exclude invalid areas in degraded mode. | New tests are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0358 | SUPERSEDED (by CHG-0779) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `docs/national_absolute_scale_pitfalls.md` | Separate roster districts with no master row from those with master rows but no finite value. | New tests are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0359 | SUPERSEDED (by CHG-0779) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py` | Preserve the `roster_reconciliation.csv` output contract in degraded/no-roster and empty-master runs. | New test is present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0360 | SUPERSEDED (by CHG-0779) | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `tools/README.md`, `MANIFEST.md` | Avoid concatenating empty CDF support frames and correct the stale `--states` help/contract text. | Changes are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0361 | APPLIED (user-confirmed) | `docs/HANDOFF.md` | Persisted the Heat Risk pilot implementation review, validation evidence, live dirty-tree state, pending follow-ups, and exact resume steps for compaction. | Documentation-only; checked diff and repository status. | a0ab120 + dirty | Administrative handoff update requested directly by the user. |
| CHG-0704 | APPLIED (user-confirmed) | `docs/diagnostics/qdm_applicability/` | QDM applicability across deployed metrics; Twb>=28 humidity-threshold inflation documented. | Diagnostic write-up. | b18a751 | — |
| CHG-0705 | APPLIED (user-confirmed) | `docs/diagnostics/qdm_applicability/` | Precipitation QDM applicability against IMD 1990–2010, window sensitivity; corrected the ERA5 CDD claim. | Diagnostic run and write-up. | caf9996 | — |
| CHG-0706 | APPLIED (user-confirmed) | IMD downloader | IMD downloader extended to tmax/tmin; never replaces existing files. | Download completed. | 1131afe | — |
| CHG-0707 | APPLIED (user-confirmed) | `docs/diagnostics/qdm_applicability/` | tasmax/tasmin metrics and aridity scored against IMD Tmax/Tmin. | Diagnostic run and write-up. | 1c2e11c | — |
| CHG-0708 | APPLIED (user-confirmed) | ERA5 acquisition | Hourly ERA5 t2m/d2m for India 1990–2010 as the national humidity reference. | Download verified. | 1e7834b | — |
| CHG-0709–CHG-0713 | APPLIED (user-confirmed) | `docs/diagnostics/qdm_applicability/` | National ERA5 daily humidity reference on the NEX grid; wet-bulb QDM tests A/B on all 4,625 land cells, districts, map impact; README §7 write-up. | Diagnostic runs and write-ups. | e248682, e932ab5, b4dc757, d04538a | — |
| CHG-0714–CHG-0719 | APPLIED (user-confirmed) | `docs/diagnostics/qdm_applicability/` | Station checks, all-model QDM tests, and the CMCC-CM2-SR5/TaiESM1 defective temperature files (NASA Tech Note rev 5). | Diagnostic runs and write-ups. | 02bf92c | Ruling 2026-10-19: drop both models from every temperature-based metric. |
| CHG-0720 | APPLIED (user-confirmed) | `docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md` | qdm_v1 rollout contracts, revision 6, frozen. | Documentation only. | ba77614 | Spec for every later qdm_v1 CHG. |
| CHG-0721 | APPLIED (user-confirmed) | `india_resilience_tool/compute/qdm.py`, `qdm_io.py`, tests, `tools/diagnostics/qdm_v1_parity.py` | Production QDM core, units/Stull/serialization contracts. | Gate V1 PASS: 80,230 of 80,231 corrections bitwise identical, max diff 2.4e-9; qdm tests pass. | fe6630a (release/qdm_v1) | — |
| CHG-0722 | APPLIED (user-confirmed) | `tools/pipeline/build_qdm_geography.py`, `config/qdm_v1/{geography,temp_eligibility,twb_eligibility}.parquet`, tests | Geography and eligibility artifacts; §1.4 amendment (IMD box rule >= 99 % valid days; 111 mainland cells pass through raw; Himalaya 480 masked / 100 low). | Land mask identical across 1,932 files; G5 counts recorded; 38 qdm tests pass. | 46eab1b (release/qdm_v1) | — |
| CHG-0723 | APPLIED (user-confirmed) | `config/model_policy.py`, `tools/pipeline/build_release_matrix.py`, `check_release_universe.py`, `compute_indices_multiprocess.py`, `compute/master_builder.py`, WBGT tools, tests, docs, `config/qdm_v1/{release_matrix,release_units,permitted_missing}.parquet`, contract §2.5 | Model-exclusion policy and enforcement (planner, ensembles, masters, WBGT 18→16); release matrix with frozen rosters; universe check; 2026-10-22 rulings (KIOST-ESM out of wet-bulb; KACE-1-0-G kept; previous-December 1989/2019 read raw). | 51 new tests pass; targeted suites 348 pass, 4 fail identically at 46eab1b (pre-existing); `--check-frozen` clean. | 4a2bfa4, 01c31c8 (release/qdm_v1) | Full suite deferred to the §5 step 11 gate. |
| CHG-0724 | APPLIED (user-confirmed) | `docs/HANDOFF.md` | Persisted the qdm_v1 programme state (CHG-0704..0723), rulings, open threads and resume steps. | Documentation only. | ba77614 + dirty | Administrative handoff update requested directly by the user. |
| CHG-0725 | APPLIED (user-confirmed) | `india_resilience_tool/data/corrected_catalog.py`, `config/input_policy.py`, `compute/task_sources.py`, `tools/pipeline/{build_corrected_catalog,corrected_input_preflight,compute_indices_multiprocess}.py`, tests, docs, `config/qdm_v1/` matrix, contract (29 Feb ruling) | §8 step 5: catalog generations, identity chain and root ownership (release catalog expects 8,723 keys); §1.2 `check_policy` table; source-role model and task source identity; preflight (exit 0/3/4); `resolve_task_sources` wired through planner, worker, prewarm, all 7 historical lookups, markers and grid-first sidecars; corrected modes refuse non-matrix slugs and raw-policy matrix rows; method versions bumped (heat-stress -3, heat-risk/cold-risk -2, aridity -3, PET cube -3); matrix re-frozen. | New suites 24 + 24 + 39 pass; targeted set 638 pass, 2 fail identically at 01c31c8 (pre-existing); `--check-frozen` clean. | accfd3f, 982779e, 0722ed7 (release/qdm_v1) | Full suite deferred to the §5 step 11 gate. Builder-lease liveness is a stopgap until step 6. |
| CHG-0726 | APPLIED (user-confirmed) | `india_resilience_tool/data/lock_records.py`, `tools/pipeline/release_lock.py`, six writers (compute, masters, optimised bundle, state values, Route B and shade publishers), `india_resilience_tool/data/corrected_catalog.py`, `environment.yml`, `tests/test_release_lock.py` | §8 step 6: owner identity (host/platform, PID, psutil start time, token), fail-closed record readers, bounded WinError 32 retry; `WriterLease`, `ExclusiveOwnership`, takeover steps 1–3; §1.12 freeze and §1.13 active-release guards; writers hold the lease and exit 3 on refusal; per-slug destinations to `check_policy`; governed raw slugs use only the frozen roster under an active release; catalog lock and `CC.BuilderLease` on real liveness; `psutil` added. | `test_release_lock.py` 40 pass (race/crash tests 5 runs in a row); catalog/policy/task-source suites 129 pass; 52-file targeted set 20 fail / 2468 pass vs 21 fail / 2425 pass at `0722ed7`: 20 shared, none new; the extra baseline failure was the flaky test fixed by CHG-0727. | 3b7115f (release/qdm_v1) | Promotion-phase crash points and §1.8 step 4 outcomes moved to step 9 (ruling). Full suite deferred to the §5 step 11 gate. |
| CHG-0727 | APPLIED (user-confirmed) | `tests/test_wbgt_outdoor_pilot.py` | Test-only fix: `_sidecar` writes `in.nc` only if absent. It rewrote the input on every call, so `_hash_files` (whole-second mtime) gave a different `input_identity` whenever the two calls straddled a second; `test_resume_round_trip_does_not_duplicate_values` failed ~8/10 runs. Production cache behaviour unchanged. | File run 10x: 70 pass, 1 skip (symlink permission) every run; before the fix 8/10 failures. | this commit (add_flood_depth); same edit uncommitted on release/qdm_v1 | Bug dates from `8dd22e5` (CHG-0623..0627). |
| CHG-0748–CHG-0754 | APPLIED (user-confirmed) | `config/metrics_registry.py`, `config/dashboard_bundles.py`, tests, docs; `processed_optimised/metrics/relative_sea_level_change_mm/` | AR6 relative sea-level change metric published (72 parquets copied unchanged) under "Thematic - Sea Level Rise". | Targeted tests; Streamlit checked by user. | 4a1b52e | No `processed/` source: a `--full-rebuild` deletes it. Source zip sha256 `7287db45…` (user's Downloads). |
| CHG-0755 | APPLIED (user-confirmed) | `app/dashboard_bundle_runtime.py` | A domain is listed when any member metric has admin masters; composites no longer consulted. | Streamlit-verified. | 70a3392 | — |
| CHG-0756 | APPLIED (user-confirmed) | `app/map_pipeline.py` | Method B removed: ranking-table risk class is always the metric's own percentile. | Streamlit-verified. | 70a3392 | — |
| CHG-0757–CHG-0758 | APPLIED (user-confirmed) | docs; `IRT_DATA_DIR` | 15 `metrics/composite_*`, `context/glance/` and `colour_scale.json` archived out of `processed_optimised`; manifest regenerated. | Manifest rescan. | 586b390 | Archive: `_archive_composites_glance_20261028/` (182 MB). |
| CHG-0759–CHG-0761 | APPLIED (user-confirmed) | `config/metrics_registry.py`, tests, docs; `IRT_DATA_DIR` | `gw_*` ×4, JRC rp10/50/500 + RP-100 severity index, `swbgt_empirical_*` ×4 retired from the dashboard; their published data deleted. | Targeted tests. | ff87013 | — |
| CHG-0763–CHG-0766 | APPLIED (user-confirmed) | `config/metrics_registry.py`, `app/ribbon.py`, tests; `IRT_DATA_DIR` | Water Risk retired from the dashboard and pillar; ribbon offers only pillar domains; `water_scarcity_*` data deleted. | Streamlit-verified. | 70a3392 | Registry entries kept for `prepare_dashboard water-availability`. |
| CHG-0767–CHG-0770 | REJECTED (user-confirmed) | — | Retire `r95p_interannual_variability` (and the related dropdown exclusion fix). | — | — | User kept the metric; it moved to its own builder in CHG-0778. |
| CHG-0771–CHG-0773 | APPLIED (user-confirmed) | app, `tools/optimized/build_processed_optimised.py`, tests | Glance view-model, Overview/landing and exports code removed; builder Glance stage and manifest key removed. | Targeted tests vs clean HEAD. | fc4f1e1 | — |
| CHG-0762, CHG-0774 | APPLIED (user-confirmed) | `config/metrics_registry.py`, `app/{dashboard_bundle_runtime,map_pipeline,ribbon}.py`, tests, `MANIFEST.md` | Sector-wise metric lists moved into `DOMAINS` (admin district/block gate kept); composite-only app branches removed. | Registry snapshot byte-identical across 12 contexts; targeted tests. | 0095761 | — |
| CHG-0776, CHG-0777 | APPLIED (user-confirmed) | `tools/optimized/build_processed_optimised.py`, `tools/runs/prepare_dashboard.py`, tests, `MANIFEST.md` | Builder drops proposal columns, composite float64, `frozen_rulers` manifest block and frozen audit; `MANIFEST_ARTIFACT_VERSION` 6. Runner drops composite/proposal steps and composite slugs from publish. | Plan diff vs HEAD; targeted tests. | 6fa93c0 | On HEAD every `climate-hazards` run republished 7 composites. |
| CHG-0778 | APPLIED (user-confirmed) | `compute/r95p_variability.py`, `tools/pipeline/build_r95p_interannual_variability.py`, `prepare_dashboard.py`, tests, docs | r95p builder moved unchanged into its own module/tool; `dashboard-package` rebuilds it after the climate masters. | Real-data parity (Telangana district/block, Lakshadweep): identical to old builder and published masters. | 3b6b4fc | — |
| CHG-0781 | APPLIED (user-confirmed) | `tools/runs/refresh_dashboard_riverine_flood_bundle.ps1`, docs | Composite step and retired JRC slugs removed (also fixed the publish step, which failed on the retired index). | `-PlanOnly`. | f606ef9 | — |
| CHG-0782 | APPLIED (user-confirmed) | `tools/runs/refresh_dashboard_climate_bundles.ps1`, docs | Bundles take metrics from domain lists; Hydropower runs the r95p builder; publishes source + derived only; `twb_*` never recomputed or republished. | `-PlanOnly` full + scoped; diffed vs previous script. | 8f66802 | Now also refreshes and publishes aridity and r95p. |
| CHG-0775, CHG-0779, CHG-0780 | APPLIED (user-confirmed) | 60 deleted paths; `config/{dashboard_bundles,metrics_registry}.py`, app, `viz/colors.py`, `tools/diagnostics/roster_audit.py`, tests, docs; `IRT_DATA_DIR` | Composite, proposal-bundle, bundle-weight and frozen-ruler code, rulers, tools, diagnostics and tests deleted; registry entries removed; spec slimmed; `processed/composite_*` deleted. | Import sweep, producer `--help`, registry snapshot, plan diffs, targeted tests, full-suite collection (0 errors). | b3165ca | — |
| CHG-0783 | APPLIED (user-confirmed) | `compute/master_builder.py` | `build_master_metrics --help` crashed on an unescaped `%` in the `--workers` help; escaped as `%%`. | `--help` exit 0. | this commit | Pre-existing bug, also on HEAD. |
| CHG-0784 | APPLIED (user-confirmed) | `docs/HANDOFF.md` | Persisted the vendor-cleanup programme (CHG-0748..0783) and superseded the deleted pilot's open CHGs. | Documentation only. | this commit | Requested directly by the user. |
| CHG-0785 | APPLIED (user-confirmed) | `tools/runs/refresh_dashboard_climate_bundles.ps1`, `tools/README.md`, `docs/command_catalog.md`; `IRT_DATA_DIR` | Climate refresh parity reports and step logs default to `IRT_DATA_DIR/run_reports/` instead of `processed_optimised`; existing `processed_optimised/logs/` (3,210 files, 157 MB) moved to `run_reports/logs/`. | `-PlanOnly` shows the new roots and creates nothing; file count and byte total match after the move. | 66ba9a6 | The builder's own `parity_report.json` in the bundle root is unchanged (tested contract). |
| CHG-0954 | APPLIED (user-confirmed) | `docs/coastal/national-run.md`, `docs/coastal/evidence/national_india_20261110/`, `docs/coastal/evidence/climate_central_comparison_20261107/compare.py` | National coastal flood map v4 results (Climate Central connected bathtub, no inland drop, CHG-0819): per-state and all-scenario tables, Rann and people figures, how-to-read notes (72% of lower estimate already below yearly high water; Odisha least trusted), v4 evidence copy; `compare.py` blanks with-drop columns for no-drop runs and takes an optional output path. | v4 run `scratch/coastal/national_india_20261110_v4` 9 h 56 min, exit 0, exchange settled in 7 passes; ordering checks 0 violations; lower today 33,762 km² = earlier no-drop figure exactly; tile-edge deep-wet/dry 1.58–1.70% vs 1.94–2.33% interior; `compare.py` reproduces the v3 table byte-identically. No pytest (docs + evidence script). | 075da29 | CHG-0820 was taken by other work, hence 0954. Review maps and web map are scratch-only. |
| CHG-0840–CHG-0848 | APPLIED (user-confirmed) | `assistant/evaluations/cravis/` (harness, `REFERENCE_PROBE_FINDINGS.md`), `assistant/ARCHITECTURE.md` §15 | CRAVIS reference-probe harness and findings; §15 working notes (three registries, bounded loop, usage rules, retrieval, visuals, clarification, latency, decisions D1–D6). | Harness tests; documentation. | c01986d, ed2ab2f, 6b1d453, c6320b9, ddb882d | The EWS session also used CHG-0844–0849 (`0e9cd58`); grep `git log --all` before allocating. |
| CHG-0860–CHG-0862 | APPLIED (user-confirmed) | `india_resilience_tool/assistant/`, `tests/test_assistant_{operations,loop}.py`, `assistant/evaluations/irt_vs_cravis_R01_R10.md` | First assistant prototype (8 heat metrics, districts, gpt-oss:20b via local Ollama, CLI); state-scope, partial names, traced rejections; R01–R10 side-by-side sheet vs CRAVIS. | 29 assistant tests; live R01–R10 ×3. | d568306, d6b912c, 6be5cca | Independent assessment by Codex: `assistant/evaluations/irt_vs_cravis_assessment.md` (CHG-0863 round 1, CHG-0881 round 2 in §10). |
| CHG-0864–CHG-0871 | APPLIED (user-confirmed) | `india_resilience_tool/assistant/{loop,plan,operations,rules}.py`, tests, `assistant/ARCHITECTURE.md` §15.7, `MANIFEST.md` | Round-1 semantic fixes: hazard-is-not-risk opening line and wording check, metric-scoped `compare_places` finding, readable clarifications, declines name missing data, advice decline attaches the district heat profile (D3 option A), heat-only profile, outdoor-WBGT check, `historical` 1990–2010 for rank/compare_places. | 44 assistant tests; live R01–R10 ×3 (`runs/irt-20261114b/`); full suite 21 failed / 2,103 passed (same failures as baseline). | 6ead13d | Judge's round-2 scores: fulfilment 1.3/3, honesty 2.6/3, usefulness 1.7/3; R10 and the default-period line did not take effect live. |
| CHG-0876 | APPLIED (user-confirmed) | `assistant/evaluations/irt_vs_cravis_R01_R10.md`, `MANIFEST.md` | Round-2 responses added to the comparison sheet as separately labelled columns, observations and score columns; round-1 content unchanged. | Round-1 text verified word for word; table columns consistent. | 44b8689 | — |
| CHG-0872–CHG-0875 | APPLIED (user-confirmed) | `india_resilience_tool/assistant/{context,checks}.py` (new), `{loop,plan,cli}.py`, `tests/test_assistant_loop.py`, `assistant/ARCHITECTURE.md` §15.7, `MANIFEST.md` | Judge's R2-P01..P03 and R2-P05: selections with origins decided from the wording (user/default/model/inherited); omitted districts recovered from the question, never narrowed; typed resumable clarifications (`Answer.pending`) with code-written limits, numbered replies, reply-backed metric/district; malformed clarify-with-plan not executed; risk/vulnerability claims checked in every public field; code-written decline reasons; failed explanations replaced by a code-written finding; "today" never the 1990–2010 reference period. | 64 assistant tests (replays of the real round-2 plans); full suite 21 failed / 2,151 passed, identical failures to baseline; live R01–R10 ×1 three times (`runs/irt-20261122{,b,c}/`), final run: R10 attaches Nagpur profile, R09 resumes to an answer, R04 outdoor WBGT. | e2fabc3 | Trade-off: R03/R05 now ask which heat measure (model sent a malformed clarify) before answering. |
| CHG-0959 | APPLIED (user-confirmed) | `docs/HANDOFF.md` | Persisted the assistant programme (CHG-0840..0876), open threads and resume steps. | Documentation only. | this commit | Requested directly by the user. |
| CHG-0001 | SUGGESTED |  |  |  |  |  |

Statuses:
- SUGGESTED
- APPLIED (user-confirmed)
- REJECTED (user-confirmed)
- SUPERSEDED (by CHG-xxxx)

---

## Per-File Change Ledger

Add sections per file as needed:

### path/to/file.py
| Change ID | Status | Summary | Tests / Checks | Snapshot | Notes |
|---|---|---|---|---|---|
|  |  |  |  |  |  |

### tools/diagnostics/heat_risk_national_ruler_pilot.py (deleted in CHG-0779)

| Change ID | Status | Summary | Tests / Checks | Snapshot | Notes |
|---|---|---|---|---|---|
| CHG-0349–CHG-0354 | APPLIED (user-confirmed) | District-only pilot hardened with canonical roster coverage, configured-weight gates, finite masks, and exact mid-rank CDF support. | 9 targeted tests pass; three-state smoke passes; full-suite baseline is 15 unrelated failures. | a0ab120 | Committed. |
| CHG-0356–CHG-0360 | SUPERSEDED (by CHG-0779) | Dirty implementation intended to close strict validation, reconciliation/degraded-output, warning, and help-text gaps found in review. | New tests exist but no post-edit tests have been run. | a0ab120 + dirty | Review the entire working set before requesting user confirmation or committing. |

---

## Open Threads / Known Issues

### Coastal national flood map (active, CHG-0954)

- [x] Method ruled 2026-11-10 (CHG-0819, `d1c8098`; do not reopen): Climate Central connected bathtub, no inland drop; lower = COAST-RP 100-yr + AR6 median, upper = lower + INCOIS gap.
- [x] v4 national run done 2026-11-10 (`scratch/coastal/national_india_20261110_v4`); review maps and web map rebuilt 2026-11-14 (`.../review_maps/`, `.../webmap/index.html`); results in `docs/coastal/national-run.md` (CHG-0954).
- [ ] Odisha yearly-high-water extent (4,658 km², ~40 km inland to Bhadrak): check against Climate Central's map and the Cyclone Fani 2019 satellite flood extent.
- [ ] Kolkata core dry in ours, flooded in Climate Central's: check DeltaDTM against an independent elevation source (urban bias?).
- [ ] Gulf of Khambhat / Kutch sea-level offsets (0.15–0.21 m) unverified; Kori Creek offset replacement (0.63 → 0.25 m) to review.
- [ ] Flood defences (Sundarbans embankments, Kuttanad bunds) not represented; 72% of the lower estimate is land already below yearly high water.
- [ ] Presentation, publication into `processed_optimised`, Read the Docs section: each a separately approved step.

### IRT assistant prototype (active, CHG-0872..0875 at `e2fabc3`)

- [x] Round-1 fixes (CHG-0864..0871) and the judge's round-2 follow-ups R2-P01..P03, P05 (CHG-0872..0875) applied and live-checked.
- [ ] Judge's remaining recommendations (assessment §10.3): R2-P04 typed scientific facts (operator/units/threshold; outdoor-WBGT override accepts any mention), R2-P06 coverage-aware headlines and model spread, R2-P07 bounded methodology lookup (R02), R2-P08 more replay/paraphrase tests.
- [ ] Re-run R01–R10 ×3 and update the comparison sheet with a round 3 if a fresh judge scoring is wanted; CRAVIS allowance resets 29 Nov 2026, harness authorisation expires 12 Dec 2026.
- [ ] Decide on CHG-0863 §5/§8 heat-health screening strategy (start with a read-only input audit) vs widening the prototype (rainfall/drought metrics, days >= 40 °C).
- [ ] Data quality: TaiESM1 gross outlier in published `yearly_models` (Nagpur tropical nights −282 days; Patna extreme-heat days +186.8); CMCC-CM2-SR5 baseline of 306 tropical nights in Nagpur implausible. Both already ruled out of temperature metrics for qdm_v1 (2026-10-19), but still in the live bundle the assistant reads.
- [ ] 7 full-suite failures not in `docs/pytest_baseline_failures.md` (JRC flood-severity formatting ×6, coastal evidence ×1); refresh the baseline file.
- [ ] Open decisions D1–D6 (`assistant/ARCHITECTURE.md` §15.12); interpretations, defaults and usage rules are unreviewed drafts.

### qdm_v1 release (active)

- [ ] **Next: §8 step 7 (CHG-0728; grep before allocating).** Read §1.9, §1.11, §2 (recipe, 29 Feb `sample_mask`, IMD missing-day drop), §3, §4 (V2, G3, G4) and §7; propose the builder plan and wait for `APPROVED: APPLY`. The builder writes groups with `make_group_record` / `write_group_record` under `CC.BuilderLease`, implements the §1.9 recovery table (group locks and `.reclaim` files via `lock_records`) with a test per row. Then the pilot in validation mode (G3, G4, V2 incl. a 99 %-rule Northeast box), complete district footprints, report every NOT EVALUABLE population to the user.
- [x] §8 step 6 (CHG-0726, `3b7115f`): `tools/pipeline/release_lock.py`: owner identity (host, PID, start time via `psutil`, token), `create_record_if_absent` / `replace_owned_record`, writer leases, exclusive ownership, takeover with reclaim, the §1.12 freeze (realpath + samefile; a parent of a protected destination counts as protected) and the §1.13 active-release guard; lease integration in the six writers; per-slug write destinations in `compute_indices_multiprocess`; `CatalogOwnership` and builder leases move to real liveness. Rulings: add `psutil` to `environment.yml`; the seven promotion-phase crash points and the §1.8 step 4 outcomes move to step 9 (step 6 ships the primitives, the two takeover crash points and the exclusive-before-lease-check crash point).
- [x] 29 Feb ruling written into `ROLLOUT_CONTRACTS.md` (CHG-0725, `accfd3f`): excluded from fit samples on both sides in every calendar, still corrected in output; KACE 30 Feb stays in the fit as 28 Feb.
- [ ] Corrected modes refuse slugs outside the release matrix and matrix rows whose `input_policy` is raw (drop_only, WBGT); those stage under raw mode (ruling 2026-10-22).
- [ ] 8 `test_optimized_bundle` tests fail at fixture load (pyogrio); until fixed, nothing runs a full non-dry-run optimised build while holding the lease.
- [ ] Two pre-existing test failures (also at 01c31c8): `test_compute_indices_task_planning.py::test_metric_role_varnames_uses_level_aware_percentile_and_drought_baselines`, `test_heat_risk_gridfirst.py::test_gridfirst_threshold_day_metrics_cover_txge30_and_tropical_nights_gt25_without_baseline`; fix-or-update decision pending, separate from the release.
- [ ] After merge, the first raw run recomputes caches for the four bumped families (heat stress, heat risk, cold risk, aridity); expected.
- [ ] Remaining steps after 7: 8 (national corrected build, long), 9 (promotion tool), 10–13 (staging, disclosure, seal, promotion), 14 (git merges).
- [ ] Shade release `shade-cp-20261011`: the rollback window must be closed with the user's sign-off before §5 step 8.
- [ ] KIOST-ESM: excluded from wet-bulb "for now"; its ssp245 `hurs` 2058 is absent from NASA's S3 archive in every version. Revisit only if NASA publishes it.
- [ ] Reproducibility gap: `tools/diagnostics/wbgt_qdm_bias_correction.py` is untracked on `add_flood_depth`, but the committed `qdm_applicability.py` imports it.
- [ ] GMTED tiles live in the main checkout's git-ignored `scratch/wbgt_outdoor_pilot_qc/elevation/`; consider moving them to `irt_data/gmted2010/`.
- [ ] graphify graph uses the pre-#1504 node-ID scheme; `graphify extract --force` needs approval.
- [ ] `MODEL_DEFAULTS` in `tools/diagnostics/wbgt_route_b_prepare.py` (pilot default) still names CMCC-CM2-SR5; the publishers don't use it.
- [ ] To disclose: 111 mainland + 50 island cells keep raw temperature; the first winter season reads a raw December; KIOST-ESM absent from wet-bulb; CMCC-CM2-SR5 and TaiESM1 dropped from temperature metrics.

### processed_optimised vendor cleanup (done; follow-ups)

- [ ] Every published metric has a builder except sea-level rise (hand-published, no `processed/` source). The 4 shade WBGT and 5 Route B metrics rebuild from staging in the gitignored `scratch/` (`scratch/wbgt_shade_carbonplan_release`, `scratch/wbgt_route_b_national/assembly`); `scratch/` must not be deleted while that holds.
- [x] `processed_optimised/logs/` moved to `IRT_DATA_DIR/run_reports/logs/` and the climate refresh script's report/log defaults repointed there (CHG-0785).
- [ ] `shade_method_identity.json`: kept in `processed_optimised` for now (user decision 2026-10-29); the dashboard needs it only for unsigned legacy shade files (all 288 live masters are signed). Leave it, and the builder's `parity_report.json`, out of the vendor copy.
- [ ] Excluded metrics can still reach the ribbon dropdown if added to a domain list: `get_metrics_for_domain` does not check `DASHBOARD_EXCLUDED_METRICS` (fix was in rejected CHG-0767).
- [ ] `prepare_dashboard climate-hazards` / `dashboard-package` still have no `twb_*` guard; always pass an explicit `--metrics` list without `twb_*` (the climate refresh script is guarded since CHG-0782).
- [ ] `notebooks/hwm_composite_sensitivity.ipynb` imports deleted composite modules; kept as a record, no longer runs.
- [x] Root `_scratch_logs/`, `accept*` and `_scratch*` files deleted; `.scratch/` gitignored (CHG-0784).

### Earlier threads

- [ ] CHG-0031: `--level admin` non-scoped optimized-bundle build under-plans geometry (2 tasks, missing `adm1.geojson` + `admin_block_index.parquet`); parity audit reports `issues=1`. `--include-shared-admin-artifacts` flag does not fix it. See ledger entry.
- [ ] Sectoral lens rework: Life & Livelihood Loss Risk dossier + config migration still outstanding (the other 7 sectoral bundles are migrated).
- [ ] CHG-0032-RT: Agricultural Risk artifact rebuild deferred to data-prod environment — see BL-0021 for commands and prerequisites.
- [ ] Branch `add_flood_depth` is 54+ commits ahead of `origin/add_flood_depth`; not pushed.
- [ ] CHG-0026, CHG-0027, CHG-0030 acceptance pending (committed/deferred per in-chat ledger; user has not issued `Applied CHG-xxxx`).
- [x] CHG-0355: superseded by CHG-0779 (pilot deleted).
- [x] CHG-0356–CHG-0360: superseded by CHG-0779 (pilot deleted).
- [ ] Decide whether to retain or remove the two untracked smoke directories and `notebooks/irt_place_map.html`; do not delete them without explicit approval.

---

## Resume Checklist (fast)

### IRT assistant prototype

1) Read `assistant/evaluations/irt_vs_cravis_assessment.md` §10 (round-2 scores and R2-P01..P08), then `assistant/ARCHITECTURE.md` §15.7 status tables.
2) Ollama must run on Windows (model `gpt-oss:20b`); WSL cannot reach port 11434, so use the Windows irt python:
   `export PYTHONIOENCODING=utf-8 WSLENV=PYTHONIOENCODING; P=/mnt/c/Users/22015611/AppData/Local/miniconda3/envs/irt/python.exe`
   `$P -m india_resilience_tool.assistant.cli --chat` (a reply to a clarification resumes the question; `--trace` shows rejected plans).
3) Tests: `$P -m pytest tests/test_assistant_operations.py tests/test_assistant_loop.py -q` (64 pass). Full suite only as `pytest tests -q` (never from repo root: `early_warning/tests` needs eccodes); baseline 21 failures.
4) Live probe runs go to the git-ignored `assistant/evaluations/cravis/runs/`; latest `irt-20261122c/`.
5) Grep `git log --all` and `*.md` before allocating a CHG id: several sessions share the number space.

### Coastal national flood map

1) Read `docs/coastal/national-bathtub-method.md` (method note at top), then `docs/coastal/national-run.md`.
2) v4 outputs: `scratch/coastal/national_india_20261110_v4/` (depth rasters, districts/blocks CSV, review maps, web map); compact copy in `docs/coastal/evidence/national_india_20261110/`.
3) Run with the Windows `irt` env; the national run takes ~10 h (run in background, hourly status), review maps and web map ~20 min each.
4) Next: the Odisha/Fani and Kolkata elevation checks (open threads above).

### qdm_v1 release (active)

1) Confirm both snapshots:
   - `git -C /mnt/d/projects/india_resilience_tool status --short --branch` (expect `add_flood_depth`)
   - `git -C /mnt/d/projects/irt_release_qdm_v1 status --short --branch` and `git -C /mnt/d/projects/irt_release_qdm_v1 log --oneline -1` (expect `3b7115f`, or later once the CHG-0727 test fix is committed there)
2) Read `ROLLOUT_CONTRACTS.md` §1.8, §1.9, §1.12, §1.13 and §8 on the release worktree.
3) Step 7: propose the builder plan (CHG-0728) and wait for `APPROVED: APPLY` before writing code. All work goes on `release/qdm_v1`.
   Lock state (read-only): `python -c "from tools.pipeline import release_lock as RL; from india_resilience_tool.data import lock_records as LR; d = RL.default_lock_dir(); print(LR.inspect(d / RL.EXCLUSIVE_FILE).describe()); [print(h.describe()) for h in RL.list_leases(d)]"`
4) A corrected run needs `IRT_CLIMATE_INPUT_POLICY`, `IRT_CORRECTED_INPUT_ROOT`, `IRT_CORRECTION_RELEASE_ID` and `--metrics` restricted to matrix slugs.
5) Run Python with the Windows `irt` env (`/mnt/c/Users/22015611/AppData/Local/miniconda3/envs/irt/python.exe`) from the worktree; clear `__pycache__` after WSL-side edits.
6) Re-check the frozen matrix any time: `python -m tools.pipeline.build_release_matrix --check-frozen` (exit 0 = no frozen model missing).
7) Full pytest is deferred to the §5 step 11 gate; never run it during long computes.

### Earlier (Heat Risk pilot, 2026-09-08) — obsolete: the pilot tool was deleted in CHG-0779

1) Confirm snapshot:
   - `git status --short --branch`
   - `git rev-parse --short HEAD`
2) Inspect the uncommitted pilot diff before editing:
   - `git diff -- tools/diagnostics/heat_risk_national_ruler_pilot.py`
3) Review CHG-0356 through CHG-0360 against the five recorded findings and resolve whether CHG-0355 is superseded by the split. Do not mark anything applied without user confirmation.
4) If the user approves completion, add focused tests for partial shard loss, invalid areas, reconciliation status separation, degraded output, warning-free support assembly, and CLI help.
5) Run validation in the Windows `irt` environment:
   - `python -m pytest -q tests/test_heat_risk_national_ruler_pilot.py`
   - `python -m tools.diagnostics.heat_risk_national_ruler_pilot --states "Telangana,Himachal Pradesh,Kerala" --no-maps --out-dir docs/diagnostics/heat_risk_pilot_smoke_v3`
6) Treat the existing full-suite result as a non-green baseline: 15 failed, 1426 passed, 2 skipped. Re-run only after the focused work is stable, and triage any delta rather than claiming the suite is green.
7) Ask the user how to handle the untracked smoke outputs and notebook HTML; do not delete or commit them implicitly.
