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
- Live checkout: branch `add_flood_depth` @ `ba77614`, 2 commits ahead of origin, untracked scratch/diagnostics only
- Release worktree: `D:/projects/irt_release_qdm_v1` (WSL `/mnt/d/projects/irt_release_qdm_v1`), branch `release/qdm_v1` @ `01c31c8`, clean apart from untracked `.scratch/`
- Nothing pushed
- Last Updated: 2026-10-22 (UTC)
- Notes:
  - Active programme: the qdm_v1 bias-correction release, specified by `docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md` (CHG-0720, rev 6, frozen 2026-10-21). The release-branch copy carries amendments of 2026-10-21 (§1.4) and 2026-10-22 (§2.5).
  - Contract §8 steps 1–4 are done (CHG-0720..0723). Resume at **§8 step 5** (catalog and sources). Steps 2–9 are committed only on `release/qdm_v1`, never on the live checkout (§1.12).
  - Frozen release matrix: roster hash `023e5921ced898cdfe0dccedb6fdb5203722a092be222a2facdd64f873b43643`. Model counts: corrected temperature 21, corrected wet-bulb 19, tas-only 22, WBGT 16. Admin units: 784 districts, 7,137 blocks.
  - The pre-September notes below (Heat Risk pilot, CHG-0349..0361) are historical; their open threads remain listed.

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
| CHG-0355 | SUGGESTED | — | Original combined follow-up proposal for strict requested-shard and per-district area validation. | — | a0ab120 | The dirty implementation split this proposal into CHG-0356 and CHG-0357. Resolve/supersede this ledger entry when the user rules on that split. |
| CHG-0356 | SUGGESTED | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py` | Fail strict mode when any explicitly requested state geometry shard is missing; allow partial shards only in degraded mode. | New tests are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0357 | SUGGESTED | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `docs/national_absolute_scale_pitfalls.md` | Require finite `area_m2 > 0` for every retained district in strict mode; warn/exclude invalid areas in degraded mode. | New tests are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0358 | SUGGESTED | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `docs/national_absolute_scale_pitfalls.md` | Separate roster districts with no master row from those with master rows but no finite value. | New tests are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0359 | SUGGESTED | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py` | Preserve the `roster_reconciliation.csv` output contract in degraded/no-roster and empty-master runs. | New test is present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
| CHG-0360 | SUGGESTED | `tools/diagnostics/heat_risk_national_ruler_pilot.py`, `tests/test_heat_risk_national_ruler_pilot.py`, `tools/README.md`, `MANIFEST.md` | Avoid concatenating empty CDF support frames and correct the stale `--states` help/contract text. | Changes are present but not yet run or reviewed. | a0ab120 + dirty | Uncommitted; not user-confirmed. |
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

### tools/diagnostics/heat_risk_national_ruler_pilot.py

| Change ID | Status | Summary | Tests / Checks | Snapshot | Notes |
|---|---|---|---|---|---|
| CHG-0349–CHG-0354 | APPLIED (user-confirmed) | District-only pilot hardened with canonical roster coverage, configured-weight gates, finite masks, and exact mid-rank CDF support. | 9 targeted tests pass; three-state smoke passes; full-suite baseline is 15 unrelated failures. | a0ab120 | Committed. |
| CHG-0356–CHG-0360 | SUGGESTED | Dirty implementation intended to close strict validation, reconciliation/degraded-output, warning, and help-text gaps found in review. | New tests exist but no post-edit tests have been run. | a0ab120 + dirty | Review the entire working set before requesting user confirmation or committing. |

---

## Open Threads / Known Issues

### qdm_v1 release (active)

- [ ] **Next: §8 step 5 (CHG-0725 or later; grep before allocating).** Corrected-file catalog generations (semantic and physical hashes, identity chain), root ownership, catalog-backed provider, the §1.2 `check_policy` table, `corrected_input_preflight` (exit 0/3/4), `resolve_task_sources` replacing `_metric_role_varnames` (`compute_indices_multiprocess.py:1819`), task source identity in the markers, method-version bumps (§1.3), tests. The resolver and preflight must honour the matrix's `auxiliary_sources` (raw Dec 1989 / Dec 2019).
- [ ] **29 Feb ruling (user, 2026-10-22): exclude 29 Feb from the QDM fit samples on both the model and the IMD side, as V1 did (`sample_mask=not_feb29_mask`); 29 Feb is still corrected in the output; KACE-1-0-G's 30 Feb stays in the fit, folded onto 28 Feb.** Not yet written into `ROLLOUT_CONTRACTS.md`; add it before the step 7 builder.
- [ ] Remaining steps after 5: 6 (locking, independent of 5), 7 (builder and pilot: G3, G4, V2, report to user), 8 (national corrected build, long), 9 (promotion tool), 10–13 (staging, disclosure, seal, promotion), 14 (git merges).
- [ ] Shade release `shade-cp-20261011`: the rollback window must be closed with the user's sign-off before §5 step 8.
- [ ] KIOST-ESM: excluded from wet-bulb "for now"; its ssp245 `hurs` 2058 is absent from NASA's S3 archive in every version. Revisit only if NASA publishes it.
- [ ] Reproducibility gap: `tools/diagnostics/wbgt_qdm_bias_correction.py` is untracked on `add_flood_depth`, but the committed `qdm_applicability.py` imports it.
- [ ] GMTED tiles live in the main checkout's git-ignored `scratch/wbgt_outdoor_pilot_qc/elevation/`; consider moving them to `irt_data/gmted2010/`.
- [ ] graphify graph uses the pre-#1504 node-ID scheme; `graphify extract --force` needs approval.
- [ ] `MODEL_DEFAULTS` in `tools/diagnostics/wbgt_route_b_prepare.py` (pilot default) still names CMCC-CM2-SR5; the publishers don't use it.
- [ ] To disclose: 111 mainland + 50 island cells keep raw temperature; the first winter season reads a raw December; KIOST-ESM absent from wet-bulb; CMCC-CM2-SR5 and TaiESM1 dropped from temperature metrics.

### Earlier threads

- [ ] CHG-0031: `--level admin` non-scoped optimized-bundle build under-plans geometry (2 tasks, missing `adm1.geojson` + `admin_block_index.parquet`); parity audit reports `issues=1`. `--include-shared-admin-artifacts` flag does not fix it. See ledger entry.
- [ ] Sectoral lens rework: Life & Livelihood Loss Risk dossier + config migration still outstanding (the other 7 sectoral bundles are migrated).
- [ ] CHG-0032-RT: Agricultural Risk artifact rebuild deferred to data-prod environment — see BL-0021 for commands and prerequisites.
- [ ] Branch `add_flood_depth` is 2 commits ahead of `origin/add_flood_depth`; not pushed.
- [ ] CHG-0026, CHG-0027, CHG-0030 acceptance pending (committed/deferred per in-chat ledger; user has not issued `Applied CHG-xxxx`).
- [ ] CHG-0355: resolve the original combined strict-validation proposal against the dirty implementation's split IDs CHG-0356/CHG-0357.
- [ ] CHG-0356–CHG-0360: review the uncommitted implementation and tests for strict shard/area gates, reconciliation status separation, stable degraded output, warning-free support assembly, and CLI/docs accuracy.
- [ ] Decide whether to retain or remove the two untracked smoke directories and `notebooks/irt_place_map.html`; do not delete them without explicit approval.

---

## Resume Checklist (fast)

### qdm_v1 release (active)

1) Confirm both snapshots:
   - `git -C /mnt/d/projects/india_resilience_tool status --short --branch` (expect `add_flood_depth`)
   - `git -C /mnt/d/projects/irt_release_qdm_v1 status --short --branch` and `git -C /mnt/d/projects/irt_release_qdm_v1 log --oneline -1` (expect `01c31c8`)
2) Read `ROLLOUT_CONTRACTS.md` §1.1–§1.3 and §8 on the release worktree, plus the 2026-10-21 and 2026-10-22 amendments.
3) Propose step 5 as one CHG with a plan; wait for `APPROVED: APPLY` before writing code. All work goes on `release/qdm_v1`.
4) Run Python with the Windows `irt` env (`/mnt/c/Users/22015611/AppData/Local/miniconda3/envs/irt/python.exe`) from the worktree; clear `__pycache__` after WSL-side edits.
5) Re-check the frozen matrix any time: `python -m tools.pipeline.build_release_matrix --check-frozen` (exit 0 = no frozen model missing).
6) Full pytest is deferred to the §5 step 11 gate; never run it during long computes.

### Earlier (Heat Risk pilot, 2026-09-08)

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
