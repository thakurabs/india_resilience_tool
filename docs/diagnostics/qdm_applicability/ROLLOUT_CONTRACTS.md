# CHG-0720 (revision 6): Rollout plan for QDM-corrected temperature and wet-bulb, with the 2-model exclusion

**Status:** frozen by the user on 2026-10-21. This is a specification only; it changes no code or data. Implementation follows §8, one CHG per step, on `release/qdm_v1`. Evidence for the rulings is in [README.md](README.md) in this directory.

## Revision 6 change map (fifth review → where it is fixed)

| # | Review point | Fixed in |
|---|---|---|
| 1 | The catalog hash indirectly included `mtime_ns` | §1.1: the catalog has a physical hash and a semantic hash, and only the semantic hash enters the identity chain. Portability is defined. |
| 2 | The freeze would have blocked staging | §1.12: the freeze is scoped to resolved **live destinations**, not to slugs |
| 3 | The progress record acted as a journal | §6.4 and §6.5: recovery is worked out from the files on disk. The log is diagnostic only. **User ruling:** restore, plus finalize only when every target is already fully promoted. No partial forward resume. |
| 4 | Takeover left crash states unresolved | §1.8: create-if-absent and replace-owned-record are separate operations, the outcomes form a table, a dead takeover owner can be reclaimed, and crash points are tested *between* operations |
| 5 | Routine live builds could overwrite corrected metrics | New §1.13: an **active-release policy** binds live writes once the release is live, and restore puts the previous policy back |
| 6 | Restore acceptance was checked under the wrong code | §5 step 12 and §6.5: hashes, a checker pinned to a commit, a smoke check on the restored runtime, and pytest as evidence only. Success means no unexpected *new* findings. |
| 7 | The pilot sampled cells but was judged on districts | §4 G4: the pilot includes complete district footprints with every one of their blocks. Pilot-only support rule in §1.5. |
| 8 | Pilot policies and gate classes contradicted each other | §1.2 is now the **one authoritative policy table**. In §4 V2, cells are classified first and samples counted second. **User ruling:** NOT EVALUABLE is reported only. |
| d1 | Some corrected metric units had no tolerance | §2.2: the tolerance table covers every family, events and ratio included, and the release matrix refuses a slug that has none |
| d2 | Staging order could not be executed as written | §5: disclosure staging comes before the dashboard check, and sealing happens under catalog ownership with the pinned generation re-verified |

**Sixth review (four corrections, applied in revision 6 before the freeze):**

| # | Correction | Fixed in |
|---|---|---|
| R6-1 | Approval-hash cycle: `active_release.json` held `approved_inventory_hash`, but it is itself an inventory target | §1.13: the approval hash is dropped from the record. It moves to an operational **promotion receipt**, which is not an inventory target (§6.4 phase 4). |
| R6-2 | Recovery stopped at the normal swap states | §6.3: targets have a **kind** (replacement, deletion, regenerated metadata). §6.5: restore goes through a verified sibling copy and atomic replacement, and its intermediate states are recognized. "Fully promoted" means matching the desired final content, which allows cleanup variants and B = F. Interruptions during restore and cleanup are tested. |
| R6-3 | §1.5 required a full raw mask and then wrote NaN outside the pilot | §1.5: release requires `finite(out) == finite(raw)`; validation requires `finite(out) == finite(raw) & pilot_support`. The raw-support assertion is separate. This is a wording fix, not a change of method. |
| R6-4 | Raw treatments inherited corrected settings, and §1.13 asked them for a catalog generation | §5: a **complete environment per treatment**, with corrected settings cleared for raw runs. §1.13: catalog checks apply to QDM treatments only. Drop-only and WBGT are checked on roster, method and source policy. The publication identity is read from the record. |

---

## Context

**The problem.** The QDM validation work (CHG-0704..0719, committed `02bf92c`) found two problems:
- Raw NEX-GDDP-CMIP6 inputs get the heat metrics wrong. Humid wet-bulb counts are up to about 10× too high, and several tasmax/tasmin metrics are off.
- CMCC-CM2-SR5 and TaiESM1 ship defective temperature files, as documented by NASA.

**Rulings (final):**
- Correct wet-bulb against ERA5.
- Correct the 22 tasmax/tasmin metrics against IMD on 1° boxes, as one common daily shift per box.
- Leave Himalaya cells uncorrected: lat ≥ 30 and elevation ≥ 500 m.
- Drop both models from every tas/tasmax/tasmin-dependent metric, including WBGT (18 → 16).
- Leave the 4 tas-only metrics uncorrected; they only lose the 2 models.
- Clamp tasmin to tasmax where the two cross.
- Corrected files keep exactly the same finite-value mask as the raw files. The reducers are not changed.
- Composites are out of scope.
- Promote by backup and copy, with no journal.
- One release, one disclosure.
- *(rev 6)* Recovery from an interrupted promotion is a verified restore. `--finalize` is allowed only when every target is already fully promoted. There is no partial forward resume.
- *(rev 6)* A NOT EVALUABLE gate population is reported only. It does not block the national build.

**Revision history.** Revision 5 folded in four external reviews. Revision 6 folds in a fifth, listed in the change map above. A recommendation from a reviewer does not authorize implementation; only the user's approval does. **§1 is the set of contracts that every later CHG depends on.** It must be settled, committed as a spec and reviewed before any implementation is approved. Each step in §8 is its own CHG. Grep before allocating a CHG ID, because the numbering is not sequential.

---

## 1. Contracts

### 1.1 Corrected-input storage, catalog generations and identities

**Root.** Raw `irt_data/r1i1p1f1/` is never written. All corrected data goes under `D:/projects/irt_data/r1i1p1f1_qdm_v1/`.
- **While it is being built, the root is append-only.** The only changes allowed are new groups, new catalog generations and the atomic switch of `CURRENT`. A committed group is never changed.
- **Sealing.** The root is sealed at §5 step 15, *before* the approved inventory is written. Sealing writes `SEALED.json` (release identity, catalog generation, `catalog_semantic_hash`) and runs under catalog ownership (below). After that, the builder and the catalog builder refuse to write to the root, while reads are still allowed.
- **Any change to inputs, settings or code that alters a build identity needs a new release root** (`qdm_v2`). The builder refuses any identity mismatch. A rejection that touches only the disclosure does not reopen the root (§6.1).

```
groups/<group_id>/group.json  +  groups/<group_id>/<var>/<year>.nc   # immutable after commit
_tmp/<group_id>.<token>/                                               # builder-owned
_locks/<group_id>.lock, _locks/<group_id>.reclaim                      # see §1.9
_locks/catalog.lock                                                    # catalog builder + sealer (exclusive)
_locks/builders/<token>.json                                           # group-builder leases (shared)
catalog/gen-<n>-<semantic_hash>/{catalog.parquet, manifest.json, RELEASE_IDENTITY}
catalog/CURRENT                                                        # pointer, replaced atomically (os.replace)
SEALED.json
```

**Root ownership.** The lease-plus-exclusive ordering from §1.8 applies here as well. A group builder holds a lease in `_locks/builders/` for its whole run, and refuses to start if `catalog.lock` or `SEALED.json` exists. `build_corrected_catalog` and the sealer create `catalog.lock` (create-if-absent), check that there are no live builder leases, and refuse if there are. This means a generation never captures a half-built set of groups, and the root is never sealed while a builder is running.

**Groups.**
- `group_id = {family}__{model}__{scenario}__{window}`, where family ∈ {`temp` (the tasmax+tasmin pair), `twb`}.
- A group is committed by renaming its temporary directory into `groups/` on the same volume, in one rename.
- **What a committed group contains:** exactly `group.json` plus the `.nc` files listed in it.
  - `group.json` lists only the `.nc` files; it does not hash itself.
  - `owner.json` is **deleted from the temporary directory before the commit rename**, so committed groups never contain it.
  - Any other file makes the group invalid.
- **Group integrity:** `group_record_sha256` is the sha256 of the canonical bytes of `group.json`. It is recorded in the catalog, not inside the group.

**Catalog generation.** `build_corrected_catalog` reads only `groups/*/group.json`; it never globs `.nc` files. Which groups it accepts depends on the policy table in §1.2: release groups for a release catalog, groups for one `pilot_id` for a pilot catalog, and never a mixture of the two. It:
1. Re-hashes every file.
2. Writes `catalog.parquet`, with one row per (model, scenario, var, year). The columns are of two kinds:
   - **Scientific fields:** key, path **relative to the root**, sha256, group_id, `build_identity`, `content_identity`, `group_record_sha256`, `pilot_id | null`.
   - **Operational fields:** size and mtime_ns, used only for checks at file-open time.
3. Computes two hashes:
   - **`catalog_semantic_hash`.** The canonical hash (see below) of the scientific fields of every row, sorted by key. It ignores `size`, `mtime_ns` and the Parquet encoding. **This is the only catalog hash in the identity chain.**
   - **`catalog_file_sha256`.** The sha256 of the physical `catalog.parquet` bytes. It is used only for integrity: the run manifest and the operational integrity manifest record it, and workers check it. It never enters a scientific identity.
4. Writes `manifest.json`. It contains `catalog_semantic_hash`, `catalog_file_sha256` (labelled as operational), the matrix hash, the sorted list of (group_id, build_identity, content_identity), the code hashes and the `pilot_id`. It does **not** contain the release identity.
5. Writes `RELEASE_IDENTITY` (release catalogs only).
6. Switches `CURRENT` last.

A generation directory without a manifest is incomplete and is rejected. The catalog builder fails on:
- duplicate keys, or keys missing against the release matrix (for a pilot catalog, against the pilot matrix);
- groups that do not fit the policy (above), or that carry the wrong `release_id`;
- paths outside the root.

**Pinning.** A run resolves `CURRENT` once and records the generation in its run manifest and markers. Workers read that pinned generation and never `CURRENT`.

**Verification.**
- **Before scheduling:** check `catalog_file_sha256`, then re-hash every catalog file the run will consume.
- **When a worker opens a file:** check its size and mtime_ns against the catalog. A mismatch is a hard error. This is an operational check only.

**Identity chain.** Each identity is computed from the ones before it, never the other way round:

```
group build_identity ──┐
group content_identity ┴→ catalog_semantic_hash → manifest_hash → release_identity → approved_inventory_hash
```

`manifest_hash` is the canonical hash of the **scientific subset** of `manifest.json`: every field except `catalog_file_sha256`.

**Canonical serialization** applies to every identity:
- JSON with sorted keys, no whitespace, UTF-8 and `ensure_ascii`;
- floats written with `repr`;
- paths relative to their root, with `/` separators;
- **no timestamps, hostnames, absolute paths, tokens, file sizes or mtimes.** These may appear in operational records such as `owner.json`, run logs, the operational fields of the catalog and `catalog_file_sha256`, but never in a scientific identity.

**What "portable" means.** When **identical source and output bytes** are moved from one root path or host to another (by copy, with any mtimes), every identity in the chain comes out byte-identical. `catalog_file_sha256` may differ, because the mtimes differ. Portability does **not** promise that NetCDF files regenerated independently will be byte-identical. If they are not, they get a different `content_identity`, as they should.

**The identities in the chain:**
- `release_identity` = sha256(`manifest_hash` ‖ matrix hash ‖ code hashes). It is stored **outside** the manifest, in `RELEASE_IDENTITY`, `SEALED.json`, and the staging and approval records.
- `approved_inventory_hash` covers the release identity, the data and disclosure file hashes, the code commit and the environment fingerprint (§6.2).

**Group-level identities.** `build_identity` describes the recipe; `content_identity` describes the output.
1. **Group `build_identity`** (the recipe, stored in `group.json`). It covers:
   - the reference file hashes;
   - the hashes of the **historical fit inputs**: raw tasmax/tasmin, or tas+hurs, for 1990–2010;
   - the hashes of the application inputs;
   - the window;
   - `QdmSettings`;
   - the repair policy;
   - the geography, eligibility and model-policy hashes;
   - the code hashes;
   - `pilot_id | null`.

   All of these are **content** hashes (sha256 of the bytes), never path or mtime signatures. Because the fit inputs are inside every future group's identity, changing a historical fit input changes the identity of every dependent future group, even though the future computation reads only future files.
2. **Group `content_identity`** (the output). The sha256 of the sorted (relative path, file sha256) pairs of the group's `.nc` files.
3. **`release_identity`**, as defined in the chain above. It is used **only** for publication approval, the inventory, the seal and the active-release policy (§1.13). It is never a cache key.

**Task source identity** (the key for caches and markers; see §1.3). It is a hash over:
- the `build_identity` **and** `content_identity` of exactly the groups the task consumes, across every role including baseline;
- the raw source signatures of the raw variables it consumes;
- `QdmSettings`;
- the model-policy hash and the input policy.

*Scope (rev 6).* The task source identity is a **local cache key and sits outside the portable chain**. The raw source signatures come from the existing `input_file_signature` (`gridfirst_spatial.py:743`), which hashes paths, sizes and mtimes. This is acceptable for invalidating caches on one host. A cache does not have to survive being moved to another host, and the task source identity is never used for approval.

**Tests:**
- Changing ssp245 twb invalidates the ssp245 twb tasks and no historical task.
- Changing the historical fit inputs changes both the historical **and** the future group identities, so both sets of tasks are invalidated.
- Changing historical tasmax invalidates the ssp245 tx90p task through its baseline role.
- Two groups with the same `build_identity` but different bytes have different `content_identity`, and the cache is not reused.
- The chain is acyclic: recomputing any link from its stored inputs reproduces it, without needing a later stage.
- **Portability (rev 6):** copy a root to a second path with different mtimes (or touch every file). `catalog_semantic_hash`, `manifest_hash` and `release_identity` stay byte-identical, while the operational check on file open flags the changed mtimes until the catalog is rebuilt. Run this on two hosts as well.
- Changing only `mtime_ns` or `size` in a catalog row leaves `catalog_semantic_hash` unchanged. Changing `sha256` changes it.

### 1.2 Input policy: the authoritative table (fails closed)

**Settings.**
- `IRT_CLIMATE_INPUT_POLICY` ∈ {`raw`, `corrected_release`, `corrected_validation`}. The default is `raw`, today's behaviour.
- `IRT_CORRECTED_INPUT_ROOT`; `IRT_CORRECTION_RELEASE_ID`; `IRT_PILOT_ID` (validation only).
- An optional `IRT_CATALOG_GENERATION` pin. If it is absent, `CURRENT` is resolved once.

**This table is the single authority.** Every other section points to it rather than restating it. Code implements it as one function, `check_policy(policy, *, catalog, read_paths, write_destinations)`, and every entry point calls it.

| | `raw` | `corrected_release` | `corrected_validation` |
|---|---|---|---|
| **Corrected-catalog inputs** | none (refuses if any are configured) | only the release root; the catalog must have `pilot_id = null` and the configured `release_id` | only `.scratch/qdm_pilot/<IRT_PILOT_ID>/`; the catalog and **every** group must carry that `pilot_id` |
| **Raw and reference reads (read-only)** | the production raw tree | the production raw tree (tas, hurs, pr; §1.3) | **allowed, read-only**: the production raw tree, IMD and ERA5 references, the geography artifacts |
| **Write destinations** | as today; live destinations are subject to §1.12 and §1.13 | staging roots; a live destination only under §1.12 and §1.13 | only `.scratch/qdm_pilot/<id>/…` (resolved, see §1.12); anything else is refused |
| **Artifacts stamped with a `pilot_id`** | refused | refused | required |
| **Accepted by universe check, inventory, seal, promotion** | n/a | yes | **no**: each one refuses any artifact that carries a `pilot_id` |
| **Twb source** | Stull computed from tas+hurs (legacy) | catalog twb, raise if missing | pilot catalog twb, raise if missing |

**Sources.** In both corrected modes, each variable's source comes from a fixed table:
- tasmax, tasmin and twb come from the (release or pilot) catalog;
- tas, hurs and pr come from raw discovery (`yearly_files_for_dir`, `source_inventory.py:87`, unchanged).

**Preflight** (`corrected_input_preflight`, run in both corrected modes):
- It checks every resolved `VariableSource` (§1.3), including the baseline and auxiliary years.
- For in-scope metrics it requires the full year set. The 60 % `MIN_YEARS_REQUIRED_FRACTION` tolerance does not apply to them.
- Exit codes:

| Code | Meaning |
|---|---|
| 0 | Clean |
| 3 | Failures found; the full report is written |
| 4 | Usage or IO error |

  `--report-only` uses the same codes and never schedules work. A normal run aborts on any code other than 0.

**Wet-bulb reads.** In both corrected modes, `heat_stress_gridfirst._twb_daily_for_year` (`:178`) reads the catalog twb and raises if it is missing. Stull is computed only under `raw`.

### 1.3 Source roles: per-variable, resolved once

**Data model.**
- `VariableSource(var, source ∈ {raw, catalog}, scenario, years, catalog_generation | None)`.
- `RoleSpec(role, variables: tuple[VariableSource, ...], scientific_deps)`.

**Resolver.** One resolver, `resolve_task_sources(metric, model, scenario, level, policy, generation)`, replaces `_metric_role_varnames` (`compute_indices_multiprocess.py:1819`). It returns the fully resolved specs with the required years attached.

**Shared consumers.** The planner, `_role_source_signatures` (`:1875`), `_resolve_baseline_year_to_paths`, the inventory provider and the worker `year_to_paths` all consume this **same object**. That removes the current rule that sends every non-eval role to historical.

**Examples.**
- **Corrected twb:** eval = [twb, catalog, task scenario].
- **tx90p ssp245:** eval = [tasmax, catalog, ssp245], plus baseline = [tasmax, catalog, historical, the baseline years].
- **Aridity:** eval = [pr, raw] + [tasmax, catalog] + [tasmin, catalog].

**Exclusions** read `scientific_deps`. That keeps the tas ancestry for twb.

**Markers and caches.**
- Compute markers (validated at `:5897`), ensemble markers and annual-cache sidecars carry the **task source identity**, the input policy and the roster-policy hash. A mismatch makes the marker invalid.
- Bump the method versions: `HEAT_STRESS_GRIDFIRST_METHOD_VERSION`, heat-risk/cold-risk `GRIDFIRST_METHOD_VERSION`, `ARIDITY_GRIDFIRST_METHOD_VERSION`, `ARIDITY_PET_CUBE_METHOD_VERSION`.

### 1.4 Geography and eligibility

All four files live under `india_resilience_tool/config/qdm_v1/`. Each is a Parquet file keyed on cell-centre (lat, lon), with a hash header that covers the grid arrays, the inputs and the generator code.

| Artifact | Contents |
|---|---|
| `geography.parquet` | Fixed land mask; GMTED elevation and pixel count; `himalaya_mask`; state and district (for stratification only) |
| `temp_eligibility.parquet` | `box_lat`, `box_lon`, `box_usable`, `temp_category` ∈ {corrected, masked_himalaya, uncovered_temp, ocean} |
| `twb_eligibility.parquet` | `ref_complete`, `twb_category` ∈ {corrected, masked_himalaya, uncovered_twb, ocean} |
| `pilot_strata.parquet` | Pilot cell set, footprint districts and blocks, gate classes and strata (§4) |

**Invariants (asserted when the artifacts are built):**
- `temp_category == corrected` ⇒ `box_usable`.
- `twb_category == corrected` ⇒ `ref_complete`.
- So a corrected cell always has a valid reference, and §4 V2 has no "corrected but reference-invalid" class.

**Independence.** Temperature eligibility and wet-bulb eligibility are independent. An island cell can be `uncovered_temp` and still be `corrected` for twb.

**How the fixed land support is derived** (`build_qdm_geography`):
1. **Source:** `historical/tasmax/ACCESS-CM2/1990.nc`, plus day 1 of each historical year 1990–2010 for **every** model and every corrected variable (tasmax, tasmin, tas, hurs).
2. **The mask:** the finite mask of the first source.
3. **Check:** the mask must be identical in every other sampled file. If any differs, stop and wait for a ruling.
4. **Recorded** in the header of `geography.parquet`:
   - the cell count (expected 10,197);
   - the sha256 of the packed boolean mask;
   - the hashes of the grid lat/lon arrays;
   - the list and hashes of the sampled files.
5. **Full check:** the builder then checks every day it reads (below). The sample only derives the mask; it never validates it.

**Land support.**
- **Assumption:** the land support is fixed.
- **Enforcement:** for every model, variable, scenario and day it reads, the builder asserts that the NEX finite mask equals the fixed land mask (10,197 cells).
- **On deviation:** stop, report and wait for a ruling.

**Box rule.** A box is usable if both of these hold:
- IMD tmax **and** tmin are valid (< 99) on every day of 1990–2010;
- at least 4 of the box's 16 cells are land.

`box_mean` is the mean over the box's land cells, which are the same set every day.

**Elevation.**
- Compute it two ways: (a) exactly as `h30.py` does (a boundless window over ±0.125°, then nanmean), and (b) a stricter footprint rule.
- If (b) changes **any** cell's membership compared with (a), stop and get a ruling. Otherwise freeze (a)'s membership.
- Assert the exact masked-cell identities, not just the count.
- Assert which of the 101 low northern cells have `box_usable`.
- Test the boundary cases: a cell at 30.125, elevations of 499 and 500 m, an ocean cell and an island cell.

**Stop rule.** Any mainland `uncovered_temp` cell, meaning one outside Andaman & Nicobar and Lakshadweep, is held for a ruling.

### 1.5 Data validity: three separate checks

0. **Raw-support assertion (on inputs; the same in both modes):** on every day read, `finite(raw) == land_mask` (§1.4). This check is independent of everything below, and the pilot does not relax it.
1. **Mask preservation (on outputs), per day:**
   - **Release (`corrected_release`):** `finite(output) == finite(raw)`.
   - **Validation (`corrected_validation`):** `finite(output) == finite(raw) & pilot_support`, where `pilot_support` is the frozen pilot cell set in `pilot_strata.parquet`. Every cell outside it is written as NaN. This is how the pilot is meant to behave, and it does not change the method. Release mode never accepts a file built under this rule (§1.2).
   - For tasmax/tasmin, `raw` means the raw file. For twb it means `twb_stull_pct_v1(tas, hurs)` (§2.2), computed after exact alignment has been asserted.
2. **Expected support (on outputs):** every cell in the mode's support (the land mask for release, `land_mask & pilot_support` for validation) is finite on every native-calendar date. Ocean slices that are all NaN are accepted. A support slice that is unexpectedly all NaN fails.
3. **Correction eligibility:** every finite target cell whose category is `corrected` has finite calibration and target tables, each with at least 25 samples. A corrected value that comes out NaN fails the group.

**Box fits use the whole box, even in the pilot.** `box_mean` is always computed over **every** land cell of the box, read from raw, whether or not those cells are in the output support. A pilot therefore never fits a box from a subset of its cells.

**What prevents false zero counts.**
- **Scope:** this covers only false zeros caused by missing inputs, and only for corrected-mode inputs that pass validation: the tasmax, tasmin and twb catalog files for the qdm_imd and qdm_era5 treatments. Checks 1–3, together with the full-year preflight, rule out such a zero.
- **Limits:** this is not a universal guarantee covering every reducer or treatment. Raw-mode, drop_only and WBGT treatments keep their existing missing-data behaviour, which is unchanged and not newly guaranteed.

### 1.6 Release matrix, frozen roster and output universe

**`build_release_matrix.py`** writes `release_matrix.parquet` and its hash. It records:
- per slug:
  - the treatment ∈ {qdm_imd, qdm_era5, drop_only, wbgt_route_b, wbgt_shade};
  - the levels and admin scope (the states and the canonical roster hash);
  - the scenarios and periods;
  - the eval, baseline and auxiliary years;
  - the per-variable sources;
  - the scientific dependencies;
  - **the frozen intended roster**;
  - the schema and method versions;
  - *(rev 6)* for qdm treatments, the **metric family** (§2.2 tolerance table) and its V2b class. The matrix builder **refuses** a corrected slug that has no family, or whose family has no tolerance.
- the expected universe: every unit × slug × scenario × period, plus every expected per-model artifact.

**Roster.** The intended roster for each slug is derived once, reviewed by the user and then frozen:
- **Start:** every model that has the required variables on disk today.
- **Then subtract:** `TEMPERATURE_EXCLUDED_MODELS`.
- **Record:** known data gaps (for example, IITM-ESM has no tasmax/tasmin) are recorded as explicit, reviewed exclusions.
- **Later failures:** after the freeze, a missing required model **blocks** the release. Shrinking the roster then needs a new explicit exclusion ruling. "Unavailable" never authorizes a reduction on its own.

**Per-model yearly outputs.** The default `delete_after_ensemble` cleanup (`compute_indices_multiprocess.py:5515`) deletes per-model yearly files. Staging compute therefore runs with `--yearly-cleanup-policy preserve`, and the universe includes those files. Any later cleanup is outside this release.

**Universe check** (`check_release_universe --treatments …`). It requires:
- every expected (state, district) and (state, district, block) row, exactly once;
- model keys ⊆ the frozen roster;
- no duplicates and no unexpected models;
- every expected per-model artifact present, even where its value is legitimately missing;
- every missing contribution backed by a permitted reason recorded in the matrix;
- `n_models` equal to the number of finite contributors.

Joins use canonical composite keys, with a uniqueness assertion before every join. The pilot variant runs against the pilot matrix (§4 G4) and is never accepted as the release check.

### 1.7 Model-exclusion policy

**`india_resilience_tool/config/model_policy.py`** is declarative only:
- `TEMPERATURE_EXCLUDED_MODELS`, with a comment citing NASA Tech Note rev 5 and the CMCC errata;
- `scientific_dependencies(slug)`;
- `allowed_models(slug, candidates)`;
- `validate_roster(slug, models)`, which raises on an excluded model.

**Enforced at:**
- the planner (`SKIP_REASON_DEFECTIVE_TEMPERATURE_INPUTS`);
- the ensemble step (`:5240`, `:5380`);
- `master_builder._collect_district_data` (`:512`) and `_collect_block_data` (`:553`), which take a required `metric_slug`;
- the WBGT tools: `ENSEMBLE_MODELS` → 16 in `wbgt_route_b_prepare.py`, plus a `validate_roster` call in `publish_route_b_outdoor.py`, `publish_carbonplan_shade.py` and `build_carbonplan_shade_release.py`.

**Old per-model folders.** The pipeline filters stale per-model folders out and does not delete them. At promotion, exact replacement **removes** them from live `processed/`, but they are **kept in the verified backup**.

### 1.8 Release lock: shared leases, exclusive ownership and takeover

**Module.** `tools/pipeline/release_lock.py`. It is filesystem code, so it stays out of `config/`, in line with `india_resilience_tool/config/AGENTS.md`. All the writer entry points live in `tools/`.

**Layout.** Under `irt_data/.release_lock/`:
- `exclusive.json`;
- `takeover.json` and `takeover.reclaim`;
- `leases/<token>.json`;
- `freeze_qdm_v1.json` (§1.12) and `active_release.json` (§1.13).

**Owner identity.** Host, PID, process-start time and a unique token. The process-start time defeats PID reuse.

**Two record operations, never mixed up (rev 6):**

| Operation | Used for | Mechanism |
|---|---|---|
| `create_record_if_absent(path, record)` | acquiring `exclusive.json`, `takeover.json`, `takeover.reclaim`, leases, group locks, `.reclaim` files | write the full JSON to `<name>.<token>.tmp`, fsync, `os.link` to the final name (atomic; fails if the name exists; works on NTFS and in WSL), remove the tmp file |
| `replace_owned_record(path, record, *, expected_token, authority)` | changing the owner of `exclusive.json` during takeover; updating the owner's own operational fields | write the full JSON to the tmp file and fsync; re-read `path` and require its token to equal `expected_token`; require that the caller holds `authority` (the record itself, or `takeover.json` for an owner transfer); then `os.replace` (atomic on the same volume) |

`replace_owned_record` does not compare-and-swap at the filesystem level. It is safe because **only the holder of the authority may call it**, and a takeover serializes authority through `takeover.json`. Writers never call it. A writer that sees `exclusive.json` refuses, whoever owns it.

**Readers.** A reader that finds an owner file which is **unreadable, partial or schema-invalid** treats it as **held by an unknown owner and blocks**. It is never treated as absent. The same rule applies to `group.json`, `owner.json`, `exclusive.json` and `takeover.json`.

**Writers** (`compute_indices_multiprocess`, `build_master_metrics`, `build_processed_optimised`, `build_state_values`, both WBGT publishers) hold a **shared lease for their entire mutation period**, through a context manager. A writer:
1. creates its lease;
2. then checks for `exclusive.json`;
3. if one exists, removes its own lease and refuses.

The lease context manager also enforces the destination rules in §1.12 and §1.13.

**Promotion:**
1. creates `exclusive.json`;
2. then checks for live leases;
3. if there are any, removes `exclusive.json` and refuses. It does not wait.

These two orderings guarantee that at least one side sees the other.

**Promoter children.** The promoter's own child operations (`--manifest-only`, the audits, the state-value checks) run with `IRT_RELEASE_LOCK_TOKEN=<exclusive token>`. A writer whose token matches is authorized, but only for the operation the promoter declares (§1.12).

**Stale writer leases.** A promoter that holds exclusive ownership can reclaim a lease with `--reclaim-stale`. It does so only when the lease's owner is on **this host** and its (PID, start time) is not alive.

**Stale exclusive ownership: serialized takeover** (`promote_qdm_release.py --takeover`). This is the only way past a stale `exclusive.json`.
1. **One takeover at a time.** `create_record_if_absent(takeover.json)`. If the file already exists:
   - **If its owner is alive, or on another host, or unreadable:** stop.
   - **If its owner is dead on this host:** reclaim it. First `create_record_if_absent(takeover.reclaim)`, which only one reclaimer wins. The winner re-verifies that the owner is dead, removes `takeover.json` and `takeover.reclaim`, and starts again at step 1.
2. **Verify the old owner.** `exclusive.json` must be readable and valid, its owner must be on this host, and its (PID, start time) must not be alive. Otherwise remove `takeover.json` and refuse. An owner on another host, or an unreadable record, needs a manual ruling.
   - *Interrupted transfer.* If the owner of `exclusive.json` is the **dead takeover owner just reclaimed** (the transfer completed but `takeover.json` was never removed), treat it as a stale owner in the same way.
3. **Transfer ownership.** `replace_owned_record(exclusive.json, new_record, expected_token=old, authority=takeover.json)`. The new record names the new owner and `previous_token=old`. Then remove `takeover.json`.
4. **Derive the state.** Recovery never reads a progress record. The new owner works out the promotion state **from the files on disk**, using the derivation table in §6.5, and the outcome follows from that state:

| Derived state | Allowed outcome |
|---|---|
| **No backup manifest, and every target is untouched**, meaning live matches the expected pre-release inventory recorded in `approved_inventory.json` | **Verified abort.** Delete the partial backup directory (identified by the token in its name), then release exclusive ownership. No backup is needed, because nothing live was changed. |
| A verified backup manifest exists, and every target is in a recognized state | `--restore`, which is always allowed |
| A verified backup manifest exists, and the promotion is **fully promoted** (as defined in §6.5) | `--restore` or `--finalize` |
| The backup manifest is missing, but some target is no longer untouched | **INCONSISTENT.** Refuse automatic mutation and wait for a manual ruling. |
| The backup manifest fails verification, or any target is in an unrecognized state | **INCONSISTENT.** Refuse automatic mutation. |
| The backup owner (from the token chain) is alive | Stop. This is not a takeover case. |

   A fresh promotion is never started from a takeover. Child audits run under the new token.

**Duration.** Exclusive ownership is **held through a failed promotion, through takeover, and through restore or finalize**.

**Tests:**
- Ordering:
  - promotion cannot start while a writer is running;
  - a writer cannot start during promotion;
  - an authorized child can run its declared operation and no other.
- Identity:
  - PID reuse is detected;
  - an owner on another host is refused;
  - an empty, partial or schema-invalid owner file blocks.
- **Crash points between operations (rev 6)**, injected *between* the filesystem operation and anything that follows it:
  - after `exclusive.json` is created, before the lease check: takeover, then **verified abort**;
  - during backup copying, before the manifest is written: verified abort, and the partial backup is deleted;
  - after the backup manifest is written and made read-only, before the first swap: restore, which changes nothing live and is accepted;
  - after `.incoming` is copied, before rename;
  - after live is renamed to `.replaced`, before `.incoming` is renamed in;
  - after the swap, before verification;
  - after the metadata is regenerated, before the audits;
  - after the audits pass, before cleanup: `--finalize` is allowed;
  - after `takeover.json` is created, before `exclusive.json` is replaced: the dead takeover owner is reclaimed;
  - after `exclusive.json` is replaced, before `takeover.json` is removed: the interrupted-transfer case.
- Takeover races:
  - with two competing takeovers, exactly one wins;
  - with two competing reclaimers of a dead takeover, exactly one wins;
  - the takeover guard refuses while the old owner is alive.
- Recovery authority: a recovery owner is authorized for child audits.

### 1.9 Builder recovery states

Ownership uses the same owner identity and record operations as §1.8. Precedence is **group > tmp > lock**: a committed group decides first, then any temporary directory, then the lock.

| State | Action / result |
|---|---|
| Committed group, identity matches, all hashes verify | **DONE** (skip). A leftover lock or tmp from the same token is cleaned. |
| Committed group, identity matches, a file is missing or differs | **FAILED**: refuse, manual |
| Committed group, identity differs | **FAILED**: refuse (a new release root is needed) |
| No group; tmp has a complete, verified `group.json`; owner dead on this host | Reclaim, then finish the rename → DONE |
| No group; tmp incomplete; owner dead on this host | Reclaim, delete **only** that owned tmp, rebuild |
| Owner alive, or on another host | **PENDING**, which is not success. The run exits non-zero while any group is pending. |
| Tmp with no matching owner record | **FAILED**: refuse, manual |
| Two reclaimers | Reclaiming needs `create_record_if_absent(.reclaim)`; only the winner proceeds |

Temporary directory names are unique (`<group_id>.<token>`).

**Commit order inside the temporary directory:**
1. All `.nc` files are written and verified.
2. `group.json` is written atomically.
3. `owner.json` is removed.
4. The directory is renamed into `groups/`.
5. The lock is removed.

**After a crash:**

| Where the crash happened | What it looks like | Action |
|---|---|---|
| Between steps 2 and 4 | tmp with `group.json`, possibly still with `owner.json` | Row 4 of the table above |
| Between steps 4 and 5 | committed group with a leftover lock | Row 1: verify the group, then clean the lock. Only allowed when the lock's owner is dead on this host, or its token matches. |

### 1.10 Holdout protocol (applies to V1 and V2)

- **Calibration tables:** the reference table and the model-historical table use **training years only** (1990–2002).
- **Target quantiles:** the target-model quantile table (`q_sim` in `qdm_adjust`, `wbgt_qdm_bias_correction.py:160`) is estimated from the **defined application period**. In the diagnostic that is the full 1990–2010 model-historical series (`qdm_applicability.py:309-314`: `correct(tr_ref, tr_hist, hist)`). Model data from 2003–2010 therefore enters `q_sim`. This is inherent to QDM and allowed.
- **Held-out observations:** reference data from 2003–2010 **never** enters any correction fit.
- **Threshold baselines** follow the diagnostic. Model percentile thresholds come from the full corrected-holdout series (`fn(test_slice, hold)`), and reference thresholds come from the full reference.
- **V1** reproduces exactly that target period.
- **V2** uses **the same application period (1990–2010)**, so its holdout differs from V1 only in the production recipe.

### 1.11 Pilot validation mode (isolated, using the same code)

- **Policy:** `corrected_validation`, with `IRT_PILOT_ID`. Its permissions are defined **only** by the §1.2 table: it reads raw and reference data read-only, accepts only pilot catalogs, writes only to pilot roots, and requires every artifact to carry the `pilot_id`.
- **Same code as production:** `build_corrected_catalog`, the catalog-backed provider, `resolve_task_sources`, the preflight, the workers and the production reducers and master builder are the **same functions**. Only the policy value, the support rule (§1.5) and the root allow-list differ.
- **Pilot identity:** the `pilot_id` is carried in every group, catalog manifest, marker, master and report.
- **Why:** the integrated catalog → compute → master path is exercised end to end on the pilot (G4) before the national run.

### 1.12 Deployment sequencing and the live-destination freeze

**Isolated implementation.**
- All implementation CHGs (§8 steps 2–9) are built and committed on a **feature branch, `release/qdm_v1`**, in an isolated worktree.
- The live checkout on `add_flood_depth` (or `main`) does not receive `model_policy.py`, the new collectors or the input policy until promotion.
- So the live checkout's routine builds keep today's behaviour: raw inputs and all models.

**Destinations are resolved before any rule is applied (rev 6).** Every writer resolves each destination it will write with `os.path.realpath` (Python ≥ 3.8 resolves NTFS junctions and symlinks) and confirms the result with `os.path.samefile` against the protected roots. A write through a staging junction that leads into live is therefore a **live** write.

**Protected live destinations**, listed in `freeze_qdm_v1.json`:
- the live `processed/{slug}` and `processed_optimised/metrics/{slug}` for every matrix slug;
- **shared live metadata, whatever the slug:** `bundle_manifest.json`, `parity_report.json`, `active_release.json`;
- the targets of the geometry and context junctions (staging links to them read-only).

**The freeze rule** (release-branch writers enforce it in the lease context manager, from the start of staging (§5) until finalize):

| Write | Rule |
|---|---|
| Matrix slug → protected live destination | **Refuse** |
| Matrix slug → approved staging root (`C:/irt_qdm_s1/…`, listed in the freeze file) or a pilot root | **Permit** |
| Authorized promoter child (token matches `exclusive.json`) | Permit **only** the operation and destinations the promoter declares in an env-passed declaration, for example `manifest-only → bundle_manifest.json`. Anything else is refused. |
| Any slug → shared live metadata, except as an authorized promoter child | **Refuse** |
| Non-matrix slug → its own live destination | Permit, unless the destination resolves to shared live metadata |

- **Live-checkout writers** predate the lock, so the freeze is an operator rule for them, recorded in `STAGING.md`. They may build non-matrix slugs (precipitation, flood, context and so on). They may not build a matrix slug or the shared manifest; that waits until after finalize.

**Code activation.**
- **When the code goes live:** during the promotion outage. Checking out the approved `release/qdm_v1` commit in the live worktree is an **explicit operator step named in the approval**. The promoter then verifies it (§6.4 precondition).
- **Why it is independent of the data:** the release changes no dashboard read path. Its only runtime change is the Read the Docs HTML, which is a promotion target. Data promotion and data restore therefore do not depend on which commit is checked out. The release-time write rules of §1.13 come from data (`active_release.json`), not from the checkout.
- **Rolling back code:** the prior commit is recorded in the backup manifest. Returning to it is a separate operator checkout.
- **Main line:** merging into the main line is a separate, authorized git action.

### 1.13 Active-release policy (protects the release after cutover) (rev 6)

**The problem.** Once the freeze is lifted, the default input policy is `raw` again. Without a further guard, a routine live rebuild would replace corrected metrics with raw ones on the reduced roster, while the disclosure stayed unchanged.

**The record.** `irt_data/.release_lock/active_release.json` is shared live metadata (§1.12). The promoter installs it as an ordinary **replacement** target (§6.3) and backs it up with `existed_before`. It contains:
- `release_id`, `release_identity`, the sealed `catalog_generation`, `catalog_semantic_hash` and the model-policy hash;
- per published matrix slug: the treatment, the **required input policy** (`corrected_release` for qdm treatments, `raw` for drop_only and WBGT), the frozen roster hash, and the method and schema versions from the release matrix.

**No approval hash (R6-1).** The record does **not** contain `approved_inventory_hash`. The record is an inventory target, so its bytes are hashed by the inventory, and including the inventory hash would make a cycle. The approval hash goes in the **promotion receipt** (`irt_data/_release_qdm_v1/promotion_receipt.json`, §6.4 phase 4). The receipt is operational: it is not an inventory target, not backed up and not restored. Restore writes its own `restore_receipt.json` next to it.

**The rule** (enforced in the release code's lease context manager, after the freeze is lifted). The checks depend on the treatment (R6-4):

| Write | Rule |
|---|---|
| **QDM slug** (qdm_imd, qdm_era5) listed in the record → its live destination | Permit only if the run uses the `corrected_release` policy, its `release_identity` and pinned generation equal the record's (the generation is the sealed one), and its model-policy hash, roster hash and method versions equal the record's. Otherwise **refuse**. |
| **Raw-treatment slug** (drop_only, wbgt_route_b, wbgt_shade) listed in the record → its live destination | Permit only if the run uses the `raw` policy with **no** corrected settings configured (§1.2 raw row), and its model-policy hash, frozen roster hash, method versions and per-variable source policy equal the record's. **No catalog generation is required or checked.** Otherwise **refuse**. |
| Listed slug → a non-live root (raw experiments, a future `qdm_v2` staging) | Permit, with no policy constraint |
| Slug not listed | As today |
| `active_release.json` unreadable or schema-invalid | Block every live write to a matrix slug (fail closed) |

**Publication identity.** A permitted live write stamps its markers with `release_id` and `release_identity` **read from the record**. A raw-treatment run can therefore record which release it belongs to without configuring a corrected catalog.

- **A later release** replaces `active_release.json` only through its own promotion.
- **Restore** puts back the previous `active_release.json`. If none existed before, restore deletes it. Restore also reinstates `freeze_qdm_v1.json` as it was when promotion started. Live writers therefore stay frozen after a restore until the operator lifts the freeze. This covers the period when the release code may still be checked out against the restored data.
- **Tests:**
  - After cutover, a raw live rebuild of a QDM slug is refused, and a corrected rebuild with the matching identity is permitted.
  - A drop_only or WBGT live rebuild under `raw`, with no corrected settings and the matching roster and method, is permitted. The same rebuild is refused if any corrected setting is configured, or if the roster or method differs.
  - A raw build into a scratch root is permitted.
  - Restore puts back the earlier policy, including its absence, and the freeze.
  - An unreadable record blocks.
  - The record contains no `approved_inventory_hash`. The inventory → record → inventory cycle is checked by recomputing the inventory hash from its stored inputs.

---

## 2. Science recipe

### 2.1 QDM core (`india_resilience_tool/compute/qdm.py`)

- **Origin:** a vectorised port of `pseudo_doy`, `quantile_table` and `qdm_adjust`.
- **Settings:** a frozen `QdmSettings`:
  - additive;
  - nq = 100;
  - window = 31;
  - at least 25 samples;
  - endpoint behaviour as follows. **Quantile ranks are clamped to the endpoint levels (0.005 and 0.995). Corrected values keep their additive tail residual and are not clipped to the reference endpoints.** This matches `wbgt_qdm_bias_correction.py:185`.
- **No global state** and no new dependency.
- **Day of year** comes from the cftime (month, day). 29 Feb and the 360-day calendar's 30 Feb take 28 Feb's day of year. The output keeps the native time axis.

### 2.2 Units, Stull, alignment and serialization

**Units.**
- tas, tasmax and tasmin must have units `K` and values between 150 and 350. They are converted to °C in float64.
- hurs (NEX and the ERA5 reference) must have units `%`.

**Stull.** The one named algorithm is `twb_stull_pct_v1` = `stull_twb_c_pct(tas_c, rh_pct)`:
- It always treats RH as percent and clips it to 0–100. There is no scale inference.
- It is used for NEX raw twb, for the twb that is passed through unchanged, and for the ERA5 reference.
- Legacy `stull_twb_c` stays as it is, for raw mode.

**Stull tests:**
- **Parity:** `stull_twb_c_pct` must match `stull_twb_c` bitwise, but **only on arrays where the legacy inference picks percent** (max > 1.5).
- **Low humidity:** arrays with low humidity are tested against the explicit formula.
- **Chunks:** results do not depend on chunk size.

**Alignment and calendar.**
- tas/hurs and tasmax/tasmin must be exactly aligned in lat, lon and time.
- Dates must be unique, in order, and complete for the native calendar (365, 366 or 360 days).
- The corrected read path applies the existing `_drop_feb29` (`heat_stress_gridfirst.py:140`).
- Tests cover 29 Feb (Gregorian) and 29 and 30 Feb in a 360-day calendar.

**Encoding.**
- Raw inputs must be unpacked float32. Packed inputs (`scale_factor`/`add_offset`) are rejected.
- All inherited `encoding` is dropped, and the following is set explicitly:
  - float32;
  - `_FillValue` = NaN;
  - zlib level 1;
  - the raw chunk shape;
  - the h5netcdf engine.
- If an attribute in `attrs` conflicts with this encoding, it is removed and logged.
- tasmax and tasmin stay in K; twb is in °C.

**Passthrough.** Masked and uncovered tasmax/tasmin cells are **copied from the raw float32 array**, not converted to °C and back. Passthrough twb is `twb_stull_pct_v1`, computed in float64 and stored as float32.

**Three precision tiers:**
1. **Algorithm parity**, in float64 in memory, against the diagnostic: ≤ 1e-6.
2. **Serialization error** after reopening: ≤ 1e-4 (K or °C). Passthrough cells must be bitwise identical to raw.
3. **Downstream effect of serialization, measured through the production reducers.**
   - **Method:** on the pilot's **complete district footprints** (§4 G4), compute every in-scope metric twice: once from float64 corrected arrays, and once from the reopened float32 files. Aggregate both to districts and blocks with the production area weights.
   - **Scope:** this includes recomputing the historical percentile thresholds, the spell metrics (WSDI, CSDI) and PET/aridity.
   - **Tolerances (rev 6: complete).** They are set per **metric family**, in the metric's own unit, on the period mean at **district and block level** (both are published units). Every corrected slug is mapped to exactly one family in the release matrix (§1.6), using the diagnostic's family assignment (`qdm_applicability.py:153-219`, `qdm_temp_imd.py:118`).

     | Family | Unit | Examples | Tolerance |
     |---|---|---|---|
     | `count` | d/yr | txge30, txge35, tropical nights gt25/gt28, tnle10, tnle5, txle15, **WSDI, CSDI** (spell *days*), twb_days_ge_28/30 | ≤ 0.05 d/yr (about one changed day in a 21-year period) |
     | `spell` | days (longest run per year) | tnle10_consecutive_cold_nights | ≤ 0.1 d |
     | `events` | events/yr | any corrected event-count slug (for example heatwave event counts on tasmax, if the matrix contains one) | ≤ 0.05 events/yr (about one event in a 21-year period) |
     | `pct` | percent of days | tx90p, tn90p, tx10p, tn10p | ≤ 0.05 pp |
     | `degC` | °C | txx, tnx, tnn, tasmax summer mean, tasmin winter mean/min, twb annual/summer mean, twb annual max | ≤ 0.001 °C |
     | `ratio` | dimensionless | aridity P/PET | ≤ 0.0005 |

     A test asserts that every qdm slug in the release matrix maps to a family in this table. There is no default family.
   - **Cell level:** results are reported for information only. A single flipped day is 0.048 d/yr, so a cell-level gate would in effect demand zero flips, and that is **not** the intent.
   - **Fixed-threshold flips:** counted and reported per threshold.

**Post-write check.** Every file is reopened to verify coordinates, dates, units, encoding, the three validity checks and the tolerances above.

### 2.3 Temperature: common daily shift, then repair

1. Fit per usable box: IMD against `box_mean` (over every land cell of the box, §1.5), for 1990–2010.
2. Compute the daily shift `delta_box(t) = QDM(box_mean)(t) − box_mean(t)`.
3. For each corrected cell: `raw_cell(t) + delta_box(t)`.
4. **Repair:** in corrected cells, set tasmin = tasmax wherever tasmin > tasmax. Passthrough cells are never touched.
5. Record, per cell × year × model × scenario × window:
   - raw inversions;
   - inversions created by the correction;
   - total days repaired.

Aridity uses the corrected tasmax/tasmin with **raw** precipitation.

### 2.4 Wet-bulb

- twb is computed with `twb_stull_pct_v1` on NEX and on the reference.
- QDM is applied directly to twb, per cell whose `twb_category == corrected`.

### 2.5 Windows

- **Fit:** 1990–2010.
- **Apply:**
  - historical 1990–2010;
  - SSP blocks 2020–2039, 2040–2059 and 2060–2080. The blocks do not overlap, because yearly outputs need exactly one value per year, while the reporting periods overlap at 2040 and 2060.

---

## 3. Builder (`tools/pipeline/build_bias_corrected_inputs.py`)

**Work units.**
- **temp group:**
  1. Take a builder lease (§1.1).
  2. Load tasmax and tasmin.
  3. Assert alignment and support.
  4. Correct both.
  5. Repair.
  6. Run the validity checks.
  7. Write to `_tmp/<group_id>.<token>/` with `owner.json`.
  8. Reopen and verify.
  9. Write `group.json`.
  10. Rename into `groups/` in one rename.
- **twb group:** the same steps without repair.

**Limits.**
- Work is chunked by cells (default 512), with a capped number of workers.
- Box fits always load every land cell of each touched box (§1.5).
- Recovery follows §1.9.

**Pilot runs.** Pilot and `--limit-cells` runs require `corrected_validation`. They write only to `.scratch/qdm_pilot/<id>/`, stamp `pilot_id`, and use the pilot support rule (§1.5). The pilot catalog and pilot preflight accept them. Everything release-side refuses them (§1.2).

**Capacity accounting** is measured in G3, and every term is listed:

| Volume | Terms |
|---|---|
| **D:** | the corrected tree (about 90 GB, to be re-measured) + `_tmp` groups in flight + catalog generations + the promotion backup + `.incoming` + `.replaced` at peak |
| **C:** | the staged processed and optimised trees (measured from the live affected slugs) + the build caches + the baseline checker worktree (§5 step 12) |

---

## 4. Validation gates (criteria frozen in their CHG before the run; the user reviews them)

### V1. Diagnostic parity

Under the diagnostic recipe and the §1.10 protocol:
- the §6.1 and §7 corrected series reproduce to within **1e-6 in float64**, and the verdict tables match exactly;
- `box_mean` over land cells equals the `skipna=False` mean on interior boxes.

### V2. Production holdout on the pilot

**Scope:** the full production recipe (common shift, repair, `twb_stull_pct_v1`, serialized float32). The pilot is never released.

**Protocol (§1.10):** the same application period as V1. Scoring is done on **the final repaired, serialized outputs, using the production reducers** from `heat_risk_gridfirst`, `cold_risk_gridfirst`, `heat_stress_gridfirst` and `drought_risk_gridfirst`, applied to the pilot arrays.

**Order of aggregation.** There are two named calculations, both reported, for different purposes.
- **`cell_first`, used for production acceptance.**
  - **Method:** apply the production reducer to each cell's daily series, then take the unweighted mean of the cell metric values over the box's corrected land cells. Compare that with the same reducer applied to the IMD box series.
  - **Purpose:** this matches the cell-first behaviour in production.
  - **Caveat:** IMD's 1° series is a coarser reference. For thresholds, extremes and spells, the IMD box value is a smoothed reference, and this caveat is disclosed with the V2b table.
- **`aggregate_first`, for comparison with the diagnostic only.**
  - **Method:** reduce the box-mean daily series of the corrected cells, then compare with IMD.
  - **Purpose:** this tests calibration at box level and is comparable with V1 and §6.1. It is not used for acceptance.
- **Wet-bulb:** twb metrics are scored per cell against the ERA5 cell. Only `cell_first` applies.
- **Limit of the common-shift check:** the identity that holds under the common shift (V2a1) is algebra only. It does **not** show that the production metrics are valid; only V2b does.

**V2a1. Algebraic checks before repair** (class-A boxes, below):
- the mean of the corrected cells **equals the QDM-corrected box mean** (≤ 1e-4 after serialization);
- differences between cells equal the raw differences (≤ 1e-4).

**V2a2. After repair:**
- Report repaired, raw and correction-created inversions, broken down by model, scenario/window and box/cell, plus the 10 worst cells.
- **Stop** if any model exceeds 1 % of corrected cell-days, or any cell × model × window exceeds 5 %.
- Report the effect of repair on tnn, tnx, tropical nights, the cold-night counts, CSDI and PET/aridity.

**V2a3. Mixed-mask boxes:** reported separately, with no claim of equality.

**V2b. Final-output acceptance table.** It is frozen with one row per corrected metric (22 temperature + 5 twb + aridity), and each row carries:
- the metric family, unit and floor (from `Q.FLOORS`);
- the diagnostic verdict;
- the pass rule.

| Metric class | Pass rule |
|---|---|
| **All metrics (non-degradation)** | corrected median abs-err ≤ raw median abs-err + floor, **and** p90 abs-err ≤ raw p90 + floor |
| **Diagnostic MATERIAL** (tropical nights gt25/gt28, txge30, tnx, tnn, winter min, winter mean; twb_days_ge_28, twb summer/annual mean, twb annual max) | corrected median abs-err ≤ 0.6 × raw |
| **Rare-event metrics** (txge35, twb_days_ge_30, tnle5, tnle10_consec, CSDI/WSDI) | relative rules are scored only on units whose reference rate is ≥ 1 event/yr; every other unit must have abs-err ≤ floor |
| **Aridity** | median abs-err ≤ 1.05 × raw, **and** the `classify` label is not WORSE |

**Gate populations (rev 6: classify first, then count).** Everything is frozen in `pilot_strata.parquet` before any run.

*Step 1. Classify each pilot cell, per treatment (temp or twb).* The classes are mutually exclusive, and the first matching row wins:

| Precedence | Class | Rule | What is tested |
|---|---|---|---|
| 1 | **B: passthrough** | category ∈ {`masked_himalaya`, `uncovered_temp`, `uncovered_twb`} | **Unchanged values:** bitwise equal to raw for tasmax/tasmin, equal to `twb_stull_pct_v1` for twb. No performance rule. |
| 2 | **C: mixed-mask** (temp only) | category `corrected`, and the cell's box contains **any** land cell that is not `corrected` | Only the **non-degradation** rule, scored on the box's corrected cells against the IMD box. No 0.6× rule. |
| 3 | **A: corrected, complete** | category `corrected`, and (temp) every land cell of its box is `corrected` / (twb) any corrected cell | The full V2b rules |
| — | (ocean) | excluded | — |

By the invariants in §1.4, a corrected cell always has a valid reference. Classification asserts this, and a violation is an error, not a class. The temp unit is the box: a box is A or C, and all of its corrected cells share that class. The twb unit is the cell.

*Step 2. Evaluability, per (metric, class, stratum) population.* This is an **outcome**, not a class:
- **Evaluable** if it has at least **5 units** (boxes for temp, cells for twb), and for rare-event rules, at least **3 units with a reference rate ≥ 1 event/yr**.
- Otherwise **NOT EVALUABLE**. It is listed by name in the V2 report and never passed silently. **By user ruling (rev 6), NOT EVALUABLE is reported only and does not block the national build.** The disclosure notes any stratum that shipped without being evaluated (§9).

**Statistics:**
- **Pooled across models** (unit × model pairs) for the gate.
- **Per model:** reported as well. A model is flagged if its own non-degradation rule fails, and a flagged model is a stop item for the user.

**Where the 0.6× MATERIAL rule applies:**
- It is gated **only** on the pooled class-A population of **interior** boxes (temp) and on **all class-A cells** (twb). These are the populations comparable with the national diagnostic.
- In smaller strata (coastal, north-low, island), only **non-degradation** is gated, and the improvement ratio is reported.
- A national improvement in the diagnostic does not imply a 40 % improvement in every small stratum.

**The 101 low northern cells:** each is classified by the precedence table above, from its actual eligibility (§1.4). They are not treated as one block.

**V2c. Window seam**, independent of the holdout:
- **Inputs:** future scenarios, the full production fit tables (1990–2010), and QDM treatments only. drop_only and WBGT are excluded.
- **Cells:** the pilot strata, **including class-A boxes**.
- **Comparison:** the non-overlapping blocks against a correction of each whole reporting period, for 2020–2040, 2040–2060 and 2060–2080.
- **Tolerance per unit and metric:** `tol = max(floor_f, 0.10·|Δproj|)`, where:
  - Δproj = (per-period-corrected period value) − (historical value), as an absolute value;
  - the floor applies when Δproj is near zero;
  - the metric → family → unit → floor table is frozen.
- **Pass:** p95 of |Δ|/tol ≤ 1 **and** the maximum ≤ 2, overall and per stratum (north-low, coastal, island, mixed-mask, interior, 360-day). A stratum below the evaluability minimum is NOT EVALUABLE and is reported only.
- **Also report:** the 10 worst units, the 31 Dec → 1 Jan jumps at 2039/40 and 2059/60 compared with other year boundaries, and WSDI/CSDI spells that cross a seam.

**V2d. Reasonableness only** (not an acceptance test). For example, the ex-Himalaya twb_days_ge_28 rise of about +13 d.

### G3. Timing and capacity

One model × one scenario for both groups. Measure wall time, peak RSS per worker, tmp size and output size. Nothing is extrapolated before it has been measured.

### G4. Stratified pilot

**The pilot has two parts (rev 6):**

1. **Scientific strata** (sampled cells and boxes) for V2b and V2c: the 101 low northern cells, coastal boxes, island cells, mixed-mask boxes, interior boxes, and KACE-1-0-G (360-day).
2. **Complete district footprints** for the serialization tier (§2.2 tier 3) and the end-to-end master and universe checks.
   - **Which districts.** One district per criterion, chosen deterministically: among the districts that meet the criterion, pick the one with the fewest footprint cells, breaking ties by `admin_key`. The criteria are:
     1. interior, all class-A temp boxes;
     2. coastal;
     3. one that contains low northern cells;
     4. one that mixes Himalaya-masked cells with corrected cells (passthrough and correction inside one district);
     5. an Andaman & Nicobar district: `uncovered_temp`, but corrected for twb.

     The selection and the resulting list are frozen in `pilot_strata.parquet`.
   - **Footprint.** Every cell with `area_m2 > 0` for the district in the **production** area weights: the same boundaries and the same `build_area_weights` (`gridfirst_spatial.py:336`) or `read_spatial_weights_cache` (`:519`) path that the masters use. Coverage is therefore never changed and no weights are renormalized.
   - **Blocks.** Every block in those districts is included. The pilot asserts that each block's footprint is a subset of its district's footprint, computed from the block weights rather than assumed. This means every published block in those districts is complete, and block serialization is tested directly.
   - **Box fits** for every touched box use all of its land cells (§1.5).
   - **Pilot matrix and universe.** A pilot release matrix lists exactly these districts and blocks × the pilot slugs and models. The pilot universe check requires exactly those rows: no more, no fewer.

**End-to-end run, in validation mode (§1.11):**
1. builder
2. pilot catalog
3. preflight
4. compute with `resolve_task_sources` and the workers
5. masters
6. pilot universe check
7. serialization tier 3 on the footprints

The run also includes a `validate_roster` rejection.

### G5. Coverage

Category counts per eligibility artifact, plus the results of the land-support assertion.

---

## 5. Staging (generated, ordered and prerequisite-checked)

`build_release_matrix.py --emit-plan` writes `STAGING_PLAN.json`. Commands are partitioned by treatment. Each step checks the outputs it depends on before it runs, and **refuses to run out of order**. Every writer holds a shared lease and runs under the live-destination freeze (§1.12), which is created at step 0.

0. **Freeze:** write `freeze_qdm_v1.json`, listing the protected live destinations and the approved staging roots.
1. **Junctions:** link geometry and context from staging to production.
   - Fingerprint the target before and after; any change fails the run.
   - Builders run with `--skip-geometry --skip-context`. Junction targets are protected destinations, so an accidental write through a junction is refused.
   - Junctions are excluded from every inventory.
2. **Corrected tree:** the national build, then `build_corrected_catalog` (under `catalog.lock`), then `corrected_input_preflight --report-only`, which must exit 0.

**Environment per treatment (R6-4).** `STAGING_PLAN.json` emits each command with a **complete** environment, never one inherited from the previous step. Every command starts from a cleared set of `IRT_CLIMATE_INPUT_POLICY`, `IRT_CORRECTED_INPUT_ROOT`, `IRT_CORRECTION_RELEASE_ID`, `IRT_CATALOG_GENERATION`, `IRT_PILOT_ID`, `IRT_PROCESSED_ROOT` and `IRT_PROCESSED_OPTIMISED_ROOT`, then sets exactly the values below. `check_policy` (§1.2) refuses a raw run that has any corrected setting.

| Treatment | Set | Must be **unset** | Checked before run |
|---|---|---|---|
| qdm_imd, qdm_era5 | `IRT_CLIMATE_INPUT_POLICY=corrected_release`, `IRT_CORRECTED_INPUT_ROOT=<qdm_v1 root>`, `IRT_CORRECTION_RELEASE_ID=qdm_v1`, `IRT_CATALOG_GENERATION=<pinned>` | `IRT_PILOT_ID` | catalog pin and hash, preflight exit 0, frozen roster |
| drop_only | `IRT_CLIMATE_INPUT_POLICY=raw` | `IRT_CORRECTED_INPUT_ROOT`, `IRT_CORRECTION_RELEASE_ID`, `IRT_CATALOG_GENERATION`, `IRT_PILOT_ID` | frozen roster, model-policy hash, method versions, per-variable sources = raw |
| wbgt_route_b, wbgt_shade | `IRT_CLIMATE_INPUT_POLICY=raw`, plus the publisher's own `--models <16>` and `--processed-root` | the same as drop_only | the same as drop_only, plus `validate_roster` in the publisher |
| bundle / state-value steps (6–8) | `IRT_PROCESSED_ROOT`, `IRT_PROCESSED_OPTIMISED_ROOT` → C: staging | all corrected settings | — (no climate inputs read) |

3. **Compute qdm_imd + qdm_era5** (qdm environment):
   ```
   compute_indices_multiprocess --output-root C:/irt_qdm_s1/processed --metrics <qdm slugs> --state <each> -l both --yearly-cleanup-policy preserve
   ```
4. **Compute drop_only** (drop_only environment, with corrected settings cleared): the same command with `--metrics <drop_only slugs>`.
5. **Masters:** `build_master_metrics --processed-root C:/irt_qdm_s1/processed`, then **`check_release_universe --treatments qdm_imd,qdm_era5,drop_only`** (routine treatments only).
6. **Routine bundle,** with `IRT_PROCESSED_ROOT` and `IRT_PROCESSED_OPTIMISED_ROOT` pointing at C: staging:
   - `build_processed_optimised --metric <routine> --overwrite --skip-geometry --skip-context`;
   - then `build_state_values --metric … --strict`.
7. **Route B:**
   - `publish_route_b_outdoor.py --models <16> --processed-root C:/… --run`;
   - `build_processed_optimised --metric <5 route-b slugs> …`;
   - `build_state_values --metric <5 route-b slugs> --strict`.
8. **Shade:**
   - **Prerequisite:** the user signs off closing the `shade-cp-20261011` window (RUNBOOK step 14).
   - `publish_carbonplan_shade.py --models <16> --processed-root C:/… --run`;
   - `build_processed_optimised --shade-release` (all four shade slugs);
   - `build_state_values --metric <4 shade slugs> --strict`.
9. **Universe check:** `check_release_universe --treatments all`.
10. **Gates:**
    - the strict scoped `audit_processed_optimised_parity`;
    - `parity_verify.py`;
    - a comparison of values against live, on canonical keys;
    - the coverage, repair, seam and threshold-flip reports.
11. **Pytest (code-validation evidence for the release commit):**
    - First the targeted suites and every new test.
    - Then the full `python -m pytest -q -p no:cacheprovider`. Known failures are matched against `tests_baseline.json` by **exact node ID plus failure signature** (exception type and first line).
    - Fail on any new failure or changed signature. Report any baseline failure that now passes.
    - Never run during long computes.
12. **Pre-release recovery baseline on live (rev 6).** This is recorded **before any change to a live data or disclosure target**, in `pre_release_audit_baseline.json`:
    - **Data and disclosure hashes:** the live data-target inventory and the two disclosure files. These are the targets restore must reproduce exactly.
    - **Pinned checker:** `checker_commit` = the live checkout's HEAD. The audits run from a **read-only git worktree at that commit** (`irt_data/_release_qdm_v1/baseline_checker/`), which is kept until the release is signed off. `checker_files_sha256` covers `audit_processed_optimised_parity.py`, `parity_verify.py` and the modules they import.
    - **Normalized findings:** the strict scoped audit and `parity_verify.py` on live, normalized to (check id, target, canonical key, finding code). Timestamps, absolute paths, durations and ordering are stripped. The findings are stored as a sorted set together with its hash.
    - **Runtime smoke on live:** the dashboard is launched headless on live data, and the pages and checks are recorded (the same list is used after restore).
    - The live repository's pytest result is recorded **as information only**. It is not a recovery criterion (§6.5).
13. **Disclosure staging (rev 6: moved here so the order can execute).** In the isolated worktree on `release/qdm_v1-disclosure` (§6.1): edit, regenerate, and copy both artifacts into `irt_data/_release_qdm_v1/disclosure/`. Record their hashes.
14. **Manual dashboard check** on staging, using the release-branch worktree with the **staged `read_the_docs.html` from step 13** in place.
    - **Prerequisite:** the step 13 hashes exist, and the served HTML hashes to them.
    - Record a check log listing the pages visited, the hash of the HTML that was served, and the staged data roots. This shows the final disclosure was actually exercised.
15. **Seal the corrected root (rev 6).** Under `catalog.lock`, with no live builder leases:
    - re-resolve `CURRENT` and require it to equal the generation pinned at step 3;
    - re-check `catalog_file_sha256`, re-hash every catalog file, and recompute `catalog_semantic_hash` and `release_identity`; both must equal the step 3 values;
    - write `SEALED.json`, then release `catalog.lock`.
16. **Approved inventory** (§6.2). Its prerequisites are steps 9–15 complete and `SEALED.json` present.

---

## 6. Disclosure and promotion

### 6.1 Disclosure lifecycle

- **Where it is prepared:** in an **isolated worktree** on branch `release/qdm_v1-disclosure` (§5 step 13). The live checkout is not touched.
  - Edit `docs/technical_guidance_note.md`.
  - Regenerate it with `tools/docs/build_technical_note_html.py`.
  - Copy both runtime artifacts (the `.md` and `india_resilience_tool/app/assets/read_the_docs.html`) into `irt_data/_release_qdm_v1/disclosure/`.
- **How it ships:** the promoter installs these two files into the live checkout as ordinary targets, together with the data.
- **Restore** puts the **exact previous files back from the backup**.
- **A change to the disclosure only** (rewording after review) repeats §5 steps 13, 14 and 16. The sealed root and the data staging are untouched.
- **Git:** merging the disclosure branch, or later reverting it, is a **separate, explicitly authorized repository action**. Data recovery never depends on a git operation. Until the merge, the live working tree shows the two files as modified. That is expected and documented.

### 6.2 Freeze

`approved_inventory.json` is written at §5 step 16, **after data staging, disclosure staging, the dashboard check and the seal**. It contains:
- sha256 for every staged file, data and disclosure;
- the normalized target list, giving each target its **kind** and F (§6.3), and flagging `unchanged` targets. It includes `active_release.json` (replacement, §1.13), `freeze_qdm_v1.json` (deletion) and the two regenerated metadata files. The promotion receipt is **not** listed (R6-1);
- the release identity, `catalog_semantic_hash` and the hash of `SEALED.json`;
- the release-matrix hash;
- the disclosure branch commit;
- **the code to execute:**
  - the `release/qdm_v1` commit SHA;
  - the sha256 of every file under `tools/pipeline/`, `tools/optimized/` and `india_resilience_tool/` that the release touches or runs;
- **an environment fingerprint:** the Python version, plus `conda list --export` hashed together with the versions of the key packages (xarray, numpy, pandas, h5netcdf, pyarrow, streamlit);
- **the expected pre-release live versions:** the sha256 of the live `technical_guidance_note.md` and `read_the_docs.html`, and the hash of the live data-target inventory. The verified-abort test in §1.8 uses these;
- **dependency fingerprints:** the targets of the geometry and context junctions;
- **reference hashes:** the dashboard check log (§5 step 14) and `pre_release_audit_baseline.json`.

The user's go names the hash of this file.

### 6.3 Targets

Every target has a **kind** (R6-2). Each target has a backed-up content **B** (or "absent", when `existed_before` is false) and a desired final content **F**, which depends on its kind:

| Kind | Targets | F (desired final) | How promotion reaches F |
|---|---|---|---|
| **replacement** | each `processed/{slug}` and `processed_optimised/metrics/{slug}` directory (state values sit inside and are not listed separately); the two disclosure files; `active_release.json` | the staged content S from the inventory | phase 2 swap |
| **deletion** | `freeze_qdm_v1.json` | absent | phase 4: rename live → `.replaced`, delete in cleanup |
| **regenerated metadata** | `bundle_manifest.json`, `parity_report.json` | whatever phase 3 regenerates (not known in advance) | phase 3, run by authorized children |

- All three kinds are backed up in phase 1, with `existed_before`.
- An assertion checks that no target is an ancestor of another.
- **B = F is legal.** A replacement target whose staged content is byte-identical to live is recorded in the inventory as `unchanged`. Promotion skips its swap. Recovery treats it as both untouched and promoted (§6.5).

### 6.4 Promotion (`tools/pipeline/promote_qdm_release.py`, committed)

There is **no progress record that recovery reads.** The promoter may append to `promotion_log.jsonl` for people to read. That file is diagnostic only: recovery never reads it, a missing or corrupt log changes nothing, and a test proves recovery works with the log deleted.

**Phase 0: preconditions** (no mutation):
- The inventory hash matches.
- The staged files re-hash to the inventory; any drift means refuse.
- `SEALED.json` matches the inventory.
- Free space covers backup + incoming + replaced at peak.
- The dashboard has been stopped and its port is not listening.
- Exclusive release ownership has been acquired (§1.8).
- **The approved code is deployed:** the live worktree HEAD equals the approved commit, the relevant file hashes match, and the working tree is clean for those paths.
- **The environment fingerprint matches.**
- **Live has not drifted since approval:** the live disclosure files match the **expected pre-release** hashes, so an unrelated edit to them means refuse. The live data-target inventory and the geometry/context fingerprints also match.
- **The dashboard check log** references the same disclosure and data hashes as the inventory.

**Phase 1: backup** to `irt_data/_backup_qdm_v1_<release>_<UTC>_<token>/`. The exclusive token is in the path, so recovery can find the backup **without a binding record**.
- The backup copies every target and records `existed_before` and per-file sha256.
- The backup manifest is written **once, last**, then made read-only. **Its existence marks the end of phase 1.** If it is absent, no live mutation has happened.
- The backup is verified against the manifest before phase 2.
- The manifest hash is added to `exclusive.json` with `replace_owned_record` (authority: the record itself). This is a convenience: recovery recomputes it from the token-named path and does not rely on it.

**Phase 2: swap**, for each **replacement** target that is not `unchanged`:
1. Copy it to `<target>.qdm_v1.incoming` and verify against the inventory.
2. If the target exists, rename it to `<target>.qdm_v1.replaced`.
3. Rename `.incoming` to live.
4. Verify that it is **exact**: no missing, extra or differing files.

Deletion and regenerated-metadata targets never use this sequence.

**Phase 3: metadata,** run as authorized children with declared destinations (§1.12):
- `build_processed_optimised --manifest-only` → `bundle_manifest.json`;
- the strict scoped audit → `parity_report.json`;
- `parity_verify.py` (read-only).

**Phase 4: finalize** (only after every audit passes), in this order:
1. **Deletion targets:** rename `freeze_qdm_v1.json` → `freeze_qdm_v1.json.qdm_v1.replaced`. It was backed up in phase 1.
2. **Receipt (R6-1):** write `irt_data/_release_qdm_v1/promotion_receipt.json`. It is operational, not an inventory target, and holds `approved_inventory_hash`, the backup manifest hash, the release identity, the exclusive token chain and the audit result hashes.
3. **Cleanup:** delete every `.replaced` (one target at a time; a partial deletion is a recognized state, §6.5).
4. Release ownership.
5. Restart Streamlit.

### 6.5 Recovery

**Every recovery decision comes from the files on disk**: live, `.incoming`, `.replaced`, the backup tree and its manifest (B), and the approved inventory (S). Nothing else is consulted.

**Sibling names** (all carry the `qdm_v1` release tag; anything else next to a target is unrecognized):
- `.incoming`: the staged copy being installed (promotion phase 2).
- `.replaced`: the previous live content, moved aside (phase 2, or phase 4 for deletion targets).
- `.restoring`: a copy of B being installed by restore.
- `.discard`: live content moved aside by restore, waiting to be deleted.

"= B" and "= F" mean an exact tree or file match. "partial" means present but matching neither. When B = F (an `unchanged` target, §6.3), a row that matches either B or F applies.

**Per-target state derivation: replacement targets**

| live | siblings | State | Counts as fully promoted? | Restore action |
|---|---|---|---|---|
| = B (or absent, with `existed_before` false) | none | **untouched** | only if B = F | none |
| = B / absent as above | `.incoming` (any content) | copy started | no | delete `.incoming` |
| absent | `.incoming` (any), `.replaced` = B | mid-swap | no | rename `.replaced` → live, delete `.incoming` |
| absent | `.incoming` = F, no `.replaced`, `existed_before` false | mid-swap (new target) | no | delete `.incoming` |
| = F | `.replaced` = B, or none | **promoted** | **yes** | restore B (below) |
| = F | `.replaced` partial (cleanup interrupted) | **promoted, cleaning** | **yes** | delete `.replaced`, then restore B from the backup |
| any | `.restoring` (any content) | restore copy started | no | delete `.restoring`, then restart the restore of this target |
| absent | `.restoring` = B, `.discard` (any) | restore mid-swap | no | rename `.restoring` → live, delete `.discard` |
| = B | `.discard` (any) | restore swapped | no | delete `.discard` |
| anything else | — | **unrecognized** | — | refuse automatic mutation |

**Deletion targets** (`freeze_qdm_v1.json`; F = absent):

| live | siblings | State | Counts as fully promoted? | Restore action |
|---|---|---|---|---|
| = B | none | untouched (deletion still pending) | **yes**: finalize performs it | none |
| absent | `.replaced` = B | **deleted, cleaning** | yes | rename `.replaced` → live |
| absent | none | **deleted** | yes | restore B from the backup |
| `.restoring` / `.discard` rows | — | as for replacement targets | no | as for replacement targets |
| anything else | — | unrecognized | — | refuse |

**Regenerated-metadata targets** (`bundle_manifest.json`, `parity_report.json`): F is not known in advance, so they never decide whether the promotion is complete. Finalize regenerates them. Restore brings them to B, using the restore mechanism below. A `.restoring` or `.discard` sibling is recognized exactly as for replacement targets. Any other sibling is unrecognized.

**Fully promoted** means that every replacement and deletion target is in a row marked "yes", and the backup manifest verifies. Cleanup variants and B = F both qualify.

**The restore mechanism (for every kind, R6-2).** To bring a target to B:
1. Copy B from the backup (or from a `.replaced` that verifies as B) to `<target>.qdm_v1.restoring`, then verify it against the backup manifest.
2. **For a file:** `os.replace(.restoring, live)`, which is atomic on the same volume.
3. **For a directory:** if live exists, rename it to `.discard`; rename `.restoring` to live; delete `.discard`.
4. If B is "absent" (`existed_before` false): rename live to `.discard`, then delete it.

Each step leaves a state that the tables above recognize. An interrupted restore is therefore never "unrecognized": re-running `--restore` re-derives each target's state and continues.

**`--restore`** (always allowed when the backup manifest verifies and no target is unrecognized):
- verifies the backup manifest hash and the file hashes **before** using them;
- applies the restore action for every target, of every kind, which also removes files the release added and deletes targets whose `existed_before` is false;
- is idempotent and can be resumed, as above;
- holds exclusive ownership throughout and keeps the dashboard down until restore acceptance passes.

**`--finalize`** (user ruling: the only forward action). It is allowed only when the promotion is **fully promoted** (above). It re-runs phase 3, which is deterministic and idempotent, then phase 4 from its first incomplete step: a deletion that is still pending is performed, the receipt is rewritten, and leftover `.replaced` siblings are deleted. If any audit fails, it stops, and the operator runs `--restore`.

**Verified abort.** If there is no backup manifest and every target is untouched (checked against the expected pre-release inventory), delete the partial backup directory and release ownership (§1.8).

**Restore acceptance (rev 6). All of the following must hold:**
1. **Exact hashes:** restored data and disclosure files must match the pre-release baseline (`pre_release_audit_baseline.json`) and the verified backup. Policy files (`freeze_qdm_v1.json`, `active_release.json`) must match the verified backup, including `existed_before`; they may not be recorded in the earlier baseline. This is the proof of restoration.
2. **Pinned-checker audits:** the strict scoped audit and `parity_verify.py` are re-run from the **baseline checker worktree** at `checker_commit`, with `checker_files_sha256` re-verified, on the restored data. Findings are normalized as in §5 step 12. **Pass rule:** no finding outside the baseline set. Baseline findings that no longer reproduce are reported as *resolved* and do not fail the restore.
3. **Runtime smoke:** the dashboard is launched headless on the restored data **with the runtime that will actually serve it**: the current checkout, or the prior commit if the operator has already rolled the code back. It must pass the same page list as the baseline smoke.
4. **Pytest is not a restore criterion.** The repository's tests validate code, not restored data, and the commit under test may differ from the baseline. Results are reported as evidence only.

**Failure-injection tests** on temporary directories:
- every crash point listed in §1.8;
- a failed backup (verified abort);
- an interrupted restore that is then resumed;
- an originally absent target;
- an unexplained leftover (refuse);
- drift between the inventory and staging;
- a writer trying to start mid-promotion;
- recovery with `promotion_log.jsonl` deleted or corrupted gives the same result;
- `--finalize` is refused when even one target is not fully promoted;
- restore acceptance passes when a baseline finding has been resolved, and fails on a new finding;
- *(R6-2)* **interruptions during restore itself:** while `.restoring` is being copied, after it is verified, after live → `.discard`, after `.restoring` → live, and during deletion of `.discard`. This covers file, directory, deletion and metadata targets, and each case resumes to exact B;
- *(R6-2)* **interruptions during cleanup:** a partly deleted `.replaced`, and a mix of promoted and promoted-cleaning targets. Both still count as fully promoted, and both `--finalize` and `--restore` succeed;
- *(R6-2)* a promotion interrupted with the freeze-file deletion pending, and one interrupted after it, each finalize and each restore;
- *(R6-2)* an `unchanged` target (B = F) is classified as both untouched and promoted, and is never swapped;
- *(R6-1)* the receipt is never treated as a target. Deleting it changes neither recovery nor the inventory hash.

---

## 7. Tests (required: scientific compute and data contracts)

- **QDM core:**
  - an identity fit leaves the data unchanged;
  - an additive delta is preserved;
  - fewer than 25 samples gives a NaN table;
  - **tail values:** a target value above the 0.995 quantile keeps its full additive residual, so the corrected value equals `ref_q(0.995) + (x − hist_q(0.995))` and is **not** clipped to `ref_q(0.995)`. The same holds at the low end;
  - day of year is correct for 29 Feb and for 360-day 29/30 Feb;
  - partially missing data keeps its exact NaN pattern. This applies to the **core function only**; the production support assertion rejects such land inputs.
- **Validity:**
  - an unexpectedly all-NaN land slice fails;
  - an all-NaN ocean slice passes;
  - a finite target whose corrected value is NaN fails;
  - a valid year with zero threshold days stays 0;
  - *(rev 6)* the pilot support rule accepts exactly the pilot complement as NaN and rejects it under `corrected_release`;
  - *(rev 6)* box fits read every land cell even when the output support is a subset.
- **Units and Stull:**
  - wrong units are rejected;
  - legacy parity holds on arrays read as percent;
  - the low-humidity explicit formula is correct;
  - results do not depend on chunk size.
- **Serialization:**
  - packed inputs are rejected;
  - conflicting encoding is normalized;
  - after reopening, the encoding is correct, passthrough cells are bitwise identical, and other values are within tolerance;
  - the threshold-flip counter works;
  - the float64-vs-float32 reducer comparison includes recomputed percentile thresholds and spells, at district and block level;
  - *(rev 6)* every qdm matrix slug maps to a family in the §2.2 tolerance table, and the matrix builder refuses one that does not.
- **Identity chain** (§1.1): content identity; an acyclic chain; independence from host and path; *(rev 6)* the semantic hash ignores mtime and size, and copying between roots with changed mtimes keeps the identities identical.
- **Policy table (rev 6):**
  - every cell of the §1.2 table is a test case, run through `check_policy`;
  - *(R6-4)* a `raw` run with any of `IRT_CORRECTED_INPUT_ROOT`, `IRT_CORRECTION_RELEASE_ID` or `IRT_CATALOG_GENERATION` set is refused; every command in `STAGING_PLAN.json` carries a complete environment matching its treatment row in §5;
  - *(R6-3)* release output with `finite(out) != finite(raw)` fails; validation output passes only with `finite(out) == finite(raw) & pilot_support`; the raw-support assertion fires on a bad raw input in both modes;
  - validation mode reads raw and reference data read-only and refuses any non-pilot write or non-pilot catalog;
  - release mode, the universe check, the inventory, the seal and promotion each reject pilot-stamped artifacts;
  - validation mode and release mode call the same resolver, provider and catalog-builder functions (asserted by identity).
- **Freeze and active release (rev 6):**
  - during a live freeze, a matrix-slug build into the staging root **succeeds**, and the same build aimed at live is refused;
  - a write through a junction that resolves into live is refused;
  - a non-matrix slug may write its own live destination, but not shared metadata;
  - a promoter child may write only its declared destination;
  - the §1.13 cases.
- **Root ownership:** the catalog builder and the sealer refuse while a builder lease is live; a builder refuses while `catalog.lock` or `SEALED.json` exists; the seal refuses if `CURRENT` has moved from the pinned generation.
- **Common shift and repair:**
  - the V2a1 equalities hold;
  - in mixed-mask boxes, only the unmasked cells move;
  - repair is applied only to corrected cells;
  - all three counts are produced.
- **Gate classification (rev 6):**
  - the precedence table is applied (a mixed-mask box is C, never A);
  - a corrected cell whose reference is invalid raises;
  - evaluability is computed per population, and NOT EVALUABLE is reported and does not block.
- **Pilot footprints (rev 6):**
  - footprint cells equal the production weights' `area_m2 > 0` set;
  - each block footprint is a subset of its district footprint;
  - the pilot universe has exactly the frozen districts and blocks;
  - the deterministic district selection is reproducible.
- **Geography:**
  - exact cell identities;
  - the boundary cases;
  - the island case (temp and twb eligibility are independent);
  - the support assertion;
  - the §1.4 invariants.
- **Catalog:**
  - duplicate keys, missing keys, policy-mismatched groups (pilot in release, release or mixed in pilot), the wrong release, outside paths and unexpected group contents are all rejected;
  - a generation without a manifest is rejected;
  - the generation is pinned;
  - an mtime or size mismatch when a worker opens a file is a hard error.
- **Roles and identity:**
  - the three invalidation tests in §1.1;
  - aridity's mixed sources resolve identically in the planner, the signatures, the baseline and the worker;
  - no Stull fallback in corrected modes;
  - the preflight exit codes.
- **Policy and universe:**
  - the excluded models are dropped where their temperature data matters and kept for pr;
  - a stale CMCC folder is ignored;
  - `validate_roster` rejects excluded models;
  - a missing frozen-roster model blocks;
  - the universe check catches a missing unit, a duplicate, an unexpected model and a missing per-model artifact;
  - `n_models` equals the number of finite contributors.
- **Locks and recovery:**
  - every row of §1.9;
  - every lock and crash-point test in §1.8;
  - every failure injection in §6.5.

---

## 8. CHG sequence (IDs allocated at apply time)

**Rules for every CHG:**
- Each one ships its own README, MANIFEST, `tools/README.md` and `docs/command_catalog.md` updates.
- **Steps 2–9 are committed on `release/qdm_v1` in an isolated worktree, not on the live checkout (§1.12).**

**Steps:**
1. **Contracts spec.** Commit this document as `docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md` on the live branch. It is documentation only and changes no behaviour. It includes the frozen V2b, V2c, population, precedence and tolerance tables. The user reviews it and freezes it.
2. **QDM core.** `qdm.py`, the units/Stull/serialization module and tests, then gate V1.
3. **Geography.** Derive the fixed support, then build the geography and eligibility artifacts with the elevation comparison and the §1.4 invariants. Stop on any difference. Then G5.
4. **Model policy.** `model_policy.py`; the release matrix with its frozen roster and metric families (the user reviews the roster); the universe check; enforcement; tests.
5. **Catalog and sources.** Catalog generations with semantic and physical hashes, the identity chain, root ownership, the catalog-backed provider, the `check_policy` table (`raw`, `corrected_release`, `corrected_validation`), the preflight, `resolve_task_sources`, the task source identity, markers, and tests.
6. **Locking.** `release_lock.py`: the two record operations, leases, exclusive ownership, takeover with reclaim, the live-destination freeze, the active-release policy, writer integration, and the crash-point tests.
7. **Builder and pilot.** The builder (groups, recovery table, pilot support) with tests. Then the pilot **in validation mode end to end**, with the strata and the complete district footprints: G3, G4, V2. Report the results to the user, listing every NOT EVALUABLE population.
8. **National build.** The national corrected-tree build. This is a long run.
9. **Promotion tool.** `promote_qdm_release.py` (`--restore`, `--finalize`, `--takeover`, and verified abort), the pinned-checker restore acceptance, and the failure-injection tests.
10. **Data staging.** §5 steps 0–12, under the live-destination freeze.
11. **Disclosure staging and dashboard check.** §5 steps 13–14.
12. **Seal and freeze.** §5 steps 15–16. The user's go names the inventory hash and the operator's code checkout.
13. **Promotion** (§6.4).
14. **Git merges.** Separate authorized actions: merge `release/qdm_v1` and the disclosure branch. Remove the baseline checker worktree after sign-off.

## 9. Remaining risks

- **Threshold counts are conservative.** They are about half the station counts at hot, humid sites. This will be disclosed.
- **The 101 low northern cells** have no station verification.
- **Cell-level extremes** follow their box's daily shift; they are not re-mapped per cell.
- **Composites and the cdf_v1 rulers will be stale.** This is out of scope by user ruling and will be stated in the release notes.
- **Faulty values stay live** until promotion.
- **Promotion needs a dashboard outage.** Its length will be measured during staging. Under the restore-or-finalize ruling, a crash before the audits pass costs a full restore and a second outage.
- *(rev 6)* **NOT EVALUABLE strata can ship.** By user ruling they are reported only. The disclosure lists any stratum that shipped without being evaluated.
- *(rev 6)* **Five pilot footprints** test serialization on five district contexts, not on every district type. The other published districts rely on the per-family tolerance being metric-generic, not on a direct test.
- *(rev 6)* **The release code stays checked out after a restore** until the operator rolls it back. Live writes stay blocked in that interval only because restore reinstates the freeze (§1.13).

---

## Ledger

| Change ID | File(s) | Summary | Status |
|---|---|---|---|
| CHG-0714..0719 | diagnostics, README, data | Station checks, all-model tests, model defect | committed `02bf92c` |
| CHG-0720 | `docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md` | Rollout contracts and plan, **revision 6** with R6-1..R6-4 (supersedes rev 5) | `APPLIED (user-confirmed)`: frozen 2026-10-21 |
