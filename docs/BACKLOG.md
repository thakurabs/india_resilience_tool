# IRT Backlog

## Purpose

This file is the durable backlog for deferred or shelved work in the India Resilience Tool.

Use it for:
- work we know we want to do later
- follow-up tasks that should not be lost between sessions
- larger initiatives that are not the current execution priority

Do not use it for:
- session handoff details
- change-by-change implementation history
- generated-data observations with no reusable action item

Session handoffs stay in chat and, when explicitly confirmed by the user, in `docs/HANDOFF.md`.

## How to Use This File

- Keep entries short and action-oriented.
- Prefer one durable backlog item over many tiny notes.
- Move items between `Now`, `Next`, `Later`, and `Icebox` instead of duplicating them.
- Update the `Done when` line when scope becomes clearer.

Entry fields:
- `ID`
- `Title`
- `Area`
- `Why deferred`
- `Dependency / trigger`
- `Done when`

## Now

### BL-0001 — Close remaining river topology QA issues
- `Area`: river, topology
- `Why deferred`: the river foundation is in place, but a small set of unresolved assignment and self-loop cases still needs closure before the river layer can be treated as fully stable.
- `Dependency / trigger`: continue after the latest `build_river_topology` outputs are regenerated and the debug artifacts are available.
- `Done when`: unresolved river hydro assignments are explained or fixed, remaining self-loops are inspected, and `river_topology_qa.csv` contains only accepted residual issues.

## Next

### BL-0047 — Ask IRT: number-check false flags that hide correct replies
- `Area`: Ask IRT, reply checks
- `Why deferred`: found while measuring CHG-1279..1303 (2026-12-28..30); each case needs its own design and a reviewed replay snapshot change (AE-33). Where a reply fails twice the code-written findings are shown, so users see correct values but lose the written answer.
- `Problems`:
  - "A vs B" comparisons: "Kolkata starts with more 35 °C days (62.1 vs 54.7)" is refused because 54.7 is Visakhapatanam's value and the sentence names Kolkata. Turn 4 of the 2026-12-29 Vizag and Kolkata conversation falls back in every Qwen run (record: `assistant/evaluations/scores/chg1303_place_gaps_and_concern_20261229.md`).
  - Rounded values: "about 80 days" for 82.3 is refused as a new number (prompt rule 1); turn 3 of the same conversation falls back in every Qwen run. Decided (user, 2027-01-02): keep refusing. A whole number that rounds the value already passes ("61 days" for 61.4); rounding to a round ten ("about 60") and bounds ("over 100 days") stay refused.
  - Sea-level reference years: "1995" and "2014" (the reference period IRT's own sea-level note gives) are refused in profile answers; "is Chennai a dangerous place to live because of sea level rise?" falls back in every Qwen run, and the 2026-12-29 Visakhapatnam CLI turn was sent back for it. Ranking results allow the measure cards' numbers; whether profile results do not is to be confirmed.
  - Negated risk wording: a Hindi decline saying IRT gives "no overall risk score" was flagged by the risk check and the turn ended "Sorry" (persona run 8, PD-10 turn 1, 3 of 3).
- `Dependency / trigger`: none; start with the sea-level years (a fact fix), then decide on rounding.
- `Done when`: each recorded case passes, with a regression test naming it; the guardrail replay changes only where intended and is reviewed; no invented or misattributed number passes that failed before.

### BL-0048 — Ask IRT: place-name lookup gaps
- `Area`: Ask IRT, place resolution
- `Why deferred`: CHG-1286 added reviewed city aliases and code-written place options; these gaps were found alongside and not built.
- `Problems`:
  - A level word in the searched name finds nothing: "Visakhapatnam district" (the model's spelling; IRT writes Visakhapatanam) gives options saying "no published district or block has this name". Strip "district", "block", "taluka" or "tehsil" before matching and offer the spelling matches of the rest.
  - The spelling matcher (similarity 0.85 or more, names of five letters or more) misses near misses (Mumbay 0.83, Dehli 0.80, Jaipore 0.77, Gurugaon 0.75) and multi-word names (Bengalooru against Bengaluru Urban, 0.64), and never matches names under five letters. Matches are only offered, never used, so a lower cutoff (about 0.75) and scoring each word of a multi-word name are candidates; dry-run them on recorded names first.
  - The 15-question unseen check of CHG-1286 (nicknames, old names, misspellings, both models), parked by the user on 2026-12-29.
- `Dependency / trigger`: when place handling is next changed, or before a wider release of the CLI.
- `Done when`: the recorded cases resolve to options that include the right place, no wrong place is offered for the alias list's traps (Kochi, Baroda, Khurda), and the unseen check is run and recorded on Qwen and inkling.

### BL-0049 — Ask IRT: wording faults that no check catches
- `Area`: Ask IRT, reply quality
- `Why deferred`: dry runs on 718 recorded replies (2026-12-29) showed code checks for these would flag mostly correct replies (ratio words 19 of 23 wrongly; "today" 12 of 13); each needs a measured prompt or tool change instead.
- `Problems`:
  - Ratio words: "roughly double" for 54.7 → 93.1 (1.7 times). The trend tool already gives "times 1990-2010"; candidate: ask the model to quote that value, dry-run first.
  - "Today" for 1990-2010 values ("Kolkata is already a touch hotter than Visakhapatanam today"); those values are the models' simulation of that period.
  - Silent narrowing: after a three-measure comparison, "show me trends for the two" gave one measure without saying the others were left out.
  - Rankings written out of order in prose (persona run 9, r9c PD-11: Purnia 60.8 listed below Katihar 58.7 and Supaul 58.2).
  - The standard choices stated twice (an italic line in the reply, plus the "Based on" lines and notes).
- `Not an issue`: Ask IRT expressing concern ("Yes, there's a real reason to be concerned") is kept by user decision (2026-12-29).
- `Dependency / trigger`: after BL-0047; measure each change on both models with at least three runs (Qwen moves failures between conversations when the prompt changes).
- `Done when`: each fault has a measured fix or a recorded decision to leave it.

### BL-0050 — Ask IRT: capability and infrastructure gaps
- `Area`: Ask IRT, tools, evaluation infrastructure
- `Why deferred`: found in persona runs 8 and 9 and the CHG-1303 measurement; not needed for the fixes made then.
- `Problems`:
  - No ranking of a user-defined set of districts (persona PD-11, seven Kosi-belt districts): `rank_places` refuses districts as areas and `compare_places` takes 2 to 5 places, so the reply splits the set or ends "Sorry".
  - `headline_gaps` (CHG-1303) comes with comparisons only and covers the nine headline measures; the shortened history keeps gap notes but drops the field.
  - inkling-2-mini as the assistant: Ollama HTTP 500 errors on its tool calls end 5 to 7 of 48 turns per measured set in "Sorry" (known since CHG-1252), so inkling comparisons are noisy.
- `Dependency / trigger`: the set ranking when a persona or user needs it again; the Ollama errors before relying on inkling results.
- `Done when`: a user-defined set can be ranked on one measure with the same disclosures as other rankings; the gap limits are fixed or accepted in writing; inkling's tool-call errors are fixed upstream or worked around.

### BL-0043 — Give the ReEWS forecast its own address (reews.resilience.org.in) through an ArcGIS Hub site
- `Area`: early warning, ArcGIS Online, publishing
- `Why deferred`: raised 2026-11-30; needs a licence check, a DNS change by whoever runs resilience.org.in, and a decision on what is public. Today the forecast is reached only by long ArcGIS links: public Dashboard `eb8a4137b763492a92dfb15b9dda17e7`, private archive Dashboard `5a6d655c9fb44a45bda03b86d98b4c0c` (org `resilienceaction.maps.arcgis.com`).
- `Dependency / trigger`: (1) confirm the org's Hub licence allows a custom domain (Hub Basic vs Premium was not confirmed from Esri's docs); (2) decide whether the archive Dashboard is shared publicly (still private, awaiting review) and whether the Survey of India villages layer may appear on a public site (user kept it, "internal use only"); (3) the DNS admin adds a CNAME record `reews` → `hub.arcgis.com` (Esri accepts only CNAME, not A records, and no proxy; Hub issues and renews the HTTPS certificate itself, own certificates are not allowed). Docs: https://doc.arcgis.com/en/hub/sites/custom-domain.htm, https://doc.arcgis.com/en/hub/sites/domain-faqs.htm.
- `Done when`: a Hub site (one page: the public Dashboard embedded, a short "how to read" text matching the email notes, links to the archive if shared and to the feedback address info@resilience.org.in) is live at https://reews.resilience.org.in with a valid certificate; the address works on a phone; the bulletin footer's "forecast dashboard" link (`bulletin_html.DASHBOARD_URL`) points to it.

### BL-0041 — Check the ReEWS sky icons against airport cloud reports
- `Area`: early warning, bulletin, verification
- `Why deferred`: the clear / partly cloudy / cloudy icons (CHG-1035, ECMWF daytime total cloud cover, cut-offs 30 % and 70 %) went live on 2026-11-28; a fair check needs two to four weeks of forecasts.
- `Dependency / trigger`: about 2026-12-12, once the nightly forecast tables carry `tcc` for 14+ days; METARs for the paired airports (Chennai for Gummidipoondi, Hyderabad for Dundigal, Jodhpur or Barmer for Balotra, Dibrugarh for Assam, plus Delhi).
- `Done when`: day-1 sky class is compared with the METAR daytime cloud class (0-2 oktas clear, 3-5 partly cloudy, 6-8 cloudy) per site and day; exact agreement and clear-vs-overcast misses are reported to the user; the 30 % / 70 % cut-offs are confirmed or changed (target: at least 70 % exact, under 5 % clear-vs-overcast).

### BL-0031 — Make bias-corrected (QDM) inputs part of the routine pipeline
- `Area`: compute pipeline, data contracts, wet-bulb metrics
- `Why deferred`: the corrected `twb_*` release (`qdm_v1`) was published by hand on 2026-10-27 so it could be reviewed quickly. Its corrected-input machinery (input policy, catalog, preflight, QDM builder) lives only on `release/qdm_v1`. Meanwhile `processed/twb_*` stays uncorrected, so any routine rebuild of `twb_*` silently reverts the published values (README.md "Wet-bulb (twb) metrics").
- `Dependency / trigger`: the user's review of the corrected `twb_*` in Streamlit and the vendor-push decision; merge `release/qdm_v1` into the main line.
- `Done when`: the input policy is declared per metric (for example in the metric registry), so a plain `prepare_dashboard` run computes `twb_*` from the corrected release without manual environment variables; live `processed/twb_*` is regenerated in corrected mode, so `processed` and `processed_optimised` agree; a routine full refresh reproduces the published values (parity against the hand-published bundle); and the README/MANIFEST/`tools/CLAUDE.md` warnings are removed. Until then, consider an interim code guard so routine builds refuse `twb_*`, like the shade-slug guard in `build_processed_optimised`.

### BL-0040 — Bias-correct every NEX variable against observations, including rainfall and the daily series
- `Area`: compute pipeline, scientific method, Ask IRT daily series
- `Why deferred`: users judge projections against their lived experience, so historical model runs should match observed climate. The qdm_v1 programme (`docs/diagnostics/qdm_applicability/ROLLOUT_CONTRACTS.md`, CHG-0720) covers wet-bulb (published 2026-10-27) and 22 tasmax/tasmin metrics (paused at §8 step 7 on `release/qdm_v1`). Rainfall stays raw: NEX underestimates heavy-rain extremes by about 40 % and overestimates the longest dry spell by about 22 days against IMD, and QDM with the 31-day temperature window made Rx5day, R99p and R95p variability worse (`qdm_applicability/README.md` §5). Ask IRT's daily pilot series are raw NEX for every variable (user request, 2026-11-28).
- `Dependency / trigger`: after qdm_v1 completes and BL-0031 makes corrected inputs routine; before national daily series (BL-0038) are published.
- `Done when`: a rainfall correction design (wider or seasonal grouping, holdout-tested against IMD as in §5, judged on extremes, dry spells and the change signal) is accepted or rejected with evidence; each NEX variable has a recorded policy (corrected against a named reference, or left raw with the reason); the daily series Ask IRT reads use the same corrected inputs as the published metrics, so a daily-derived count matches its published counterpart; and answers state which inputs were corrected.

### BL-0032 — Fix the aridity index over atolls (Lakshadweep blanked by hand)
- `Area`: compute pipeline, aridity metric, data contracts
- `Why deferred`: Lakshadweep's P/PET came out at 1.8-237 per block (district 54 in 1990-2010), against 1-2 for wet mainland districts. Likely cause, not verified: Hargreaves-Samani PET scales with the daily temperature range, which is near zero over ocean-dominated atoll cells. On 2026-11-04 the values were blanked by hand in `processed_optimised` and the vendor copy (CHG-0793); originals in `irt_data/_backup_aridity_lakshadweep_20261104/`. `processed/aridity_index_p_over_pet/Lakshadweep` is still unblanked, so any aridity rebuild or republish brings the bad values back.
- `Dependency / trigger`: before any aridity rebuild or republish, or the next vendor data delivery that includes aridity.
- `Done when`: the cause is confirmed (PET and diurnal range per Lakshadweep cell), and the compute either produces physically plausible values for island cells or masks them in code; Andaman & Nicobar (3.6-3.9) is checked with the same test; a routine rebuild reproduces the published state without a hand edit.

### BL-0028 — Reconcile Read the Docs coverage (review Finding 2)
- `Area`: documentation, thematic bundles
- `Why deferred`: resolve Finding 1 (thematic scoring methodology) first.
- `Dependency / trigger`: resume after the Finding 1 guidance text and figures are approved and reconciled; include standalone HTML in the review.
- `Done when`: Section 8.1 matches the supported historical/future/static outputs, includes static Water Risk alongside Riverine Flood, and states Water Risk's district-only scope; claims that all bundles support both administrative levels are corrected. Verify against current configuration and published slice contracts.

### BL-0029 — Verify and correct narrow-screen documentation navigation (review Finding 3)
- `Area`: Read the Docs HTML, responsive navigation
- `Why deferred`: resolve Finding 1 first; the scrolling-container mismatch remains a suspected browser behavior, not a confirmed reproduction.
- `Dependency / trigger`: resume after Finding 1; test standalone HTML below and above the 760px breakpoint.
- `Done when`: browser checks confirm subsection links, citation jumps, search-result navigation, and Back to top use the actual scrolling container at each width. Correct the mismatch if reproduced: narrow-screen CSS scrolls `.doc-shell` while JavaScript currently targets `.content-scroll`.

### BL-0004 — Build the weighted admin ↔ hydro translation engine
- `Area`: crosswalk, analytics
- `Why deferred`: current crosswalks are intentionally read-optimized and explanatory, not analytical transfer engines.
- `Dependency / trigger`: start after current river QA closure and once the desired weighting/aggregation semantics are agreed.
- `Done when`: the platform can translate values across admin and hydro geographies with explicit weighting rules and provenance.

### BL-0006 — Build the river-network/reach translation layer
- `Area`: river, crosswalk
- `Why deferred`: the current river work is hydro-facing and topology-ready, but not yet connected to admin/hydro crosswalk semantics.
- `Dependency / trigger`: start after river topology QA closure and once the desired river/admin translation semantics are defined.
- `Done when`: the platform can relate reaches to admin and hydro polygons in a reusable, audited way.

## Proposal Bundles Backlog

### BL-0013 — Recalibrate threshold-heavy proposal bundles to avoid spatial saturation
- `Area`: proposal bundles, methodology
- `Why deferred`: several sector-wise proposal bundles currently collapse to one or two composite values across Telangana district and block units, especially in later future periods, because too many rules are binary `0/100` thresholds that saturate statewide.
- `Dependency / trigger`: start after the team confirms whether sector-wise bundles should remain threshold-led, move to continuous severity scoring, or adopt mixed threshold-plus-continuous rules.
- `Done when`: `Agricultural Risk`, `Health Risk`, `Industrial Risk`, `Infrastructure Risk`, and `Life & Livelihood Loss Risk` all retain meaningful spatial differentiation for representative district and block slices without silently changing intended semantics.

### BL-0014 — Expose proposal bundle constituent metrics and rule diagnostics in Deep Dive
- `Area`: proposal bundles, UI, transparency
- `Why deferred`: Deep Dive currently exposes only the persisted composite slug for sector-wise domains, so users cannot inspect the constituent metrics, rule logic, or rule-level scores that produced the bundle outcome.
- `Dependency / trigger`: start after the preferred UX is chosen for sector-wise drill-down, such as exposing constituent metrics in the ribbon, adding a dedicated `Bundle drivers` panel in Deep Dive, or supporting both patterns together.
- `Done when`: Deep Dive allows users to inspect the constituent metrics and rule diagnostics for each sector-wise bundle, including rule labels, source metric names, raw values, thresholds or baseline logic, and per-rule scores for the selected geography.

### BL-0015 — Add proposal-bundle saturation diagnostics in runtime and QA workflows
- `Area`: proposal bundles, QA, diagnostics, UI
- `Why deferred`: the current runtime can render flat proposal-bundle maps without clearly telling operators or users that the bundle has collapsed to very low variance because of saturated rule outcomes.
- `Dependency / trigger`: start after the team agrees on what counts as unacceptable bundle flatness, such as fully constant slices or slices with two-or-fewer distinct composite values.
- `Done when`: the dashboard and supporting QA workflows can flag low-variance proposal-bundle outputs, distinguish methodological saturation from data or rendering bugs, and surface an operator-friendly warning or report.

### BL-0016 — Make proposal-bundle baseline semantics explicit and auditable
- `Area`: proposal bundles, methodology, data-contract
- `Why deferred`: change-vs-baseline proposal rules currently rely on fallback baseline-column discovery, which works operationally but makes the intended historical comparison period less explicit than it should be.
- `Dependency / trigger`: start after the desired historical baseline window is agreed for proposal-bundle change rules and reconciled against the currently persisted source-master periods.
- `Done when`: proposal-bundle config explicitly declares the intended baseline semantics, source masters are aligned or transformed to that contract, and change-rule behavior is documented and test-covered.

### BL-0017 — Add regression tests for proposal-bundle rule diversity and Deep Dive driver exposure
- `Area`: proposal bundles, tests
- `Why deferred`: the current test suite validates builder mechanics and output presence, but it does not yet protect against bundles becoming uniformly flat across all units or against Deep Dive hiding constituent metrics and driver context unintentionally.
- `Dependency / trigger`: start after the methodology and UI direction are settled for threshold-heavy bundles and sector-wise driver inspection.
- `Done when`: tests cover representative proposal-bundle outputs for district and block levels, detect unintended saturation patterns, validate baseline-rule behavior, and verify the intended Deep Dive exposure of constituent metrics and bundle-driver diagnostics.

### BL-0018 — Define partial-coverage policy for sector-wise proposal bundles
- `Area`: proposal bundles, UI, data availability
- `Why deferred`: sector-wise proposal bundles can appear valid in the dashboard even when only a subset of states currently has persisted proposal-bundle masters, which can make nationwide views look broken or misleading.
- `Dependency / trigger`: start after the team decides whether partial state coverage should remain visible, be hidden, or be shown only with explicit coverage messaging.
- `Done when`: the dashboard has a clear and tested policy for sector-wise proposal bundles with incomplete state coverage, including visibility rules and user-facing messaging for `State=All` views.

### BL-0020 — Geography-zone-specific impact bands for lens scoring
- `Area`: proposal bundles, methodology, geospatial
- `Why deferred`: the lens impact bands (danger thresholds) are currently plains/national defaults, but institutional danger standards are physiography-specific (e.g. IMD heatwave trigger 40 / 37 / 30 deg C for plains / coastal / hilly). Refining bands per zone needs a per-geography zone label, and no single ready-made all-India district -> {plains/coastal/hilly} classification matching IMD's taxonomy exists off-the-shelf. Deferred to avoid stitching one mid-task; plains default is correct for the Telangana pilot anyway.
- `Dependency / trigger`: start after the sectoral lens dossiers are complete and the team picks a zone source.
- `Candidate zone sources` (evaluate later):
  - ICAR / Planning-Commission **agro-climatic regions** (15) — promising, official.
  - NBSS&LUP **agro-ecological zones** (20) — promising, finer physiographic basis.
  - **DEM-derived** classification (elevation cutoff for hilly) + standard **coastal-district list** (Census / MoES-NCCR) + plains residual.
- `Done when`: each district/block carries a defensible physiographic-zone label, the impact-band scorer looks up per-zone bands, and the per-metric dossiers record zone-specific bands (external where published, self-derived via the protocol otherwise) with the plains default retained as fallback.

### BL-0030 — Migrate the eight sector bundles to frozen national CDF scoring under a physical-hazard definition
- `Area`: proposal bundles, methodology, composite scoring, data-contract
- `Why deferred`: the governing scientific definition was settled on 2026-09-19 and its consequences were computed, but two consequential decisions remain open (the change lens, and three bundles becoming near-duplicates). Freezing rulers before those are settled would bake the unresolved choices into committed artifacts. Paused deliberately at the decision point, not blocked.
- `Dependency / trigger`: resume when sector work is the active priority. Depends on `BL-0016` (baseline semantics) **only if** the change lens is retained; if the change lens is dropped from the headline, `BL-0016` ceases to block this item. Coordinate with the Drought thematic work: `pr_consecutive_dry_days_lt1mm` is scored by `composite_drought_risk/cdf_v1`, and a `cdf_v2` refit there changes five sector bundles.

#### Decision taken (2026-09-19) — do not re-open without new reasons

**A sector bundle score states physical hazard conditions relevant to that sector**, not exceedance of what that sector is locally built for. The alternative framing (locally-referenced exceedance) was considered and rejected; it remains defensible for a separate supporting presentation but not for the published headline number.

This mirrors the thematic precedent: `is_baseline_referenced` in `config/bundle_weights.py` (CHG-0367b, 18 entries) already excludes locally-referenced metrics from thematic headlines — Heat Risk went from 14 metrics to 9 for exactly this reason. The sector engine had never made the equivalent call.

#### The defect being corrected

Sector bundles run on a different engine from thematic bundles: rule specs in `config/proposal_bundles.py` scored by `compute/proposal_bundles.py`, with **no entries in `LANDING_BUNDLE_WEIGHTS`**. The absolute and change lenses normalize between the p10 and p90 of a cohort rebuilt per `state x level x scenario x period` (`_score_by_reference_distribution`, `compute/proposal_bundles.py:324`). The builder loads masters one state at a time, so the cohort is the state. Consequence: published sector scores are comparable neither across states nor across periods; only the fixed-band impact lens carries absolute meaning. All eight sector composites are already published in `processed_optimised/metrics/`, so this is live vendor-facing data, not a greenfield build.

Blocks are additionally scored against a state-wide *block* cohort today, rather than against their own district's ruler. The thematic precedent (decisions doc A5) scores blocks against the district-fitted ruler and never refits; adopting it also removes this level inconsistency.

#### Metric classification (the basis for everything below)

The 15 sector metrics split into two physical kinds.

**Kind A — absolute physical quantities.** Units-bearing; the same value means the same thing anywhere. All carry fixed, cited impact bands.

| metric | quantity |
|---|---|
| `txx_annual_max`, `tnx_annual_max` | hottest day / hottest night, deg C |
| `txge35_extreme_heat_days` | days at or above 35 deg C |
| `tnle10_cold_nights` | nights at or below 10 deg C |
| `pr_max_1day_precip`, `pr_max_5day_precip` | heaviest 1-day / 5-day rainfall, mm |
| `pr_consecutive_dry_days_lt1mm` | longest run of days under 1 mm |
| `cwd_consecutive_wet_days` | longest run of wet days |

**Kind B — locally-referenced quantities.** The threshold is the location's own historical distribution, so the same value denotes different physical conditions in different places. These leave the headline under the decision above.

| metric | reference |
|---|---|
| `wsdi_warm_spell_days` | days in a spell above that location's own 90th-percentile Tmax |
| `hwfi_tmean_90p` | same, on daily mean temperature |
| `spi3_count_events_lt_minus1`, `spi3_max_spell_lt_minus1`, `spi3_count_months_lt_minus1` | 3-month rainfall more than 1 SD below that location's own history |
| `r99p_extreme_wet_precip` | rain above that location's own 99th percentile |
| `r95p_interannual_variability` | year-to-year spread of above-95th-percentile rain |

Kind B carried a material share of the pre-cut rule weight: Agricultural 40%, Investment/Financial 35%, Asset Thermal 30%, Life & Livelihood 25%, Asset Hydropower 20%, Health 12%, Industrial 0%, Infrastructure 0%.

Note: the seven Kind-B metrics are exactly the seven with no committed national level ruler. Not a coincidence — the thematic fitter deliberately fits headline components only.

#### Roster after the cut: 34 rules -> 25, 15 distinct metrics -> 8

| bundle | rules | headline weight retained | kept metrics (renormalized rule weights) |
|---|---|---|---|
| Industrial Risk | 4 -> 4 | 100% | Rx1day .250, Rx5day .150, CDD .200, TXx .400 |
| Infrastructure Risk | 3 -> 3 | 100% | Rx1day .450, Rx5day .300, TXx .250 |
| Health Risk | 5 -> 4 | 88% | TXx .341, TNx .205, Rx1day .284, CWD .170 |
| Life & Livelihood Loss | 4 -> 3 | 75% | Rx1day .400, Rx5day .333, CDD .267 |
| Asset Risk (Hydropower) | 3 -> 2 | 80% | Rx5day .562, CDD .437 |
| Asset Risk (Thermal Power) | 3 -> 2 | 70% | CDD .500, TXx .500 |
| Investment / Financial | 5 -> 3 | 65% | Rx1day .385, Rx5day .231, CDD .385 |
| Agricultural Risk | 7 -> 4 | 60% | TXx .250, TX>=35 .167, Rx5day .333, TN<=10 .250 |

Dropping `wsdi_warm_spell_days` moots the previously flagged `change_mode` divergence (`auto` in Health Risk vs `relative_pct` in Agricultural and Life & Livelihood).

#### Key finding: zero new level rulers are required

Every one of the eight surviving metrics already has a committed frozen national CDF under `config/frozen_rulers/`. Verified on disk 2026-09-19 — all at `pooled_n` 5488 (784 districts x 7 slices), all `higher_is_worse=True`, matching the sector config's uniform `higher_worse` direction.

| metric | committed ruler artifact |
|---|---|
| `txx_annual_max`, `tnx_annual_max`, `txge35_extreme_heat_days` | `composite_heat_risk/cdf_v1` |
| `pr_max_1day_precip`, `pr_max_5day_precip`, `cwd_consecutive_wet_days` | `composite_flood_extreme_rainfall_risk/cdf_v1` |
| `tnle10_cold_nights` | `composite_cold_risk/cdf_v1` |
| `pr_consecutive_dry_days_lt1mm` | `composite_drought_risk/cdf_v1` |

This is structural rather than lucky: the thematic headlines are themselves the absolute-physical half, so a physically-defined sector headline draws from the same metric pool. The absolute-lens migration becomes an artifact-referencing and publication job, not a fitting job. Earlier ruler-count estimates (68, then ~31, then 30) are superseded — **the correct count under this definition is 0 new level rulers**, plus 8 change rulers only if the change lens is retained.

#### Open decision 1 — does the change lens belong in the headline? (blocking)

All 25 surviving rules still carry a change lens. A change lens measures **trajectory**, not **conditions**: a district at 47 deg C warming slowly scores below one at 38 deg C warming fast. Under the decision above that is the wrong quantity for a headline, and the thematic engine has no change lens at all.

**Recommendation (not yet approved): drop the change lens from the sector headline**, renormalize each rule across absolute + impact, and retain `__chg_score` as a published decomposition column so trajectory stays visible without entering the ranked number. Per-lens persistence (`__abs_score`, `__chg_score`, `__imp_score` alongside the blended `__score`) is already implemented and tested, so this costs nothing to keep.

Consequences of each branch:
- **Drop**: zero new ruler fits of any kind; `BL-0016` stops blocking; migration reduces to reference-renormalize-republish.
- **Retain**: 8 national delta rulers must be fitted, and `BL-0016` becomes a hard blocker — `BASELINE_TOKENS` (`compute/proposal_bundles.py:65`) still accepts `1995-2014` / `1985-2014` fallbacks against the required `1990-2010`, and a frozen delta ruler bakes the resolved baseline in permanently. A mixed-baseline national pool cannot be unwound after publication.

#### Open decision 2 — three bundles become near-duplicates (blocking)

Kind-B metrics were carrying most of what distinguished the sectors from one another: SPI-3 months distinguished thermal power, rainfall interannual variability distinguished hydropower, R99p and the heatwave-frequency index distinguished the financial view. After the cut:

- **Investment / Financial Risk and Life & Livelihood Loss Risk use the identical three metrics** — Rx1day, Rx5day, CDD — differing only in weights (.385/.231/.385 vs .400/.333/.267) and in one impact band.
- **Asset Risk (Hydropower)** is a two-metric subset of both.

Three published layers over one physical signal produce near-identical maps, which is misleading regardless of labelling. Two honest responses:

1. **Consolidate** — merge or retire the redundant layers. Cheap, honest, available immediately.
2. **Re-specify with discriminating absolute metrics** — a thermal plant's exposure is cooling-water availability and intake temperature; hydropower's is seasonal inflow volume and sediment-bearing extreme rain. Physically better, but these are new metrics requiring a compute wave, not a reweighting.

Do not resolve this by renormalizing and shipping.

#### Secondary items to settle in the same pass

- **Coverage gate is tight at the new roster sizes.** With 2-4 rules per bundle, a single missing metric drops available rule weight below the 0.70 gate and NaNs the bundle for that unit. Pre-existing for Industrial and Infrastructure (rosters unchanged), worsened for the two-rule bundles. Measure against real coverage before publishing rather than assuming it is benign. Overlaps `BL-0018`.
- **Cross-bundle inconsistencies that survive the cut**, both cases of the same physical value scoring differently by sector with no stated reason: `pr_consecutive_dry_days_lt1mm` impact band is 30-90 days in four bundles but 60-120 in Life & Livelihood; `pr_max_5day_precip` lens weights are .45/.40/.15 in five bundles but .40/.30/.30 in Life & Livelihood. Declare deliberate or reconcile. (`txx_annual_max` at 35-45 in Agricultural vs 40-45 elsewhere looks deliberate — crops fail below human-health thresholds — and is the model for how the others should read.)
- **Hazard-pressure, not risk.** Sector scores model the hazard determinant only: no exposure, no vulnerability, no adaptive capacity. Labels such as "Health Risk" must be read as climate hazard pressure relevant to that sector. Unchanged by this work, but the renaming question rides along with it.
- **Ensemble central estimate stays out of scope.** The builder reads the mean (`SUPPORTED_STAT = "mean"`); the methodology doc recommends the median. That is a tool-wide change that would move thematic scores too, and bundling it here would make moved scores un-attributable. Separate wave.
- **Expect test-fixture breakage.** Migrating Drought broke 12 tests, only 2 of which were about Drought; fixtures borrow whichever bundle was convenient.

#### Reference material

`docs/lens_scoring_methodology.md` (3,055 lines) is the governing document: section 2 the three lenses, 2.5 baseline reconciliation, 4 impact-band provenance policy, 5.1 the decomposition schema, 6-13 per-bundle dossiers (section 6 Health Risk is the worked template), 14 the deferred reverse extension of lenses to thematic bundles, 15 the 34 cited sources.

Related: `BL-0013` (threshold-heavy saturation), `BL-0016` (baseline semantics), `BL-0018` (partial coverage), `BL-0020` (zone-specific impact bands), `BL-0025` (absolute comparable composite score).

- `Done when`: the change-lens and redundancy decisions are recorded; `config/proposal_bundles.py` declares the Kind-A/Kind-B split explicitly rather than implying it; sector scoring reads the committed frozen rulers instead of `_score_by_reference_distribution`; blocks score against the district-fitted ruler without refit; per-lens decomposition columns are published; the Jensen gap (`|district_direct - area_weighted_block_rollup|`, threshold < 10) is reported before and after per bundle; one bundle is piloted end to end and physically read before the other seven are touched; masters and `state_values` are republished with `ruler_id` stamped in `bundle_manifest.json`; and `docs/lens_scoring_methodology.md`, the vendor data contract, `README.md` and `MANIFEST.md` record the changed meaning of the sector score columns.

### BL-0045 — Ask IRT: read daily-calculation questions correctly (T35, T36, T37)
- `Area`: Ask IRT, planning
- `Why deferred`: three task-prompt additions fixed these questions but, together, cost about four paraphrase-probe questions on GPT-OSS 20B at low reasoning (prompt dilution; ablation 2026-12-05). They were removed and the questions are to be solved in a focused pass (user decision 2026-12-05).
- `Dependency / trigger`: after the code-side watch-item fixes are committed; before or alongside CHG-1084 phase 2.
- `Problems`: T35 (a daily question for 2081-2100 declined as "beyond the latest published period", though daily series run to 2100); T36 (a season-limited question, the monsoon dry spell, answered with an annual published metric instead of a daily calculation); T37 ("nights above 27°C" sometimes computed on the daily maximum: 122 of 122 nights). The answer now states what was counted, and the scorer checks the daily variable, condition and months (`expect_daily`).
- `Approach to try`: deliver each fix where only daily reading sees it (the daily field descriptions) or as a check on the model's own decline reason, not as general task rules; measure on the probe and dev set (both models) against the code-side baseline.
- `Done when`: T35-T37 pass on both runs at low reasoning without lowering the probe or dev scores beyond noise.

## Later

### BL-0051 — Ask IRT: prompt and context caching with hosted inference
- `Area`: Ask IRT, model serving, speed and cost
- `Why deferred`: Ask IRT runs on a local Ollama server today. There the first question after a model load spends about 3.0 s reading the fixed system prompt and tool definitions (about 5,100 tokens), against 0.5 s once cached; CHG-1355 primes that cache in the CLI chat through `OllamaModel.prime`. A hosted client has no `prime`, so it does nothing there.
- `Design rule to keep`: the system prompt and tool definitions come first in every request and stay byte-for-byte identical; anything that changes per turn (dates, user data, earlier results) goes after them, so a provider's prefix caching can match. Checked 2027-01-02: it holds (the prompt is built from the catalogue with no date, and its hash is the same on every turn). Known gap: `compact_history` shortens earlier tool results before each turn, which rewrites messages inside the history, so only the fixed start is cacheable across turns; the rest of the conversation is read again every turn.
- `Check first` (from each provider's current documentation, not memory; whether Vertex AI or Alibaba Cloud offer these, and on what terms, is unverified): whether caching is automatic or needs a cache created explicitly; the minimum prefix that can be cached and how long a cache lives; how cached tokens are billed; whether tool definitions count as part of the cached prefix.
- `Measure, don't assume`: time to first token and cost, with and without caching, on the 71 single-user baseline questions (`D:\projects\irt_n2_phase0\runs\speed_baseline_20270102\`, `baseline.py` and `analyse.py`), including the long conversations, so the cost of the compaction gap shows.
- `Dependency / trigger`: when hosted inference (Vertex AI, Alibaba Cloud or another provider) is chosen or trialled.
- `Done when`: for each provider trialled, a recorded decision: create a cache at start-up (the counterpart of priming), rely on automatic caching, or skip it because the gain is small, with the measured time and cost behind it; and a decision on whether to keep compacting earlier results or to change it so more of the history can be cached.

### BL-0042 — Try a storm-resolving WRF run for Bargur-like missed heavy rain (ReEWS)
- `Area`: early warning, rainfall forecasting, research
- `Why deferred`: the rainfall study (CHG-1050, CHG-1052) showed that recalibration (EMOS), ECMWF's AIFS ensemble and the two combined do not catch local 20 mm+ bands such as Bargur on 26-27 Nov 2026 (IMD 22.8 and 21.8 mm; every forecast under 12 mm). A storm-resolving run is the remaining physical option, but it is a new project with uncertain gain (user, 2026-11-30); machine-learning post-processing was judged too much work for too little gain.
- `Dependency / trigger`: when the user wants to revisit missed heavy rain. Needs WRF + WPS installed (check conda-forge first), terrain and land-use data, and GFS/GEFS 0.25° starting fields (free on AWS/NOMADS); WRF runs on the workstation's 48 CPU cores, not the GPU, and not in the ArcGIS notebook.
- `Done when`: a one-day case study (Bargur, 27 Nov 2026; 9 km outer / 3 km inner domain about 300 km wide, a few GEFS members) reports whether 3 km WRF produces a 20 mm+ band near the site and the measured run time per member; the user then decides whether a trigger-only setup (run where the ensemble's "possible" amount is 10 mm or more) is worth a hindcast against IMD scored as in CHG-1050.

### BL-0044 — Re-score the ReEWS rainfall study against IMD's final gridded rainfall
- `Area`: early warning, rainfall verification, research
- `Why deferred`: the study (CHG-1050 EMOS/EMOS+, CHG-1052 AIFS vs IFS) was scored against IMD's preliminary real-time 0.25° grid (`<EWS_DATA_DIR>/obs/imd_rt/`), which uses fewer gauges than the final dataset; noise in the truth lowers every score and may exaggerate misses such as Bargur. IMD's final 0.25° yearly files cover 2024 and 2025 (checked 2026-11-29: both full length, 2025 complete at all 4,964 land cells; the IMD page text still says 1901-2024); 2026 is not published yet. Parked by the user on 2026-11-30.
- `Dependency / trigger`: any time for 2024-2025 (699 of the 1,031 study days, held-out years A in full and B for Jun-Dec 2025); again when IMD publishes 2026 (held-out year C, which includes Bargur 26-27 Nov). Download: POST `rain=<year>` to https://www.imdpune.gov.in/cmpg/Griddata/rainfall.php (binary, 135 x 129 grid from 6.5N 66.5E, 365/366 daily records, -999 missing, about 25 MB a year) into `<EWS_DATA_DIR>/obs/imd_final/`.
- `Done when`: (1) preliminary vs final compared at the 1,244 study points (bias, correlation, how often they disagree on 20 mm+ days); (2) raw, NMEP, EMOS (`heldout_sites.parquet`), EMOS+ (`heldout_sites_plus.parquet`) and AIFS/IFS (`aifs_vs_ifs_sites.parquet`) re-scored against final IMD on the same days, with CRPS, Brier, reliability, ROC area and coverage when "possible" is shown, side by side with the preliminary scores; (3) the user is told whether any CHG-1050/1052 conclusion changes.

### BL-0007 — Migrate processed-data storage to build/published/archive Parquet serving
- `Area`: storage, architecture
- `Why deferred`: this is a large repo-wide migration and the immediate focus remains river QA/topology closure and hydro-facing runtime hardening.
- `Dependency / trigger`: begin after current river v1 closure, when runtime loader changes and publish/prune workflow changes can be tackled systematically.
- `Done when`: processed serving data uses the planned `build / published / archive` structure, runtime prefers Parquet with CSV fallback during transition, GeoParquet reference geometry is in place, and legacy hot-path CSV forests are pruned only after parity validation.

### BL-0011 — Reframe exposure rankings so they do not present hazard-style risk classes
- `Area`: exposure, UI, semantics
- `Why deferred`: exposure layers currently inherit the generic ranking and `risk_class` presentation used for hazard metrics, which is mechanically correct but semantically awkward for non-hazard layers such as population.
- `Dependency / trigger`: revisit after the first exposure-layer tranche is stable and the desired exposure-side summary language is agreed across details, map tooltips, and rankings.
- `Done when`: exposure pillars no longer present hazard-style `risk_class` labels by default, and the UI uses clearly named relative-exposure language or suppresses those labels entirely where appropriate.

### BL-0008 — Add upstream/downstream routing behavior to the river experience
- `Area`: river, topology, UI
- `Why deferred`: topology artifacts exist offline, but no routed or direction-aware product behavior has been added yet.
- `Dependency / trigger`: requires stable reach/node/adjacency artifacts and a clear contract for directionality and routed queries.
- `Done when`: the product can surface upstream/downstream relationships in a user-facing way without ambiguous or misleading routing behavior.

### BL-0010 — Add river-based metric computation
- `Area`: river, analytics
- `Why deferred`: the current river work is limited to cleaning, topology-ready artifacts, overlays, and hydro-side summary context.
- `Dependency / trigger`: requires a settled reach-level analytical contract and clear methodology for river-native metrics.
- `Done when`: river reaches can participate in metric computation and serving contracts in a scientifically explicit way.

### BL-0012 — Converge from `processed` plus `processed_optimised` to one final runtime-serving contract
- `Area`: storage, architecture, deployment
- `Why deferred`: the current two-step flow is the safest migration path while the compact runtime contract is still being validated, but it adds duplication, rebuild drift risk, and operational complexity if kept forever.
- `Dependency / trigger`: revisit after `processed_optimised` is validated across climate, Aqueduct, population, groundwater, hydro, time-series, and case-study flows, and once the retained field/artifact contract is considered stable.
- `Done when`: the team explicitly decides whether to keep a permanent build-vs-runtime split or move to one canonical dashboard-serving processed directory, with a documented migration plan and clear separation for raw/build/QA artifacts.
- `Audit context (2026-05-04)`: a full data-feed audit was performed across `runtime.py`, `ribbon.py`, `timeseries.py`, `geo_cache.py`, `geography_controls.py`, `details_runtime.py`, and `master_freshness.py`. The following is the current state:

  **Already routed through `processed_optimised` (optimised-first, legacy fallback):**
  - Master CSVs for all metric types: climate, Aqueduct, population, groundwater, JRC flood depth, and dashboard bundle composites — routed via `resolve_processed_optimised_root` with `prefer_optimized_runtime=True` in `ribbon.py`; falls back to `processed/{slug}/{state}/master_metrics_by_{level}.{csv,parquet}`
  - Yearly ensemble timeseries for district, block, and hydro — `timeseries.py` checks `is_optimized_metric_root()` first, falls back to legacy CSV discovery
  - Per-model yearly timeseries (spaghetti charts) — `metrics/{slug}/yearly_models/admin/{level}/state={STATE}.parquet`; falls back to `discover_district_model_yearly_files()` / `discover_block_model_yearly_files()`
  - State-level yearly trend (trend chart) — aggregated from optimised state parquet; falls back to `state_yearly_ensemble_stats_{level}.csv`
  - District/block geometry when a state is selected — `geometry/admin/{level}/state={STATE}.geojson`; falls back to nationwide `districts_4326.geojson` / `blocks_4326.geojson`
  - Basin geometry — `geometry/hydro/basin.geojson`; falls back to `basins.geojson`
  - Sub-basin geometry when a basin is selected — `geometry/hydro/sub_basin/basin_id={id}.geojson`; falls back to `subbasins.geojson`
  - River display, reconciliation, diagnostics, reaches — `context/river_*.{geojson,parquet}`; falls back to legacy `IRT_DATA_DIR` flat files
  - Crosswalk context (details panel) — `context/{district,block}_{subbasin,basin}.parquet`; falls back to legacy crosswalk CSVs
  - Block dropdown index — `context/admin_block_index.parquet`; falls back to loading block names from `blocks_4326.geojson` directly when missing
  - Sub-basin dropdown index — `context/hydro_subbasin_index.parquet`; falls back to loading `subbasins.geojson` directly

  **Not yet routed through `processed_optimised` — gaps:**
  1. Landing page ADM2 geometry: `runtime.py` always reads the raw nationwide `districts_4326.geojson` on the landing page (`ADM2_GEOJSON = DISTRICTS_PATH`), even when a state-sharded optimised GeoJSON exists. See BL-0019.
  2. ADM1 (state boundary dissolve): built by dissolving the raw ADM2; follows from gap 1.
  3. Legacy master rebuild output: when a climate metric falls back to legacy, `build_master_metrics()` writes the rebuilt master into `processed/{slug}/{state}/` rather than into `processed_optimised/`. The rebuild path still targets the legacy tree.

  **Long-term action (when ready to remove legacy fallback branches):** remove the legacy fallback arms from `_resolve_admin_master_source`, `_resolve_hydro_master_source`, and the timeseries loaders. This makes the dashboard fail fast and clearly when the bundle is incomplete, rather than silently reading stale legacy data. Block this on confirming `processed_optimised` is complete across all metric slugs and levels.

### BL-0019 — Fix remaining data-feed gap: landing page geometry not routed through processed_optimised
- `Area`: app, data-loading, processed_optimised
- `Why deferred`: non-blocking for the current dashboard state (landing page works via raw GeoJSON), but leaves the dashboard partially dependent on legacy paths in ways that will matter at deployment time. The companion block-selector-fallback gap is already resolved — `geography_controls.py` now falls back to `blocks_4326.geojson` when `admin_block_index.parquet` is missing.
- `Dependency / trigger`: fix before the first deployment where `IRT_DATA_DIR` boundary flat files are not co-deployed alongside `processed_optimised`.
- `Done when`: `runtime.py` landing page, in state-focused landing mode (when `selected_state != "All"`), tries `optimized_geometry_path(level="district", state=selected_state)` before falling back to `DISTRICTS_PATH`. For the India-level overview (`state=All`) the raw nationwide GeoJSON remains correct.
- `Files to change`: `india_resilience_tool/app/runtime.py`

### BL-0023 — Retire the Aqueduct hydro scripts (extract shared helpers, then delete)
- `Area`: aqueduct, tools, lean-down
- `Why deferred`: the final piece of the hydro lean-down's G11 file-deletes. `tools/geodata/build_aqueduct_hydro_crosswalk.py` (225 lines) and `build_aqueduct_hydro_masters.py` (486 lines) are named "hydro" but are ~70% **live shared Aqueduct-general** code that the retained admin builders import — `load_aqueduct_boundaries`, `load_soi_hydro_boundaries`, `AqueductMetricSpec`, `AQUEDUCT_METRIC_SPECS`, `get_aqueduct_metric_spec`, `get_aqueduct_source_column_map`, `get_supported_aqueduct_metric_slugs`, `load_metric_source_table`, `load_crosswalk`, `aggregate_crosswalk_to_targets`. Only ~240 lines (the hydro crosswalk/master `main`/`build_cli` + write helpers, which write the no-longer-surfaced SOI basin/sub-basin Aqueduct masters) is genuinely dead. Deleting the files is therefore a 6-file extract-then-delete refactor of working retained code for a small dead-code payoff, so it was consciously deferred (user decision, 2026-07-02) rather than done as part of the docs + river-pair lean-down (CHG-0174/CHG-0175).
- `Dependency / trigger`: pick up when the Aqueduct tooling is being reorganized anyway, or when the dead SOI basin/sub-basin master-build path is confirmed permanently unwanted. Retained importers to rewire: `build_aqueduct_admin_crosswalk.py`, `build_aqueduct_block_crosswalk.py`, `build_aqueduct_admin_masters.py`, `validate_aqueduct_workflow.py`, and `tests/test_validate_aqueduct_workflow.py`. `tests/test_aqueduct_hydro_transfer.py` still exists (Phase 3 planned its deletion but was G11-blocked) and would be deleted with the scripts.
- `Plan`:
  1. Create `tools/geodata/aqueduct_common.py` and move the shared Aqueduct-general helpers/constants/`AqueductMetricSpec` there (with their internal helpers: `_default_aqueduct_dir`, `_assert_areal_geometries`, `_normalize_pfaf_id_series`, `_numeric_metric_series`, `HydroLevel` alias).
  2. Rewire the four retained importers + `test_validate_aqueduct_workflow.py` to import from `aqueduct_common`.
  3. Delete `build_aqueduct_hydro_crosswalk.py`, `build_aqueduct_hydro_masters.py`, and `tests/test_aqueduct_hydro_transfer.py`.
  4. Update `README.md` / `MANIFEST.md`: drop the two Aqueduct hydro builder commands and the SOI basin/sub-basin master references; keep the admin Aqueduct district/block workflow.
- `Done when`: the two Aqueduct hydro scripts are gone, no `processed/{aqueduct_slug}/hydro/` master-build path remains, the retained admin Aqueduct district/block builders + `validate_aqueduct_workflow` import their shared helpers from `aqueduct_common` and pass their tests, and no dangling imports remain repo-wide.

### BL-0024 — Purge inert basin/sub_basin residue left by the hydro lean-down
- `Area`: hydro lean-down, code hygiene, tech-debt
- `Why deferred`: after the hydro lean-down (Phases 1–5 + G11 river-pair), the navigable Hydro family and offline basin/sub-basin compute are gone, but the completeness-grep gate is still **red** on genuinely dead `basin`/`sub_basin` branches. The phases removed every runtime **entry point** that could set `level`/`family` to a hydro value (`SPATIAL_FAMILY_HYDRO`, `ADMIN_LEVEL_BASIN/SUB_BASIN`, the sidebar Hydro family selector, hydro `LEVEL_GROUPS`/compute dispatch), so `level` can now only be `district`/`block` and these interior `if level == "basin":` arms are unreachable. The branch bodies were deliberately left because they live **inside functions the retained admin district/block paths still call**, so excising just the hydro arms is fiddlier and carries regression risk to the admin paths — unlike deleting a whole navigable entry point. The gate is a lean-down hygiene check (dead text), not a correctness check; the suite is green and there is no reachable hydro, so this is non-blocking cleanup, not a bug.
- `Dependency / trigger`: pick up as a focused hygiene pass when the portfolio/rankings surface is being touched anyway. Do it with the completeness-grep gate as the acceptance check and full-suite parity against the current 14-failure baseline.
- `Scope` (8 files with truly-dead residue — confirmed outside the retained-context allowlist):
  - `india_resilience_tool/analysis/portfolio.py` — `get_portfolio_storage_key`, `portfolio_key_basin/_subbasin`, `_basin/_subbasin_matches`, `KEY_BASINS/SUBBASINS`, and the `level_norm == "basin"/"sub_basin"` arms throughout (G7 trim only partially applied).
  - `india_resilience_tool/app/portfolio_ui.py` — `is_basin`/`is_subbasin`/`is_hydro` and `Basin`/`Sub-basin` column handling (~15 sites; highest excision risk, ~2000 lines with admin logic interwoven).
  - `india_resilience_tool/app/portfolio_multistate.py`, `india_resilience_tool/app/portfolio_state_runtime.py` — shared portfolio storage-key/multistate hydro arms.
  - `india_resilience_tool/app/views/rankings_view.py` — file-local `AdminLevel = Literal["district","block","basin","sub_basin"]` (never narrowed, G4) + basin/subbasin table-rendering branches.
  - `india_resilience_tool/compute/spi_adapter.py` — `level in {"block","sub_basin"}` / `level == "basin"` unit-key/name row-shaping (compute is admin-only now).
  - `india_resilience_tool/data/discovery.py` — the `Literal["basin","sub_basin"]` discover-yearly helpers (siblings of the deleted `discover_hydro_yearly_file`, now uncalled).
  - `india_resilience_tool/app/geography_controls.py` — dead `st.session_state["selected_basin"/"selected_subbasin"] = "All"` reset writes (session keys no longer drive any widget/render).
  - Bonus leftover: `india_resilience_tool/app/geo_cache.py` `load_river_*_cached` (G3 intended Phase-1 removal; still present, dead-harmless).
- `Do NOT touch` (retained hydrology context — correctly excluded from the gate): `map_layer_runtime.py` reference-overlay path, `geo_cache` basin/sub-basin context-geometry builders, `details_runtime` crosswalk_contexts, `details_panel` crosswalk rendering, `crosswalks.py`/`crosswalk_runtime.py`, `folium_featurecollection.py`, `map_view.py`, `hydro_loader`/`hydro_summary`/`hydro_boundary_overlay`/`river_loader`/`river_topology`/`context_cards`/`summary_cache`.
- `Done when`: the completeness-grep gate (`grep '"sub_basin"|== "basin"|selected_basin|selected_subbasin'` minus the retained-context allowlist) returns nothing across the 8 files, narrowed type aliases no longer list hydro levels, and the full suite shows no new failures vs the recorded baseline.

### BL-0025 — Add an absolute (cross-state, cross-period comparable) composite score
- `Area`: methodology, thematic bundles, sectoral bundles
- `Why deferred`: today every normalization step derives its scaling constants from the spatial spread of the current cohort and rebuilds them per `(state, scenario, period)` — thematic min–max (§6.2), the sectoral absolute lens's p10–p90 rescale, and even the change lens's final spatial rank (§7.2). Because the denominator moves with the frame, a "70" in one state/period is not on the same ruler as a "70" in another, so scores cannot be compared across states or across periods. The only already-absolute quantity in the system is the sectoral **impact lens** (fixed physical band `[a,b]`). The team wants to design this deliberately later rather than swap methodology mid-stream.
- `Dependency / trigger`: pick up when cross-state / cross-period comparability becomes a required product capability, and once the team decides which *sense* of "absolute" is wanted (see options). Note that "absolute" is ambiguous — pick the comparison question first.
- `Design options` (evaluate later; each answers a different question):
  - **Route A — fixed physical reference bands** (absolute in the *danger* sense): generalize the impact-lens approach to every metric, replacing cohort min/max with a fixed per-metric `[a,b]`. Most meaningful, but blocked for metrics with no defensible threshold (R99p, SPI-3 low-flow proxy, R95p variability — currently impact weight 0); must not invent phantom thresholds (§7.4 provenance discipline).
  - **Route B — frozen global reference envelope** (absolute in the *ranking-ruler* sense): keep min–max/decile shape but compute the endpoints once over the pooled all-state × all-period population and freeze them. Least invasive; cost = loses within-state contrast, and the envelope must include the hottest future slice or clip.
  - **Route C — baseline-anchored anomaly** (absolute in the *change-from-history* sense): normalize departures from the fixed 1990–2010 baseline against fixed anchor magnitudes. Note: a **dormant baseline-anchored mode already exists in §6.2 code** (the "≥4 anchored components" floor, currently inactive), and the sectoral change lens is already change-vs-baseline — swap only its final spatial scaler for a fixed one.
  - Partial lever for sectoral bundles without new machinery: raise the impact-lens weight (score → absolute as `ω_imp → 1`), or publish `S_imp` itself as a separate "absolute danger" field.
- `Done when`: an absolute, cross-state/cross-period-comparable composite is published **alongside** (not replacing) the current per-period relative scores, with the chosen route documented in the technical note, a scientific-compute pytest test added (methodology-impacting change per CLAUDE.md §4), and the relative-vs-absolute distinction surfaced in the UI so the two are not conflated.

### BL-0026 — Execute the coordinated dead and redundant code purge
- `Area`: code hygiene, hydro lean-down, Aqueduct tooling, repository maintenance
- `Why deferred`: the purge is fully planned but deliberately held for an isolated worktree and staged validation because it combines untracked-file disposition, caller-sensitive removal of inert hydro branches, and extraction of live Aqueduct helpers before deleting obsolete CLIs. Treating these as one coordinated initiative prevents partial cleanup from losing pending work or leaving dangling imports.
- `Dependency / trigger`: begin only after re-baselining the live SHA and classifying every untracked file. Preserve the pending exposure/hydro patch, map/design/performance specifications, block-placeholder test, and active boundary-audit diagnostics unless they are explicitly abandoned.
- `Plan`: follow `docs/dead_code_redundancy_purge_plan.md` (`CHG-0222` through `CHG-0227`). This umbrella item coordinates `BL-0023` and `BL-0024`; `build_blocks_geojson.py` remains methodology-deferred and is not a purge candidate.
- `Done when`: approved untracked removals have persistent per-file quarantine records, all hydro-residue hits are classified, downstream callers retain compatible interfaces, the Aqueduct hydro CLIs are removed only after the shared-helper import gate passes, focused and full-suite results show no new failures, documentation has no stale operational references, and graphify has been refreshed.

### BL-0027 — Standardize Context and Evidence source data: fetch, attribute, and publish national context rasters
- `Area`: context and evidence, exposure, hydrology, data provenance, geodata pipeline
- `Why deferred`: the Context and Evidence card (§5, `CHG-0399..0403`, committed `9f43211`) renders numbers the repository cannot currently attribute. Two of its four exposure sources are filename contracts with **no recoverable upstream provenance** — `Cleaned_India_Built_Surface_WGS84.tif` (built-up area and share) and `LULC_2_Agri.tif` (agricultural area and share). `README.md` and `MANIFEST.md` pin only where an operator should place each file, never who produced it, from what, under what licence, or for which epoch. `basins.geojson`, `subbasins.geojson`, and the river network share the same defect. The user confirmed on 2026-09-10 that the origin of both rasters is not recoverable, so they cannot be cited and must be replaced rather than documented. Acquiring national rasters, landing them on disk, and processing them into `processed_optimised`-shaped parquets is a substantial pipeline initiative in its own right and was explicitly deferred rather than started.
- `Dependency / trigger`: this is the next objective for the Context and Evidence module specifically; start when context-data work is the active priority. No hard blocker — the card already degrades correctly when an artifact is missing, so the tool ships without this. Do a live verification pass on release IDs, DOIs, and licence terms before writing any registry record; the assistant knowledge cutoff makes version claims unreliable from memory.
- `Approved layer set` (decided 2026-09-10; free-and-open download is a binding filter):

  | Slot | Layer | Source | Disposition |
  |------|-------|--------|-------------|
  | A1 | Population | WorldPop constrained UN-adjusted | keep, standardize the record |
  | A2 | Age structure (65+, under-5) | WorldPop age-sex structures | new, nice-to-have |
  | B4 | Roads and rail | OpenStreetMap | new — see the ODbL flag below |
  | B5 | Facilities | Mission Antyodaya | keep; pin the survey round and year |
  | C1 | Land cover **including built-up** | ESA WorldCover v200, 10 m | fetch fresh; replaces both unattributable rasters |
  | D1 | Basins / sub-basins | India-WRIS (verify this is the existing GeoJSON) | keep; attribution required |
  | D2 | River network | HydroRIVERS v1.0 | keep or refetch; attribution required |
  | D3 | Surface water | JRC Global Surface Water, 30 m | new, recommended |
  | D5 | Flood hazard | JRC CEMS-GloFAS v2.1 | keep — the one layer already cited properly |
  | D6 | Groundwater | CGWB | keep as-is; no scenario layer |

- `Deliberately rejected` (do not re-propose without new reasons):
  - **GHS-BUILT-S / GHS-BUILT-H (B1/B2)** — superseded by C1. WorldCover's 10 m built-up class covers the card's area and share fields; GHSL's advantages (continuous sub-pixel surface fraction, 1975–2030 change epochs) are unused because the card shows neither density nor change. Revisit only if built-up change over time becomes a requirement.
  - **Building footprints (B3)**, **cropland-specific products (C2)**, **irrigation (C3)**, **crop area/yield (C4)** — C1 answers the mapped question; C3/C4 are tabular and out of scope for a map card.
  - **HydroLAKES / GRanD (D4)** — a static inventory of *large* dams. Decisive against it: Telangana is tank country, with tens of thousands of small irrigation tanks absent from GRanD entirely but clearly visible in D3. On the pilot geography D4 would render near-empty.
  - **Terrain / Copernicus DEM GLO-30 (E)** — not decision-relevant today. Hillshade is cartography; slope needs a landslide bundle; low-elevation coastal zone needs a coastal bundle; elevation would explain rather than measure heat, which NEX-GDDP already carries. A 30 m national DEM is significant storage and processing that no current bundle consumes. Revisit if a landslide, coastal, or terrain-driven flood bundle is added.
  - **Economic activity (F)** — nighttime lights and gridded GDP, dropped as overkill.
  - **Degree of urbanisation (A3)** and **socio-economic vulnerability (A4)** — dropped for scope. Note that A2 and A4 are *vulnerability* rather than hazard; §5 forbids blending context into the bundle score, and these will be the first candidates someone tries to fold in.
  - **Scenario x period groundwater** — investigated and rejected on resolution grounds. ISIMIP (WaterGAP2, PCR-GLOBWB, CWatM, H08 under CMIP6/SSPs) is the credible option but resolves at 0.5 degrees, roughly 55 km — coarser than most Indian districts and far coarser than a block. Painting one recharge value across many blocks would repeat the indefensible-number failure mode that the national absolute scale work removed. GRACE/GRACE-FO offers an *observed* storage trend (~300 km) as a possible complement to CGWB's well points. **WRI Aqueduct 4.0 Future is the conventional answer and was deliberately retired** from this project (`CHG-0228`, and the clean-regen pivot) — reopening it is a user decision, not a side effect of this work.

- `Latent defect this closes`: `build_built_up_area_admin_masters.py` and `build_lulc_admin_masters.py` both use full canonical polygon area in EPSG:6933 as the share denominator but read **different rasters**, and no test anywhere constrains their sum. Nothing prevents `built_up_area_share_pct + lulc_agri_share_pct > 100%` for some unit. Deriving both classes from one classified raster (C1) makes the shares mutually exclusive by construction. Observed values are currently plausible (Jangaon: 1.1% + 93.8% = 94.9%) but unguarded.
- `Licence flag`: every approved layer is free to download, but OpenStreetMap (B4) is **ODbL**, not permissive, and share-alike obligations can attach to a derived database. That is a different question from free-to-download once the output ships to a vendor and onward to clients. If ODbL is unwelcome, B4 drops and roads come from Bhuvan or go unmapped. Everything else on the list is CC BY 4.0 or Government of India open data. Separately, the Survey of India village boundary layer is recorded in the sibling `visualize rivers` project as licence *"Unknown/restricted; internal planning only pending publication review"* — treat as a blocker, not a caveat, if it is ever proposed.
- `Reusable asset`: the sibling project `D:\projects\visualize rivers` already implements the source-registry schema IRT lacks — `sites/<key>/reports/source_registry.json`, `schema_version: 2`, recording per source `source_id`, `organization`, `dataset`, `version_or_reference_year`, `acquisition_date`, `resolution_or_scale`, `crs`, `tile_ids`, `checksum_sha256`, `url`, `official_page`, `licence`, `processing`, `attribution`, `limitation`, `status`, and an `audit` pointer. `status` uses the closed vocabulary `PRESENT` / `NOT_APPLICABLE` / `EXCLUDED_WITH_REASON`, with the rule that an empty query is never evidence of real-world absence. That project also carries working acquisition code for Copernicus DEM GLO-30 (`iwm_map_series/products/terrain_dem.py`) and GHSL tiles (`community_settlement.py`), including checksum and tile-ID handling, should either be revisited.
- `Suggested change set` (proposed 2026-09-10, none applied):
  - `CHG-0404` — `docs/source_registry_contract.md` (new): port the registry schema and status vocabulary as IRT's source contract.
  - `CHG-0405` — `india_resilience_tool/config/sources.py` (new): one machine-readable record per context source; single origin for the card footer, the technical note, and audits.
  - `CHG-0406` — `tools/diagnostics/build_overview_flow_prototype.py`: replace the five hand-typed `CONTEXT_PROVENANCE` strings (line ~517) with rendered registry records.
  - `CHG-0407` — `tools/geodata/build_*_admin_masters.py`: emit organization / dataset / version / licence / `checksum_sha256` alongside each master.
  - `CHG-0408` — `docs/technical_guidance_note.md`: give the exposure datasets the citation treatment JRC already has (JRC is cited as CEMS-GloFAS v2.1, DOI `10.2905/JRC.VD32YWG`; the exposure half has no equivalent).
- `Also note`: §5 requires State/UT basin shares to come from State-to-basin geometry intersection rather than counting districts' dominant basins. The prototype states this limitation honestly instead of computing it. Acquiring D1 with proper geometry is what would let that subsection exist at State scope.
- `Done when`: every layer in the approved set has a registry record with a verified version, licence, URL, and checksum; the two unattributable rasters are retired and replaced by C1-derived products; national rasters are on disk and processed into `processed_optimised`-shaped context parquets; `admin_exposure_summary.parquet` and `admin_hydro_summary.parquet` carry source, unit, source date/version, validity, and coverage per §5; the Context and Evidence provenance footer renders from the registry rather than hard-coded strings; a scientific-compute pytest covers the new aggregation and the built-up/agricultural share exclusivity; and `README.md` / `MANIFEST.md` describe each source by provenance rather than by expected filename.

### BL-0033 — EWS ArcGIS web map: Visualize Rivers restyle, roads and railways, OSM village-boundary test
- `Area`: early warning demo (`early_warning/`), ArcGIS Online web map "EWS Today map"
- `Why deferred`: parked on 2026-11-17 so the Today Dashboard gets built first. A side-by-side with the Visualize Rivers Gummidipoondi *Community Context* map (`D:\projects\visualize rivers\sites\gummidipoondi\exports\community\`) found the web map close but busier and less legible. The user chose "style plus roads and railways, test OSM boundaries".
- `Dependency / trigger`: after the Dashboard is built, checked and shared. Nothing blocks it; the Dashboard keeps working because existing service layer ids 0–8 stay unchanged.
- `Plan` (proposed, nothing applied; change numbers to be re-checked at pickup — numbers up to CHG-0881 were in use at parking):
  - `community.py`: a second, separately cached Overpass query per site for roads (VR classes trunk → track, no footpaths), railway lines and `boundary=administrative` admin levels 9/10. Clip lines to the 5 km circle without shapely (not in `~/.venvs/ews`), simplify ~10 m, add `roads` / `railways` / `village_boundaries` to `community.json`. The existing `osm_raw_v2.json` is not re-fetched, so facilities, water and population are unchanged. The page is unaffected (`build_page` copies fixed keys only).
  - `arcgis_publish.py`: append layers 9 `roads`, 10 `railways`, 11 `village_boundaries`; add missing layers to an existing service (today definitions are only added to an empty service); read settlements uncapped from `community.json` (the page cap of 25 is too few).
  - `arcgis_webmap.py`: World Hillshade (light) background, India Topographic only at country zoom; VR population colours with built-up on in multiply blend; roads graded by class (thick orange-brown trunk, white minor streets), grey railways; "Panchayat — name" / school labels; settlements as grey text without a dot; factory site icon when zoomed in, priority dot at country zoom; village boundaries as thin brown lines only if coverage justifies.
  - Tests for road parsing and the 5 km clip (data contract), the new layer definitions, and web map draw order and scale ranges; doc updates, including the stale `ARCGIS_DASHBOARD.md` lines (dark theme, `rings` vs bands, water-areas note).
  - Run in two gates: (1) local — code, tests, Gummidipoondi first (compare with VR's 968 road ways), then all 36 sites, dry runs, report counts and size; stop if urban sites are very large (fallback: drop service/track there); (2) ArcGIS Online — add and load layers, update the web map, render a print-service preview before the user checks in Map Viewer.
- `Expectation for the boundary test`: low. VR's own cross-check found 0 OSM admin-level 9/10 boundaries at all three of its sites against 30–55 Survey of India villages each. Survey of India boundaries stay out (licence unknown/restricted; see BL-0027).
- `Done when`: roads and railways are on the hosted service for all 36 sites, the web map carries the restyle, a print-service render of Gummidipoondi has been compared with the VR map, the boundary coverage table is reported (and the layer shown only if useful), and tests plus docs are updated.

### BL-0038 — Publish national daily climate series for districts and blocks
- `Area`: Ask IRT, climate data pipeline
- `Why deferred`: CHG-0969 built the daily area-weighted precipitation and temperature pilot for Nagpur and Pune in Maharashtra and Cuttack in Odisha. Daily coverage for other districts and all blocks remains future work.
- `Dependency / trigger`: resume when national daily coverage is prioritized. The user flagged expanding daily coverage as a serious priority on 2026-12-05 (only 3 pilot districts; few dev questions can use daily calculations). Use the existing pilot and the [staged rollout plan](../assistant/evaluations/irt_vs_cravis_assessment.md#121-chg-0969-revised-scope--daily-district-and-block-climate-series).
- `Done when`: daily precipitation, Tmax, Tmin and mean temperature where available are published for districts and blocks across India. The coverage manifest identifies missing units and years, source, model, scenario, calendar and valid polygon area. Ask IRT can read the published series for custom daily analyses.

### BL-0039 — Ask IRT: guidance quoted from curated official documents
- `Area`: Ask IRT, methodology evidence
- `Why deferred`: this is the long-term goal for advice questions, such as what a district administration can do to prevent heat-related deaths (user ruling, 2026-11-24). IRT has no curated document set that answers these questions reliably. Until one exists, the assistant declines advice questions and attaches the place's published hazard profile (D3 option A in `assistant/ARCHITECTURE.md`).
- `Dependency / trigger`: resume once the assistant reliably chooses metrics and asks clarifying questions under the 2026-11-24 direction, and a curated document set has been assembled and reviewed.
- `Done when`:
  - A versioned, curated set of official documents (national and state action plans, advisories, district orders) is recorded with publisher, date, scope and review status.
  - The assistant selects guidance relevant to the user's situation and question, such as hazard, place, sector and the role of the person asking. Generic lists do not qualify.
  - Every guidance statement is quoted or closely paraphrased from a cited document, with the section and date. The assistant adds no actions, owners or measures that the source does not contain.
  - Guidance is presented separately from IRT data findings, and the answer states when a document is outdated or does not cover the place.
  - Evaluation questions cover relevance, citation accuracy, refusal when no source applies, and separation from data findings.

### BL-0046 — Ask IRT: charts chosen for the question and drawn by code from tool results
- `Area`: Ask IRT, data visualisation
- `Status (2026-12-30)`: built for the CLI in CHG-1277..1282: trend, comparison, ranking, two-cutoff screen and profile charts as text bars and seaborn images, one chart per charted result (merged where results share measures, at most three), shown to the persona simulators and graded by the judges (rubric v2). Still open: a profile chart drawn for a sea-level question it cannot show (persona PD-06; inkling judged it not appropriate in 2 of 3 runs); labels overlap when screen points cluster; profile bars start at zero, so small temperature changes look flat.
- `Why deferred`: user request, 2026-12-27: the assistant should make the visualisation a situation needs, enough to answer it and no more. Today replies are text and tables only. Phase 1 (reliability of numbers, declines and explanations) comes first.
- `Dependency / trigger`: CLI only for now (user, 2026-12-28); design and decisions in [`assistant/design_charts_cli.md`](../assistant/design_charts_cli.md) (CHG-1276): code picks the chart from the tool, inline text charts plus optional seaborn images (300-dpi PNG or PDF). seaborn-base installed in `irt` (2026-12-28).
- `Done when`:
  - The model decides whether a chart helps and picks one from a small fixed set tied to the question type: a period trend with both scenarios and the model spread (`change_over_time`), places side by side against 1990-2010 (`compare_places`), a ranked bar with the asked place marked (`rank_places`), two measures against the user's cutoffs (`screen_places`), a profile of changes from 1990-2010 (`place_profile`), and a map of a ranking where the interface can show one.
  - Code draws every chart from the tool results of the turn, never from numbers the model writes (AE-02, AE-14). Model text on a chart (title, caption) passes the reply checks (CHG-1240 pattern).
  - Each chart carries the disclosures of the result it draws: units, scenario words, periods as years, median or mean of the models, "not observations", direction for lower-is-more-hazard measures; snapshot and sea-level measures are never drawn as 1990-2010 trends.
  - Code refuses charts that would mislead or add nothing (a single value, too many bars to read, a trend from one period) and says why; the default is at most one chart per reply, beside the table.
  - Charts are accessible: a text description written by code from the same data, colour-blind-safe palettes, readable on a phone.
  - Evaluation: persona traits that ask for or would benefit from a chart; a judge item "chart appropriate and sufficient"; a code check that every plotted value equals a tool value.

## Icebox

- No items recorded yet.
