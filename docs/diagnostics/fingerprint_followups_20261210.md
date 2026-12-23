# Fingerprint follow-ups (R-3 item 7): WBGT coastal blanks and block-level crowding

**Status:** read-only check, 2026-12-10, at `add_flood_depth@294145f` (working tree dirty with
unrelated assistant edits; nothing in code, config or data was changed). Follows
[product_direction.md](../product_direction.md) §7 R-3 item (7) and
[fingerprint_analysis.md](../fingerprint_analysis.md).

**Data read:** `IRT_DATA_DIR/processed_optimised/metrics/<slug>/masters/admin/{district,block}/`
(784 districts, 7,137 blocks), median-of-models columns. Scripts and raw outputs:
`/tmp/claude-1000/s/846081056888/scratchpad/fingerprint_blocks/` (`wbgt_blanks.py`,
`wbgt_cols.py`, `wbgt_reason.py`, `wbgt_sets.py`, `fp_blocks.py`, `fp_outliers.py`,
`fp_beyond_sens.py`; `out_*.txt`, `results_{block,district}.json`, `wbgt_blank_{districts,blocks}.csv`).

**Graph note:** `graphify query` was tried for "which module writes unit_support.csv" and
returned an unhelpful node dump, with a schema warning (pre-#1504 node-ID scheme). The source was
then located by exact-literal text search (`coverage_below_gate`, `unit_support.csv`).

VERIFIED = measured from published data or read in a repo file this session. INFERRED = my reading.

---

## 1. Why outdoor WBGT is blank for 31 coastal districts

### 1.1 What is blank (VERIFIED)

- **Metrics:** all five `wbgt_outdoor_route_b_*` slugs (annual mean, annual max, days ≥ 28/30/32 °C)
  **and** all four shade slugs `wbgt_shade_stull_*` (annual mean, days ≥ 28/30/32 °C). The blank
  set is identical across all nine slugs at both levels.
- **Scenarios and periods:** every published column — historical 1990-2010 and SSP2-4.5/SSP5-8.5
  2020-2040, 2040-2060, 2060-2080, for both `mean` and `median`. `n_models` is 0 for these rows
  (18 elsewhere). The units are present in the masters (full roster), with values missing.
- **Districts: 31 of 784.** Andaman & Nicobar (Nicobars, North and Middle Andaman, South
  Andamans); Andhra Pradesh (Anakapalli, Konaseema, Krishna, Visakhapatanam); DNH&DD (Diu); Goa
  (South Goa); Gujarat (Anand, Devbhumi Dwarka, Gir Somnath, Surat); Karnataka (Udupi); Kerala
  (Alappuzha, Ernakulam, Kasaragod, Kozhikode, Thiruvananthapuram); Lakshadweep; Maharashtra
  (Palghar); Odisha (Bhadrak, Jagatsinghapur, Puri); Puducherry (Pondicherry, Yanam); Tamil Nadu
  (Chengalpattu, Chennai, Mayiladuthurai, Thiruvallur); West Bengal (Medinipur East).
- **Blocks: 138 of 7,137** in 13 states/UTs (AP 24, Kerala 21, Gujarat 18, Tamil Nadu 16, Odisha
  13, Lakshadweep 10, A&N 9, Karnataka 6, Maharashtra 6, Puducherry 5, West Bengal 5, Goa 4,
  DNH&DD 1). Full list: `wbgt_blank_blocks.csv`.
- **District and block blanks do not nest.** Only 83 of the 138 blank blocks lie in blank
  districts; 55 lie in districts that have a value (e.g. Spsr Nellore 4, Srikakulam 4, Ganjam 4,
  Baleshwar 3, Thrissur 3). Conversely a blank district can have blocks with values (Surat
  district is blank, only 1 of its blocks is). A user switching level will see the blank move.
- **Whole territories:** Andaman & Nicobar and Lakshadweep have no value at any unit (0 of 12 and
  0 of 11 units). 13 blocks have 0 % coverage (10 Lakshadweep blocks, Car Nicobar, Nancowrie,
  Pondicherry block).
- The masters carry the reason: `exclusion_reason` =
  `coverage_below_gate_reference_support_dominant` for all 31 districts and 134 blocks,
  `coverage_below_gate_grid_gap_dominant` for 4 Lakshadweep blocks (Andrott, Bitra, Chetlat,
  Kiltan); `support_coverage` for blank units runs 0.00-0.949; the lowest value among units with a
  value is 0.956.

### 1.2 Cause (VERIFIED from code and docs)

A two-stage support gate in `tools/diagnostics/wbgt_route_b_run.py::run`:

```python
valid = (support >= .50) & np.isfinite(reference).all(axis=0) & np.isfinite(hist["shade"]).all(axis=0)
coverage = areas[:, valid].sum(axis=1) / units.whole_area_m2.to_numpy()
units["eligible"] = coverage >= .95
```

1. **Cell gate:** a 0.25° NEX cell is used only if at least 50 % of it is covered by valid
   UHE-Daily reference pixels (the minimum over all 1985-2014 days). UHE-Daily (0.05°, the QDM
   reference for both shade and outdoor WBGT) has no data over sea, so sea-edge cells holding real
   coastal land carry 8-52 % valid reference and fail (e.g. Chennai cell 13.125N 80.375E: 0.28,
   38 % of the district; Surat sea-edge cells 0.48 fail, 0.52 pass).
2. **Unit gate:** a district/block is published only if eligible cells cover ≥ 95 % of its land
   area (`UNIT_COVERAGE_GATE = 0.95` in `tools/pipeline/publish_route_b_outdoor.py`, "kept at 0.95
   for this release by explicit user ruling"). Chennai retains 0.601, Visakhapatanam 0.921,
   Surat 0.927, Thiruvananthapuram 0.948, Ernakulam 0.949.

Shade WBGT reads the same Route B QDM cache and the same gate
(`build_carbonplan_shade_release.py` refuses a gate different from Route B's), so it has the same
blanks.

Ruled out, per `docs/diagnostics/wbgt_outdoor_route_b_national/COVERAGE_VERIFICATION.md`
(CHG-0668): not a sea-inflated denominator (polygon area tracks published land area), not grid
coverage (mean grid gap 0.028 vs reference gap 0.306; reference dominates in 165 of 169 units),
not elevation (Lakshadweep is the one true geometry case: grid fraction 0.679, retained 0.000).
The gate in `run` uses only reference support, finite reference and finite historical shade
values, so the solar adjustment and the model inputs do not enter it (VERIFIED from the code); the
published reasons are all coverage reasons, none an overlap exclusion. The QDM reference (UHE-Daily)
coverage at the coast is the cause.

### 1.3 Intended and documented? (VERIFIED)

**Yes, intended and documented.**
- `docs/wbgt_outdoor_route_b.md` "Two measured findings that gate publication": 169 of 7,921 units
  (31 districts, 138 blocks) ineligible, coastal and systematic; Chennai, Surat, Ernakulam named.
- `COVERAGE_VERIFICATION.md` §5: the user ruled to keep 0.95 and publish the exclusions honestly
  rather than score coastal cities from their inland part. `ISLAND_EXCLUSION.md` covers the islands.
- `README.md` (Shade WBGT section): "Units whose area coverage falls below the 0.95 gate show no
  value, with the reason given." `MANIFEST.md` (publish_route_b_outdoor row) says the three reason
  columns travel in the master.
- Gaps: the README's outdoor Route B paragraph still describes Route B as a diagnostic programme and
  does not repeat the coastal gate; the Technical Guidance Note §5.4 does not mention the coastal
  exclusion; `tools/README.md` has no mention.

### 1.4 Are users told? (VERIFIED for the repo's Streamlit app and Ask IRT)

- **Streamlit dashboard: yes.** `analysis/map_enrichment.py` renders the reason into the map
  tooltip ("No data: reference coverage below the required share of this unit's area (60 %
  covered)"); `summarise_missing_selection` explains a fully blank selection (the islands); the
  case-study runtime and `state_summary_view.py` also use the reason.
- **Ask IRT: no.** `PROFILE_BLANK_NOTES` has only sea level; `PROFILE_ROW_NOTES` only the dry-spell
  caveat. Nothing in `india_resilience_tool/assistant/` reads `exclusion_reason` or
  `support_coverage`. For Chennai the profile's "Outdoor heat stress" row falls into
  `operations.headline_profile`'s generic gaps note: "No published value for this place: Outdoor
  heat stress (…)", with no reason. A ranking only says "N of M blocks have no value and are
  excluded."
- **Vendor web app:** not checked (INFERRED: the reason columns are in the masters it receives, so it
  can show them; whether it does is unknown).

### 1.5 Relevance to the fingerprint (INFERRED)

R-3 (6) makes extreme heat days the default heat column; outdoor WBGT appears only on demand and in
sector lenses (the Industrial example uses outdoor WBGT days ≥ 30 °C). So the blanks hit the
Industrial lens, the profile headline "Outdoor heat stress", and any coastal plant portfolio
(Chennai, Surat, Visakhapatanam, Ernakulam are industrial sites). A blank cell must carry the reason,
or it reads as "no hazard".

---

## 2. Block-level band crowding on the R-3 scale

Scale: fixed 1990-2010 quintile breaks over **all 7,137 blocks**, futures placed on them; top band =
band 5 (includes beyond); "beyond" = worse than the worst 1990-2010 block. Aridity oriented so band 5
is driest. The same script re-run on districts reproduces every district figure in
`fingerprint_analysis.md` §4.2-4.6 (e.g. days ≥ 35 °C top 47/55/54/67 %, beyond 2/3/3/13 %).

### 2.1 Baseline crowding (VERIFIED)

**No crowding at block level:** every metric splits exactly 20/20/20/20/20 at 1990-2010. Zero ties
do not reach a break: zero shares are 3.3 % (days ≥ 35 °C), 5.5 % (warm nights), 2.9 % (WBGT),
14.5 % (cold nights, versus 7.3 % for districts); none exceeds 20 %, so the first break sits above
zero. Block breaks: days ≥ 35 °C 25 / 78 / 96 / 111 days (districts 4 / 70 / 95 / 109); warm
nights 31 / 65 / 98 / 123; wet-bulb max 25.2 / 26.5 / 27.6 / 28.2 °C; WBGT ≥ 30 °C 97 / 150 /
177 / 197 days (6,999 blocks); Rx5day 127 / 140 / 150 / 167 mm; CDD 64 / 81 / 95 / 107 days;
cold nights 0.1 / 9 / 32 / 61; P/PET 0.89 / 0.71 / 0.57 / 0.47.

### 2.2 Futures: top band (beyond) and blocks moving up ≥ 1 band (VERIFIED)

Cells: **block** top % (beyond %) · up ≥ 1 % — with the district value in brackets after a slash.

| Metric | SSP2-4.5 2040-60 | SSP2-4.5 2060-80 | SSP5-8.5 2040-60 | SSP5-8.5 2060-80 |
|---|---|---|---|---|
| Days ≥ 35 °C | 50 (1.2) · 55 / [47 (1.9) · 50] | 59 (2.3) · 63 / [55 (3.3) · 57] | 57 (1.9) · 62 / [54 (2.8) · 57] | 74 (9.4) · 70 / [67 (13.1) · 67] |
| Warm nights > 25 °C | 58 (**0.0**) · 66 / [54 (3.8) · 63] | 66 (**0.0**) · 69 / [63 (7.4) · 67] | 65 (**0.0**) · 69 / [62 (7.1) · 67] | 81 (**0.0**) · 71 / [77 (16.2) · 70] |
| Wet-bulb annual max | 53 (37) · 71 / [49 (31) · 68] | 61 (46) · 73 / [57 (41) · 71] | 60 (46) · 72 / [56 (40) · 71] | 77 (65) · 75 / [74 (61) · 73] |
| Outdoor WBGT ≥ 30 °C | 49 (5.1) · 60 / [43 (3.3) · 52] | 59 (10.1) · 66 / [53 (6.5) · 61] | 57 (8.9) · 65 / [51 (6.1) · 60] | 71 (19.1) · 69 / [65 (13.7) · 67] |
| Rx5day | 32 (0.1) · 56 / [30 (0.3) · 52] | 42 (0.1) · 67 / [38 (0.4) · 64] | 36 (0.1) · 62 / [32 (0.3) · 59] | 49 (0.2) · 72 / [43 (0.8) · 69] |
| Longest dry spell | 19 (0) · 5 / [19 (0) · 5] | 20 (0) · 8 / [19 (0) · 6] | 20 (0) · 8 / [20 (0) · 6] | 18 (0) · 4 / [19 (0) · 3] |
| Cold nights (top = coldest) | 10 · 0 (46 % down) / [12 · 0 (43 % down)] | 9 · 0 (59 % down) / [11 · 0 (57 % down)] | 9 · 0 (58 % down) / [11 · 0 (56 % down)] | 7 · 0 (71 % down) / [7 · 0 (71 % down)] |
| Aridity (top = driest) | 13 · 0.2 (24 % down) / [13 · 0.3 (18 % down)] | 11 · 0.7 (38 % down) / [10 · 0.4 (31 % down)] | 10 · 0.4 (34 % down) / [10 · 0.3 (28 % down)] | 9 · 0 (48 % down) / [9 · 0 (39 % down)] |

Hazards of seven (days ≥ 35, warm nights, wet-bulb, WBGT, Rx5day, CDD, cold nights) in the top band
per unit; WBGT-blank units count six:

| Selection | Blocks: mean · none · ≥ 4 | Districts: mean · none · ≥ 4 |
|---|---|---|
| 1990-2010 | 1.40 · 23 % · 3 % | 1.39 · 24 % · 5 % |
| SSP2-4.5 2040-2060 | 2.69 · 10 % · 34 % | 2.52 · 10 % · 28 % |
| SSP2-4.5 2060-2080 | 3.15 · 6 % · 49 % | 2.93 · 7 % · 40 % |
| SSP5-8.5 2040-2060 | 3.04 · 6 % · 45 % | 2.83 · 7 % · 38 % |
| SSP5-8.5 2060-2080 | 3.75 · 2 % · 69 % | 3.49 · 3 % · 62 % |

### 2.3 What differs from districts (VERIFIED numbers; reading INFERRED)

1. **Blocks saturate a little more than districts**: top band +3 to +7 points for the four warming
   heat metrics and Rx5day, and up ≥ 1 band +2 to +8 points. INFERRED: block breaks are computed
   over many small, often hotter and more humid lowland blocks, so the upper breaks sit closer to
   the bulk of future values; the pattern is the same, not a new failure.
2. **The 'beyond' band is set by one unit, and at block level that unit can be an outlier.** For
   warm nights the 1990-2010 block maximum is **365 nights (Kalpeni, Lakshadweep)**, with
   Nancowrie and Car Nicobar at 363; the mainland maximum is 211. So 'beyond' is **0 % of blocks
   in every future** (districts 4-16 %). Using the mainland maximum gives 4 / 10 / 10 / 21 %; using
   the all-block 99th percentile gives 12 / 18 / 17 / 33 %. For other metrics the block maximum is a
   plausible extreme (Jaisalmer Sam for days ≥ 35 °C, East Khasi Hills for Rx5day, Medinipur East
   for wet-bulb, Ramanathapuram/Sivaganga for WBGT) and beyond shares are close to districts
   (lower for days ≥ 35 °C and Rx5day, higher for wet-bulb and WBGT).
3. **Wet-bulb 'beyond' is large at both levels** (37-65 % of blocks): the top band is about 0.8 °C
   wide (28.2-29.0 °C), so most future values pass the worst baseline block.
4. **Falling hazards fall slightly more at block level** (cold nights down a band 46-71 %, aridity
   24-48 % wetter), and dry spell barely moves at either level.
5. **Unit counts differ by metric** at block level: WBGT 6,999 (138 blank), aridity 7,127
   (10 Lakshadweep blocks blank), Rx5day and CDD 7,136 (Kiltan blank).

Not measured here: the model-agreement mark (R-3 (4)) at block level, which needs
`yearly_models`.

---

## 3. Decisions for the user

1. **Ask IRT disclosure for the WBGT blank.** Add a `PROFILE_BLANK_NOTES` entry for
   `wbgt_outdoor_route_b_days_ge_30` (proposed plain wording: "not available here: the reference
   data used to correct the models does not cover enough of this coastal area"), or, better, read
   the unit's `exclusion_reason`/`support_coverage` so the note is only shown when that is the
   reason. Same question for the fingerprint table cell.
2. **Definition of the 'beyond the 1990-2010 range' edge at block level.** As ruled ("worse than the
   worst 1990-2010 unit") it is unreachable for warm nights because of three island blocks. Options:
   (a) keep the maximum and accept 0 % for warm nights; (b) maximum over mainland units; (c) a high
   percentile (e.g. 99th) of the 1990-2010 units; (d) separate breaks for the island UTs. This is a
   method choice (ruling 2) and should be stated in the method note whichever is chosen.
3. **Level switching.** District and block blanks do not nest (55 blank blocks in districts with a
   value; Surat district blank with 1 blank block); a fingerprint built at block level and one built
   at district level will show different WBGT gaps for the same place. Decide whether the J1/J2
   table uses block values only (the sites' level), which avoids most of this.
4. **Docs (optional):** the README outdoor Route B paragraph and the Technical Guidance Note §5.4 do
   not state the coastal exclusion; the shade paragraph does.
