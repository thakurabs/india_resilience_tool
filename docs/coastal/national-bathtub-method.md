# National coastal inundation: static method and Paradip calibration — CHG-0810/0811

**Date:** 6 November 2026. **Starting snapshot:** `add_flood_depth@fcd372d`.

> **Method change, 10 November 2026 (CHG-0819; user ruling).** The national map now
> uses **Climate Central's published method**: a connected "bathtub" with **no inland
> drop** (Kulp & Strauss 2019; Coastal Risk Screening Tool with "exclude areas isolated
> by higher land"). Every land cell below the design water level and connected to the
> sea through lower land or open water floods. The 0.2 m/km drop described below
> (step 4 and the Paradip calibration) is **retired**: it rested on one site and one
> model, with no observations, and it is hard to defend for sea-level rise and
> frequent floods. The two water levels are unchanged: **lower** = COAST-RP 100-year +
> AR6 median sea-level rise (exactly Climate Central's 100-year setting), **upper** =
> lower + INCOIS gap. The sections below are kept as the record of how the drop was
> derived; see [national-run.md](national-run.md) for the comparison that led here.

> **Method correction, 22 November 2026 (CHG-0956; user ruling, option A).** v4 gave
> every land cell the **highest** water surface that could reach it. With no inland
> drop, that let the higher yearly and 100-year levels at the head of the Bay of
> Bengal (3.2–3.3 m above the geoid at Balasore and Chandbali) spread through
> connected low land onto deltas whose own coast is at 2.1–2.3 m (Mahanadi). Measured
> on v4: land at or above its own nearest-point level but flooded was 21.5% of the
> yearly-high-water extent and 10.6% of the lower estimate nationally (Odisha 22% /
> 20%). Kulp & Strauss (2019, Methods, "Vertical datum conversion" and "Exposure
> analysis") do not do this: elevations are taken above the **local** high-tide line,
> each flood surface is one height above that local line, isolated areas are removed by
> connected-components analysis, and each administrative unit's water height is
> interpolated locally. From CHG-0956 the national run (`flood_mode: local_level`)
> judges **every cell against its own nearest COAST-RP point's level**: it floods if it
> is below that level and connected to the sea through cells that are each below their
> own level (or open water). Depth = own level − ground. A one-tile check on the
> Mahanadi delta (N20E086) shrinks the flooded area by 18–32%; no cell floods that the
> old mode left dry. The old mode stays available as `flood_mode: max_surface`.

> **Smooth local levels, 23 November 2026 (CHG-0957; user ruling).** Taking each cell's
> level from its single nearest COAST-RP point (v5) drew straight lines across the
> maps: the level jumped by up to 1.8 m at the border between two points' areas (worst
> where two Hooghly-estuary points meet the open coast). Each cell's level is now a
> smooth blend of all points within 1° (about 110 km), each point's weight
> ((R − d)/(R d))² falling to zero at 1°, plus a weak (×0.01) blend out to 2° so that
> inland cells far from any point (Kutch, the Rann) are also smooth; only beyond 2° does
> a cell take its nearest point (`local_level_interp: shepard`). Weights are computed on
> a 300 m grid and filled in bilinearly. Kulp & Strauss (2019) likewise interpolate
> from nearby points. Checked on all 96 tiles: largest step between neighbouring cells
> 3 mm, no visible steps (v5: up to 1.8 m and about 7,000 visible step cells); flooded
> area within 1–3% of v5 except yearly high water around Kolkata. Compared with
> Climate Central (per-tile check), the choice of blending moves people at the annual
> level by under 2 M and regional areas by under 2%.

> **Hooghly estuary points left out, 23 November 2026 (CHG-0959; user ruling).** COAST-RP
> points 18310 and 18312 lie inside the Hooghly estuary. Their yearly level (1.42 m above
> mean sea level) is 1.15 m below the highest tide INCOIS gives at Diamond Harbour
> (2.57 m): the global tide model behind COAST-RP does not resolve the funnel-shaped
> estuary, where the tide grows as it moves upstream. Their mean-sea-level offsets
> (0.43 and 0.65 m) are also well below the open coast's (about 0.9 m). Their 100-year
> levels (3.0–3.2 m) are in line with the coast, so the change matters mainly for the
> yearly-high-water extent around Kolkata. Both points stay in `levels.csv`, flagged
> `excluded` with the reason, but set no water level; the open-coast points around Sagar
> Island do (spec `exclude_points`).

> **Terrain checked against ICESat-2; sensitivity run, 24 November 2026 (CHG-0958, CHG-0960,
> CHG-0961).** DeltaDTM, five other terrain models and our mean-sea-level offsets were scored against
> GLL_DTM v2 (ICESat-2 lidar, ~1 km, heights above mean sea level) in six coastal regions:
> `evidence/dem_test_20261124/`. DeltaDTM with our offsets is the most accurate (52% of lowland cells
> within 0.5 m; Climate Central's CoastalDEM 38%), so it stays. Our ground sits too high in the
> Cauvery delta (+1.2 m), on the Kerala coast (+0.65 m) and over the Kutch creeks and Great Rann salt
> flats (+0.5 to +1.0 m, radar terrain bias, not a sea-level error: the open Gulf of Kutch shore matches
> the lidar), and slightly low in Odisha (−0.27 m). Switching the offset source to DTU-UH22 was tested
> and rejected (CHG-0962: the lidar favours our offsets on six of seven coast segments; satellite water
> observations favour it only marginally in Kutch). A sensitivity run lowers or raises DeltaDTM by a
> smoothed lidar-based correction field (`national_india_terrain_sensitivity.yml`); it shows how much
> the extents depend on these terrain biases and is not the main result.

## Why the direction changed

The goal is a broad, scientifically defensible picture of possible future
coastal flooding at the 100-year level, for the whole Indian coast. It is not
an accurate flood forecast.

The SFINCS campaign at Paradip (CHG-0799–0807, 26 runs) showed that the answer
depends far more on the inputs than on the flood model:

| What changed | Effect on RP100 flooded area |
|---|---:|
| Finer solver grid, same inputs | about +3% |
| Larger model domain (32 → 40 km, high level) | about −1% |
| Assumed channel-bed depth (2 vs 10 m) | about 3× |
| Water level (1.53 vs 2.5 m) | about 6× |
| Terrain (GEDTM30 vs DeltaDTM) | about 5× |

Refining the hydrodynamic model further would not narrow those ranges, and
setting up SFINCS separately for every estuary does not scale to 7,500 km of
coast. On 6 November 2026 the user ruled:

1. Produce the national map with a simple, published static method. SFINCS
   becomes the calibration benchmark only.
2. Show two bounding water levels instead of one central value (chosen after
   the Phase 0 comparison below).
3. Rainfall and river flooding are handled as a co-exposure flag with the
   existing riverine layer (`jrc_flood_depth_rp100`), not a combined depth.

The rejected SFINCS case `delta_rp100_32km` stays rejected and documented. It
is not being investigated further because it cannot change the national answer.

## The method

Implemented in `tools/coastal/bathtub.py`.

1. **Sea water starts at the ocean.** Every ocean cell gets the design water level.
2. **Water spreads only to connected cells.** It moves cell to cell (four
   neighbours, no diagonal leaks) and only into a cell whose ground is below the
   local water surface. Low land behind a ridge stays dry unless a creek or river
   reaches it.
3. **Creeks, rivers and lagoons carry water inland.** Open-water cells always
   pass water once it reaches them.
4. **(Retired 10 November 2026, CHG-0819: the national map uses no drop.)** **The water surface drops with distance.** The surface falls by a fixed
   amount per km travelled. A real storm tide lasts hours, not forever, so it
   cannot fill everything below its peak. A plain bathtub, without this drop,
   overstates flooding two to three times at Paradip (see below).
5. **Depth** is water surface minus ground on land. Dry land is 0. Open water
   and unknown cells are left empty.

Global studies use the same family of methods ("connected bathtub" with
water-level attenuation), for example Climate Central's coastal maps and
Vafeidis et al. (2019). The drop rate here is fitted to SFINCS rather than
borrowed from those studies.

## Phase 0 feasibility — CHG-0810

Evidence: `evidence/national_phase0_20261106/`.

- **Terrain:** DeltaDTM v1.1. The archive's file list was read with about 1 MB of
  partial downloads. **87 tiles (about 0.9 GB) cover the mainland coast**, plus
  5 tiny Lakshadweep tiles. 28 more tiles touch India but lie far inland and are
  not needed (`deltadtm_india_tiles.csv`).
- **Storm tide:** COAST-RP has **270 points within 15 km of the Indian coast**,
  typically 22 km apart (`coast_rp_india.csv`). **There is no point near
  Lakshadweep**; the nearest is 150 km away in open ocean.
- **Second source:** INCOIS technical report ESSO-INCOIS-OMDA-TR-04(2025),
  Table 1, gives 100-year extreme sea levels at 11 tide gauges.

INCOIS is higher than COAST-RP at every gauge (`forcing_comparison.csv`):

| Gauge | INCOIS 100-yr, m | COAST-RP RP100, m | Gap, m |
|---|---:|---:|---:|
| Bhavnagar | 6.88 | 4.42 | +2.46 |
| Mumbai | 4.22 | 3.03 | +1.19 |
| Mormugao | 2.68 | 1.25 | +1.43 |
| Mangalore | 3.04 | 0.93 | +2.11 |
| Cochin | 1.65 | 0.79 | +0.86 |
| Minicoy (COAST-RP point 150 km away) | 1.62 | 0.62 | +1.00 |
| Chennai | 1.56 | 0.87 | +0.69 |
| Visakhapatnam | 2.18 | 1.12 | +1.06 |
| Paradip | 2.62 | 1.53 | +1.09 |
| Diamond Harbour | 3.79 | 3.00 | +0.79 |
| Port Blair | 1.88 | 1.08 | +0.80 |

The two sources measure different things:

- **COAST-RP** is the 100-year level of tide and storm surge occurring together
  (including synthetic cyclones). It has **no waves**. On the west coast its
  100-year level is barely above its 1-year level, because monsoon waves, which
  drive extremes there, are missing.
- **INCOIS** adds the highest tide to a 100-year surge and a rough wave set-up
  term (0.2 × wave height). Assuming the worst surge always arrives at the
  highest tide makes it a deliberately cautious upper value. It has only 11 gauges.
- **Both are probably low on the north Bay of Bengal cyclone coast.** INCOIS
  states that its Paradip value is much lower than a regional cyclone
  storm-surge study (Sindhu et al. 2011).

## Two bounding water levels

| Estimate | Water level | What it represents |
|---|---|---|
| **Lower** | COAST-RP RP100 + AR6 sea-level rise | Tide and storm surge; no waves |
| **Upper** | Lower + INCOIS gap | Adds wave set-up and a cautious tide + surge sum |

- The gap at each gauge is INCOIS ESL minus its 2020 sea-level term minus the
  nearest COAST-RP RP100. Removing the 2020 term stops AR6 sea-level rise
  (relative to 1995–2014) from being counted twice. Gauge values are in
  `examples/coastal/incois_esl100_baseline_2025.yml`; a test checks the arithmetic.
- Between gauges, the gap is interpolated by latitude along the same coast (west
  mainland, east mainland). Beyond the last gauge on a coast it is held constant.
  Andaman & Nicobar use Port Blair, and Lakshadweep uses Minicoy.
- Lakshadweep's lower estimate uses the distant COAST-RP point and is flagged.
  That point (index 9804) lies in the Maldives, 147 km from Minicoy; the northern
  islands are nearer to mainland points 230–360 km away. The national run therefore
  places a flagged copy of 9804 on each main island (`proxy_points` in
  `examples/coastal/national_india.yml`; user ruling 7 November 2026, CHG-0813), so
  the sea-level offset and sea-level rise are taken at the islands.
- **Gujarat (replaced by CHG-1254, user ruling 24 December 2026: Mumbai's gap for Saurashtra and Kutch, and a
  measured-tide correction in the Gulf of Khambhat; see [national-run.md](national-run.md)).** Ruling of
  7 November 2026, kept for the record: leave as published, flag it. Latitude
  interpolation gives Bhavnagar's gap (2.38 m, from the funnel-amplified tide of the
  Gulf of Khambhat) to everything north of 21.8°N, so the Saurashtra open coast
  (14 points; 1.9–2.4 m uplift on a COAST-RP 100-year level of about 1.8 m) and the
  Gulf of Kutch (23 points; 2.38 m) also receive it. The upper estimate there is
  likely inflated, as at Mangalore, and this must be stated wherever those results
  are shown.
- Odisha, West Bengal and north Andhra Pradesh will carry a plain-language note
  that even the upper estimate may understate a severe cyclone. No higher number
  is invented.

### Checking the lower estimate — CHG-0816

The lower estimate (COAST-RP) was checked against a second global model and
against measured sea levels. Evidence and a script that reproduces the tables:
`evidence/lower_estimate_check_20261106/`.

**A second global model agrees with COAST-RP.** GTSM-ERA5 (Aleksandrova, Veenstra
& Muis 2025) uses 75 years of real weather (1950–2024) instead of synthetic
cyclones. Its 100-year levels match COAST-RP's or fall slightly lower: Paradip
1.43 m (COAST-RP 1.53), Visakhapatnam 1.08 (1.12), Kochi 0.82 (0.79). Both
models share the same tide-and-surge engine and leave out waves, so the
agreement does not make either more reliable.

**Measured sea levels are higher.** These are UHSLC hourly tide-gauge records
from 2011 onward, with levels above each year's mean:

| Gauge | Typical yearly highest | Highest measured | COAST-RP 100-year | 100-year fitted to measurements | INCOIS 100-year |
|---|---:|---:|---:|---:|---:|
| Visakhapatnam (11 years) | 1.28 m | 1.63 m (2017) | 1.12 m | about 2.0 m | 2.15 m |
| Kochi (10 years) | 0.73 m | 1.10 m (2012) | 0.79 m | about 1.2 m | 1.60 m |

- At both gauges the measured level has already exceeded COAST-RP's "100-year"
  level within about a decade. COAST-RP understates the rare extremes. At Kochi
  it does get the typical yearly high right.
- The 100-year values fitted to measurements fall between our two estimates,
  closer to the upper one. Paradip's gauge-based values, about 3.1–3.6 m (see
  the [Odisha pilot](national-odisha-pilot.md)), sit above both.
- Ten or eleven years are too short for a firm 100-year value; the fitted
  numbers are indicative, with wide uncertainty. Minicoy has only 3 usable years.

**Ruling (user, 6 November 2026): keep the two estimates as they are for now.**
The lower estimate stays COAST-RP. Wherever it is shown, it must be described as
a **model minimum without waves that measured sea levels have already exceeded
at Visakhapatnam and Kochi**, not as a likely outcome. The upper (INCOIS-based)
estimate is closer to the measurements.

## Paradip calibration — CHG-0811

`tools/coastal/bathtub_calibration.py` runs the method on the same native 30 m
terrain the SFINCS runs used, with the same peak water level, and compares
flooded land (depth ≥ 0.10 m) inside the fixed 15 × 15 km reporting square, on
the land SFINCS reported as valid. The fit uses five GEDTM30 water levels. Four
cases are held back: the withheld 2.25 m level, the 40 km domain, and both
DeltaDTM runs. Fifteen drop rates from 0 to 2 m per km were tried.

**The best rate is 0.2 m per km.** At that rate:

| Case | Role | SFINCS, km² | Method, km² | Area difference | Cell agreement (CSI) |
|---|---|---:|---:|---:|---:|
| GEDTM30, RP100 (1.53 m) | fit | 5.34 | 4.40 | −18% | 0.26 |
| GEDTM30, 2.0 m | fit | 19.88 | 17.63 | −11% | 0.61 |
| GEDTM30, 2.5 m | fit | 30.61 | 33.01 | +8% | 0.62 |
| GEDTM30, 3.0 m | fit | 48.69 | 53.67 | +10% | 0.82 |
| GEDTM30, 4.0 m | fit | 70.53 | 75.12 | +7% | 0.86 |
| GEDTM30, 2.25 m | held back | 24.71 | 21.94 | −11% | 0.67 |
| GEDTM30, 4.0 m, 40 km domain | held back | 68.85 | 75.37 | +9% | 0.83 |
| DeltaDTM, RP100, 24 km domain | held back | 27.76 | 22.26 | −20% | 0.59 |
| DeltaDTM, RP100, 40 km domain | held back | 17.62 | 21.89 | +24% | 0.31 |

- Flooded area agrees within **−20% to +24%** in every case, including the
  held-back cases. The DeltaDTM result (22 km²) falls between the two SFINCS
  domain sizes (17.6 and 27.8 km²), which themselves differ by 35%.
- Without the drop (rate 0), the method overstates flooding by **+16% to +231%**.
- Cell-by-cell agreement is good for larger floods (CSI 0.6–0.86) and weak for
  the smallest RP100 flood (0.26). For a few km² of flooding, the method gets
  the amount roughly right but not always the exact cells. That matches the
  broad-picture purpose. It should not be presented as street-level mapping.
- The fit is not sensitive near the optimum: 0.15 and 0.25 m per km score
  almost as well (mean |log area ratio| 0.118 and 0.138 vs 0.110).

### Creeks decide the result: use both water masks

The first calibration run used each terrain product's own water mask (retained
in `evidence/bathtub_calibration_20261106/own_mask/`). GEDTM30 fitted equally
well, but **DeltaDTM under-flooded by about 90%** (1.8 km² vs 17.6–27.8 km²).
DeltaDTM's Copernicus water mask omits about 30,000 open-water cells (about 2%)
that GEDTM30 maps, mostly tidal creeks. Without them, water cannot reach the low
land behind the shoreline. Smoothing the terrain to the SFINCS 200 m grid made
little difference (−16% vs −20%).

**Open water is therefore the union of both products' water masks**: a creek in
either counts. The national run needs the GEDTM30 water mask along the coast as
well as DeltaDTM. It is a global, range-readable file, and the Paradip crop was
0.6 MB. A test guards against losing this.

### Limits of this calibration

- **SFINCS is a benchmark, not the truth.** It is not validated against
  observations either, and its own answer moves 35% with domain size.
- **One site.** Paradip is a low deltaic cyclone coast. The rate may differ on a
  steep or rocky coast, but there flooding is small anyway and the rate matters
  less. A second check site on the west coast would strengthen this. It needs
  the SFINCS environment, which is not currently installed.
- **No observations.** No historical flood extent has been scored.

## National run and Climate Central comparison (CHG-0813)

All coastal states were run on 7 November 2026, and the results were compared with
Climate Central (Kulp & Strauss 2019): see [national-run.md](national-run.md).

## What the national run (CHG-0812/0813) still needs

> **Update (CHG-0812):** items 1, 3, 4 and 5 below are now implemented and tested
> in the [Odisha pilot](national-odisha-pilot.md). Item 1 changed on the way: the
> offset is taken 10–30 km offshore, because the shoreline value is contaminated
> by land. Item 2 uses the published IRT Sea Level Rise layer.

1. **Vertical reference.** DeltaDTM heights are EGM2008 geoid heights; storm-tide
   levels are above mean sea level. At Paradip, mean sea level sits 0.658 m above
   the geoid. This offset varies along the coast and must be sampled at each
   COAST-RP point (DTU21 mean sea surface minus EGM2008), as the SFINCS pilot did
   for one window. Ignoring it would lower every water level by around half a
   metre.
2. **Sea-level rise per point** from AR6 for SSP2-4.5 and SSP5-8.5 in 2030, 2050
   and 2070, plus a no-added-rise baseline.
3. **GEDTM30 water-mask crops** for the coastal tiles.
4. **Runtime.** About 5–7 s per run on a 1,500 × 1,600 cell window at 30 m. A full
   DeltaDTM tile is about six times larger, so roughly 2 × 87 tiles × 7 scenarios
   needs measuring on the Odisha pilot before quoting a national runtime.
5. **Co-exposure flag** joined from `jrc_flood_depth_rp100` at block and district level.

## Reproduce

Run from the repository root with the main `irt` environment. The method needs
numpy, scipy, rasterio, pyproj and yaml, not the SFINCS stack. Inputs are the
native windows already in `scratch/coastal/`; their hashes are in
`evidence/bathtub_calibration_20261106/terrain_inputs.sha256`.

```bash
python -m tools.coastal.bathtub_calibration --spec examples/coastal/bathtub_paradip_calibration.yml --dry-run
python -m tools.coastal.bathtub_calibration --spec examples/coastal/bathtub_paradip_calibration.yml
python -m pytest -q tests/test_coastal_bathtub.py
```

The calibration writes to `scratch/coastal/bathtub_calibration_20261106_union/`
(135 runs, about 15 minutes). The compact results are retained in
`evidence/bathtub_calibration_20261106/`.

## Scratch retention (CHG-0814; nothing deleted)

`scratch/coastal/` (git-ignored, about 1.3 GB on 6 November 2026).

**Keep, as they are needed to re-run the calibration or the national run:**
`domain_native_20261105_v4` (GEDTM30 terrain and water mask), `deltadtm_20261105_v4`,
`pilot_completion_20261103` (COAST-RP global table), `source_qualification_20261103`
(DTU21/EGM2008/AR6 windows), `phase0_20261106`, `bathtub_calibration_20261106_*`.

**Safe to delete on request** (superseded copies, or SFINCS run folders whose
compact outputs are already in `docs/coastal/evidence/`): the empty folders,
`deltadtm_20261105_v3`, `domain_native_20261105`–`_v3`, `paradip_completed_20261103`
and `_v2`, `paradip_grid_attribution_20261103`, `cds_retrieval_20261103` (524 MB of
event time series used only to shape SFINCS hydrographs). The remaining SFINCS model
folders (`paradip_completed_20261103_v3`, `paradip_reference_cases_20261104`,
`paradip_forcing_ladder_20261105`, `paradip_terrain_20261105`, `paradip_domains_20261105`,
`paradip_channel_beds_20261105_v2`) are only needed to re-run SFINCS itself.
