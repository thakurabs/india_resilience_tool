# Which terrain model? Coastal DEMs scored against ICESat-2 lidar heights — CHG-0958

**Date:** 24 November 2026. **Status:** evidence for documentation; nothing published.
**Run used for the water-level offsets:** COAST-RP points and offsets of `national_india_20261122_v5`,
with the Hooghly-estuary points excluded (CHG-0959) and the smooth point blend (CHG-0957).

## What was compared

- **Yardstick:** GLL_DTM v2 (Vernimmen & Hooijer 2022/2023), a 0.01° (~1 km) lowland terrain model built
  only from ICESat-2 satellite lidar (reported error ~0.34 m). Its heights are **above local mean sea
  level**: ICESat-2 heights are moved to the EGM96 geoid and the CNES-CLS mean dynamic topography is
  subtracted, using the nearest sea value on land (Vernimmen et al. 2020, *Remote Sensing* 12:2827,
  sec. 2.5).
- **Terrain models:** DeltaDTM (ours), DiluviumDEM, GEDTM30 and the Copernicus surface model at 30 m
  (averaged into the 1 km cells), and FABDEM and CoastalDEM v2 (Climate Central's terrain) at 1 km as
  supplied in the GLL_DTM v2 data package (Zenodo 7228643).
- **Regions:** Odisha deltas (N20–21 E086), Sundarbans–Kolkata (N21–22 E088), Kutch (N22–23 E069–070),
  Kochi–Alappuzha (N09–10 E076), Cauvery delta (N10–11 E079), Mumbai–south Gujarat (N18–20 E072–073).
- **Cells scored:** GLL valid with at least 3 lidar samples, GLL below 10 m, at least 90% land
  (DeltaDTM water classes excluded), every model valid: about 22,700 cells.

## The test that matters for the flood model

The model floods a cell when DeltaDTM (EGM2008) is below the water level above mean sea level **plus
our mean-sea-level offset** (DTU21 mean sea surface minus EGM2008, blended from the COAST-RP points).
So "DeltaDTM minus our offset" is our ground height above mean sea level, directly comparable with
GLL. The error below therefore combines terrain error and offset error, exactly as they enter the
flood extent. Positive = our ground too high = flooding **understated**.

**Median error of ground height above mean sea level vs ICESat-2 lowland heights (m):**

| Region | DeltaDTM + our offsets | CoastalDEM v2 (Climate Central) | FABDEM | DiluviumDEM† | GEDTM30† | Copernicus surface† |
|---|---:|---:|---:|---:|---:|---:|
| Odisha deltas | −0.27 | −0.61 | −0.25 | −0.24 | +0.15 | +0.15 |
| Sundarbans–Kolkata | **+0.07** | −0.07 | +0.34 | +0.29 | +0.72 | +1.33 |
| Kutch | +0.50 | −0.40 | +0.22 | +0.96 | +0.63 | +0.87 |
| Mumbai–south Gujarat | −0.11 | −0.73 | 0.00 | +0.85 | +0.76 | +2.64 |
| Kochi–Alappuzha | +0.65 | +0.98 | +2.67 | +3.36 | +3.29 | +7.97 |
| Cauvery delta | **+1.18** | +0.51 | +1.35 | +1.03 | +1.38 | +1.54 |
| **All regions: share within ±0.5 m** | **52%** | 38% | 44% | — | — | — |
| **All regions: mean absolute error** | **0.75 m** | 1.01 m | 1.10 m | — | — | — |

† 30 m models placed in the model's frame with our offsets, as for DeltaDTM. Full statistics (mean,
MAE, RMSE, share within 0.5 m, cell counts): `dem_scores_model_frame.csv`.

Share of cells within ±0.5 m by region, DeltaDTM + our offsets: Sundarbans–Kolkata 86%, Odisha 56%,
Kutch 45%, Mumbai–south Gujarat 36%, Kochi–Alappuzha 33%, Cauvery 10%.

## What it shows

1. **DeltaDTM is the best open terrain model tested** for this purpose: smallest error and most cells
   within 0.5 m, ahead of Climate Central's CoastalDEM and FABDEM; DiluviumDEM, GEDTM30 and the
   Copernicus surface model are clearly worse (trees and buildings left in, worst in Kerala and
   Mumbai). It also follows the shape of the lowland best (earlier offset-free scoring: 58% within
   0.5 m, correlation 0.89). Caveat: DeltaDTM was itself corrected with ICESat-2 heights, so this
   yardstick is not fully independent of it.
2. **Climate Central's terrain sits lower than ours** by 0.35–0.9 m in Odisha, Kutch, Mumbai and the
   Cauvery delta, and is *too low* against the lidar in Odisha (−0.61), Kutch (−0.40) and Mumbai
   (−0.73). This is the most likely main reason their maps flood more than ours and count more people.
3. **Where our ground is off:**
   - **Cauvery delta (+1.18 m) and Kochi–Alappuzha (+0.65 m):** most likely tree and crop cover
     (coconut, plantations) left in DeltaDTM; flooding is understated there.
   - **Kutch (+0.50 m):** consistent with the earlier flag that our Kutch/Khambhat mean-sea-level
     offsets (0.15–0.21 m) are too low; flooding is probably understated (CHG-0960 checks this).
   - **Odisha (−0.27 m):** ground slightly low; flooding slightly overstated.
   - **Sundarbans–Kolkata (+0.07 m):** close to the lidar once the Hooghly-estuary points are excluded
     (with them, +0.28 m).

## Mean-sea-level offsets checked (CHG-0960)

Our offset (mean sea level above the EGM2008 geoid) is the DTU21 mean sea surface minus EGM2008,
median over sea cells 10–30 km from each COAST-RP point. Compared with DTU's two published mean
dynamic topographies (DTU22, and DTU-UH22, which adds in-situ data; same 10–30 km sampling) and with
the offset implied by ICESat-2 lowland heights on bare ground (DeltaDTM − GLL where the Copernicus
surface model is within 0.3 m of DeltaDTM, i.e. little vegetation or building):

| Coast segment | Points | Ours (m) | DTU22 MDT | DTU-UH22 MDT | Implied by ICESat-2 (bare cells) |
|---|---:|---:|---:|---:|---|
| Kutch / Gulf of Kutch | 24 | **0.29** | 0.69 | 0.64 | **0.79** (1,957 cells; ours there 0.26) |
| Gulf of Khambhat | 23 | 0.46 | 0.69 | 0.66 | — |
| Mumbai–Konkan | 21 | 0.58 | 0.75 | 0.80 | 0.06 (98 cells, mostly urban: unreliable) |
| Kerala | 17 | 0.77 | 0.80 | 0.80 | 0.83 (58 cells) |
| Tamil Nadu (incl. Palk Bay) | 42 | 0.78 | 0.91 | 0.88 | — (Cauvery 1.86: vegetation not removed, filter fails) |
| Andhra Pradesh | 39 | 0.87 | 0.93 | 0.94 | — |
| Odisha | 23 | 0.83 | 0.97 | 1.00 | 0.56 (1,398 cells) |
| West Bengal | 10 | 0.90 | 1.03 | 1.04 | 0.97 (646 cells) |

- **Kutch, first reading (superseded):** the regional median suggested our Kutch offset was 0.35–0.5 m
  too low. Split by sub-area it is not a sea-level error:

  | Part of Kutch (bare cells, 0.1–0.5 m thresholds) | Implied by DeltaDTM / Copernicus | Ours | DTU-UH22 |
  |---|---:|---:|---:|
  | Gulf of Kutch south shore (open sea) | 0.25–0.34 | 0.24–0.31 | 0.63 |
  | Kutch mainland and creeks | 0.54–0.73 | 0.21–0.22 | 0.63 |
  | Great Rann edge (salt flats) | 0.90–1.12 | 0.26–0.27 | 0.65 |

  On the open shore our offset matches the lidar. Mean sea level cannot change by 0.6 m over 100 km, so
  the rise inland is radar terrain (Copernicus and DeltaDTM) reading too high over the salt flats and
  creeks; it is handled as terrain (CHG-0961), not by changing the offset.
- Elsewhere our offsets are 0.03–0.17 m below the DTU MDTs, a small, fairly uniform difference
  (geoid and filtering choices).
- **Whole coast (21,399 bare cells), median gap lidar-implied minus offset:** ours / DTU-UH22 —
  Kutch +0.51 / **+0.14**; Gulf of Khambhat **−0.07** / −0.32; Mumbai–Konkan–Goa **−0.30** / −0.55;
  Andhra **−0.38** / −0.41; Odisha **−0.31** / −0.52; West Bengal **+0.04** / −0.10; Kerala (11 cells)
  +0.10 / −0.21; Tamil Nadu inconclusive (crop cover). Ours is closer on six of seven segments with
  evidence (`implied_by_segment.csv`).
- **Satellite water observations** (JRC Global Surface Water, yearly-high-water extent vs land seen
  wet in 5–95% of observations, Rann excluded; critical success index, ours / DTU-UH22): Kutch 0.49 /
  0.52, Gulf of Khambhat 0.11 / 0.12, Andhra 0.18 / 0.17, Odisha 0.08 / 0.07, Kerala 0.32 / 0.28,
  Cauvery 0.30 / 0.25, Mumbai 0.06 / 0.06, West Bengal 0.02 / 0.02 (`gsw_test.csv`). In West Bengal,
  Odisha and Mumbai more than 70–90% of the land flooded at yearly high water has never been seen wet:
  embankments and polders, which the method does not represent.
- **Ruling (CHG-0962, 24 November 2026): no change to the offset source.**
- Files: `offset_check.py`, `offset_check_segments.csv`, `offset_check_implied.csv`,
  `offset_check_points.csv`, `offset_impact.py`, `implied_by_segment.csv`, `gsw_test.py`, `gsw_test.csv`.

## Terrain sensitivity field (CHG-0961)

`tools/coastal/build_terrain_adjustment.py` turns the residual (DeltaDTM − our offset − GLL, lowland
cells) into a smooth correction (5 km gap-tolerant Gaussian, faded to zero where lidar is thin):
324,039 cells; 90% between −0.35 and +1.19 m (`terrain_adjustment_gll_v1.json`, preview
`terrain_adjustment_gll_v1.png`: ground lowered by 1–1.5 m in the Cauvery delta, on the Kerala coast
and at the Great Rann edge; raised by about 1 m along the Puri–Chilika shore). Used only in the
sensitivity run `examples/coastal/national_india_terrain_sensitivity.yml`.

**Result (run `national_india_20261124_v6_terrain`, 24 November 2026):** lower estimate today +4%
nationally (29,856 against v6's 28,669 km²), but by state from −45% (Andhra Pradesh) to +146%
(Puducherry) (`terrain_sensitivity_districts.csv`). Against JRC Global Surface Water it agrees less
well than v6 almost everywhere (`gsw_test_runs.py`, `gsw_test_runs.csv`), so it is reported as a
range only, not adopted. Repeated on v8 settings on 25 December 2026 (CHG-1259): `../national_india_20261225_v8_terrain/`.

## Caveats

- GLL_DTM is ~1 km; it checks the average height of lowland cells, not 30 m detail or embankments.
- Our offsets are DTU21 mean sea surface minus EGM2008; GLL uses CNES-CLS mean dynamic topography.
  Part of a regional error may be a difference between these two sea-level products, not terrain.
- CoastalDEM v2 and FABDEM are compared as supplied in the GLL package (assumed referenced like GLL).
- An earlier pass of this test wrongly treated GLL as EGM96 geoid heights and "corrected" them to
  EGM2008; that pass is superseded (the paper's section 2.5 settles the reference).

## Files

- `score_dems.py`: builds per-cell errors for every model (inputs in git-ignored `scratch/`).
- `model_frame_error.py`: puts the errors in the flood model's frame (minus our offsets) and writes
  `dem_scores_model_frame.csv`.
- `dem_scores_vs_gll_as_delivered.csv`: raw DEM − GLL, before removing our offsets.

## Sources

- Vernimmen, Hooijer et al. (2020), *New ICESat-2 satellite LiDAR data allow first global lowland DTM
  suitable for accurate coastal flood risk assessment*, Remote Sensing 12:2827.
- Vernimmen & Hooijer (2023), Earth's Future 10:e2022EF002880; data: Zenodo 7228643 (CC BY 4.0).
- Andersen et al., DTU22 MDT and DTU-UH22 MDT, https://ftp.space.dtu.dk/pub/DTU22/MDT/.
- Pronk et al. (2024), *DeltaDTM: a global coastal digital terrain model*, Scientific Data.
- Dusseau, Zobel & Schwalm (2023), DiluviumDEM, Remote Sensing of Environment; Zenodo 8384665.
- Hawker et al. (2022), FABDEM; Kulp & Strauss (2021), CoastalDEM v2.1.
