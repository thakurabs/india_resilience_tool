# Review points 1-7 of the national coastal map: checks of 24 December 2026 (CHG-1250, CHG-1251)

Read-only checks behind section 11 of `docs/coastal/method-step-by-step.md`. Nothing in run v6 was changed.

| File | What it is |
|---|---|
| `slr_vs_ar6.py` | Points 1-2: sea-level rise used in v6 against the raw AR6 file at every water-level point (SSP5-8.5; the SSP2-4.5 file was not available) |
| `review_points_whatif.py`, `whatif_by_tile.csv` | Points 3, 4, 6, 7: flooded km2 per tile, today, with one setting changed at a time |
| `raised_lakes_strict.py`, `raised_lakes_strict_by_tile.csv` | Point 7: stricter raised-lake test on the 11 tiles where the first test removed more than 2 km2 |

**Tile by tile, no water passed between tiles.** The baseline here is 26,360 km2 (lower) and 40,621 km2 (upper),
against 28,669 and 44,221 km2 in v6. Read the percentages, not the absolute areas. India only, Rann of Kutch
excluded, depth >= 0.10 m unless stated.

| Change (column) | Lower, today | Upper, today |
|---|---:|---:|
| Baseline | 26,360 | 40,621 |
| No depth threshold (`_gt0`) | 27,165 (+3.1%) | 41,278 (+1.6%) |
| Water levels +10 mm (`_plus10mm`) | 26,475 (+0.4%) | - |
| Raised lakes blocked, loose test (`_perched`) | 26,294 (-0.2%) | 40,557 (-0.2%) |
| All lakes blocked (`_nolake`) | 25,357 (-3.8%) | 39,593 (-2.5%) |

Diamond Harbour gap, upper estimate, 10 Odisha-West Bengal tiles: 0.73 m (used) 16,187 km2; 0.49 m 15,990 (-1.2%);
1.06 m 16,434 (+1.5%).

"Raised" means the ground around the lake is above the local water level: at its median (loose test) or for at
least 90% of the rim (strict test). The loose test wrongly flags lagoons with steep banks.

Run from the repository root in the Windows `irt` environment, scripts piped to `python -`; the what-if scripts take
`outdir part nparts [tiles]` and about 30 s per tile.
