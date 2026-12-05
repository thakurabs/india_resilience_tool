# Kerala test of the national coastal flood map — CHG-0813a

**Date:** 6 November 2026. **Method:** [national-bathtub-method.md](national-bathtub-method.md).
**First state:** [Odisha pilot](national-odisha-pilot.md).
**Evidence:** `evidence/national_kerala_20261106/`.

Kerala was run before the national map to test the method on a coast unlike
Odisha's: monsoon waves rather than cyclones, a narrow coastal plain behind a
beach ridge, the Vembanad lagoon, and Kuttanad farmland that lies below sea level.

## What was run

Same settings and code as Odisha: 9 DeltaDTM tiles (8.3–12.8°N), today plus
SSP2-4.5 and SSP5-8.5 in 2030/2050/2070, lower and upper estimates, and the
yearly-high-water reference. 135 flood runs took about 5 minutes. No code changes
were needed for the flooding itself. Two fixes to the input handling were made
during the test (see below).

## Results

Flooded land in Kerala, km² (depth ≥ 0.10 m):

| | Lower estimate | Upper estimate |
|---|---:|---:|
| Today | 84 | 593 |
| 2050, SSP5-8.5 | 151 | 748 |
| 2070, SSP5-8.5 | 228 | 865 |
| Already wet at a yearly high water | 66 | — |

By district, today (lower / upper, km²): Alappuzha 35 / 161, Ernakulam 32 / 89,
Kannur 5 / 85, Kasaragod 0.6 / 66, Malappuram 0.5 / 61, Thrissur 5 / 56,
Kozhikode 5 / 42, Kollam 0.7 / 24, Thiruvananthapuram 0.1 / 10.

![Kerala lower vs upper extent](evidence/national_kerala_20261106/extent_lower_upper_kerala.png)

## What the test found

1. **The method runs unchanged on a very different coast.**
2. **The lower estimate is effectively "no storm" on the west coast.** COAST-RP's
   100-year level is only 0.1 m above its yearly level here, because the coast's
   extremes come from monsoon waves, which COAST-RP leaves out. The lower
   estimate (84 km²) is barely more than the yearly high water (66 km²), and the
   upper estimate is about 7 times larger, against about 2 times in Odisha.
3. **One upper-estimate anchor looks wrong: Mangalore.** At 8 of 11 INCOIS gauges
   the INCOIS high-tide value agrees with COAST-RP's yearly level within ±0.2 m.
   The exceptions are:
   - Bhavnagar (+2.3 m) and Diamond Harbour (+1.15 m). Both are funnel-shaped
     estuaries with genuinely amplified tides that a coarse global model
     under-resolves, so INCOIS is likely right there.
   - **Mangalore (+0.95 m).** This is an open coast with tides like Kochi's, so
     the INCOIS tide value looks wrong. Because the uplift is interpolated by
     latitude, it inflates the upper estimate for northern Kerala (Kasaragod,
     Kannur) and coastal Karnataka by roughly 0.9 m. That explains why Kasaragod
     goes from 0.6 to 66 km².
4. **Flood defences are not represented.** Parts of Kuttanad lie below sea level.
   The map shows a block south of Vembanad as already wet at a yearly high water;
   in reality bunds and the Thanneermukkom barrage protect it. The same applies to
   embankments in Odisha. This is a general limit of the method and must be
   stated wherever results are shown.
5. **Aqueduct is not a usable reference here.** It shows about 6 km² for Kerala in
   every scenario, including the 1.5-year flood. Its 1 km terrain cannot resolve
   the narrow plain behind Kerala's beach ridge.
6. **The sea-level offset varies more than in Odisha:** 0.48 m (Alappuzha) to
   1.15 m (Kozhikode), against 0.75–1.03 m. That may partly reflect geoid error
   along this coast; it has not been checked.

## Fixes made during the test

- **Reference windows are now kept per region.** The geoid and mean-sea-surface
  windows were stored under fixed names, so a second state would have silently
  reused the first state's windows. They now live in
  `national_sources/reference/<region bounds>/`, and a test guards this.
  Odisha's windows were moved, and its Paradip offset is unchanged (0.8019 m).
- **DeltaDTM downloads retry.** The 4TU server returned intermittent 502 errors.
  `national_sources` now clears an incomplete tile folder and retries three times.

## Decisions (user, 6 November 2026)

1. **Mangalore anchor: leave as published.** The INCOIS tide value is kept, and
   the likely inflation of the upper estimate in northern Kerala and coastal
   Karnataka (about 0.9 m) is stated wherever those results are shown.
2. **Lower estimate: keep COAST-RP** (see CHG-0816 in the method document). It is
   described as a model minimum without waves that measured sea levels have
   already exceeded at Visakhapatnam and Kochi.
3. **Special cases to handle in the national run:** Lakshadweep (no nearby
   COAST-RP point: flagged nearest point for the lower estimate, Minicoy gauge
   for the upper), Andaman & Nicobar (many small islands, each needing its own
   coastal level), and a review of the Gulf of Khambhat and Hooghly, where the
   INCOIS tides are much higher.
4. **National run (CHG-0813):** all coastal states in one go, then a review map per state.
5. **Presentation and publication: deferred** until the national maps have been checked.
