# IRT use cases (draft for the website's Use Cases tab)

- **Title:** IRT use cases
- **Artifact URL:** https://claude.ai/artifact/7jdxdKP4pGUFkHDA7LDBoY
- **Slug:** `368ad8dd-f9da-40fd-9edd-d79b73888603`
- **Status:** set aside, 2026-12-29. Each use case is now its own case study; the first is `docs/artifacts/city_heat_article/`.
  Kept as a record. It predates the 2026-12-26 ruling to report the all-model mean with TaiESM1 included: it quotes medians
  and says two models were left out of the agreement check. Do not publish it as is.
- **Files:** `index.html`, `img/` (guest screenshots of dev.resilience.org.in, 2026-12-25).

## Evidence
- All quoted values use the **Median** statistic. 13,986 district and block values (both the value and
  its baseline) from `map-tooltip` on dev and on irt.resilience.org.in match
  `irt_data/processed_optimised` to 0.005.
- State figures are simple averages of the published district medians.
- Mean is avoided because TaiESM1 and CMCC-CM2-SR5 have faulty temperature files and are still in the
  published data (WR-02 in `docs/web_app_requirements.md`). Removing them moves the quoted state
  averages by under 3 days. All 21 (cold nights) and 16 (outdoor WBGT) remaining models agree on direction.

## Topics checked and left out
- **Drought / weak 2026 monsoon:** longest dry spell is flat, SPI-6 drought spells get shorter and P/PET rises
  in most of the states checked, so the data does not support "drought will worsen".
- **Cyclone rainfall:** wettest-day values are area averages (about 45-60 mm) and would mislead beside
  station totals from Cyclone Arnab.
- **Flood depth in the site comparison:** the Hosur block shows 6.9 m, which looks like a water body; unchecked.
