# Groundwater under data centre sites (2026-12-30)

Source: `cgwb_groundwater_assessment_2025.pdf`, supplied by the user ("Book1", 97 pages, printed to PDF on 9 December 2025; on disk only, because Git ignores PDF files). It is the ratings table of
the Central Ground Water Board's Ground Water Resource Assessment 2025. `cgwb_units_2025.csv` holds all 6,762 units. The numbers of units
(6,762), over-exploited (730) and critical (201) match the government's release. Semi-critical is 759 here and 758 in reports of the release.

Rebuild with `python case_study/data_centres/match_groundwater.py`; add `--extract <pypdf wheel>` to read the PDF again. The result for each site is in `site_groundwater.csv`.

| Rating | Operating sites | Operating MW | Proposed sites | Proposed MW |
|---|---:|---:|---:|---:|
| Over-exploited | 25 | 341 | 13 | 777 |
| Semi-critical | 0 | 0 | 1 | 100 |
| Safe | 28 | 586 | 20 | 6,265 |
| Saline | 1 | 2 | 1 | 250 |
| Unmatched | 4 | 42 | 1 | 1,000 |
| **Total** | **58** | **972** | **36** | **8,392** |

Only sites that state a capacity are in the table. A site with both operating and proposed capacity is counted in both halves.

- **Unmatched with a capacity:** Greater Noida (30 MW; the assessment has no Dankaur unit), two in New Delhi (12 MW) and one in Lucknow (0.2 MW), where the
  possible units have different ratings; and one 1,000 MW proposal pinned only to the centre of Hyderabad. Every possible Hyderabad unit tried is critical or over-exploited.
- **Unmatched without a capacity:** four in Hyderabad, and one each in Patna, Mohali, Indore and Delhi.
- **Judgement calls:** Chennai sites were placed in one of its 16 units by position; all the units used are over-exploited. Visakhapatnam city sites were
  matched to its five urban units, all safe. Visakhapatnam Rural is critical, but its two sites state no capacity.
- **What it does not show:** "safe" is about groundwater only. Mumbai is rated safe. The World Resources Institute India statement that more than half of
  data centres are in water-stressed regions uses a different measure and site list. This check neither confirms nor disproves it.
