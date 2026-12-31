# Paradip mean sea level above chart datum (used to convert gauge return levels)

From PSMSL station 1161 (PARADIP), retrieved 2026-11-06:

- Station documentation (1991-06-11): "RLR(1981) is 10.3m below BM GTS. BM GTS is 5.04m above chart datum."
- RLR diagram: "Add 5.260m to all data values to refer to RLR. RLR is 10.300m below primary benchmark BM GTS."
- So chart datum is 10.300 - 5.04 = 5.26 m above the RLR datum.
- Mean of PSMSL RLR monthly values 1995-2014 (169 months, `scratch/coastal/paradip_sources_20261103/paradip_psmsl_monthly.rlrdata`): 7.038 m above RLR.
- **Mean sea level (1995-2014) = 7.038 - 5.26 = 1.78 m above chart datum.**

Assumption: published gauge return levels (Survey of India data) are relative to chart datum / gauge zero, and gauge zero equals chart datum. Neither Khairnar et al. (2026) nor this record states the gauge-zero relation explicitly.
