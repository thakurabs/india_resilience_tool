# CarbonPlan notebook 06 (QDM) on six Indian sites

Quantile Delta Mapping, additive, `nquantiles=100`, day-of-year groups
with a 31-day window — CarbonPlan's exact settings, implemented
inline (no `xclim`). The corrected quantity is the **derived outdoor WBGT**, as
in notebook 06, not the raw temperature fields.

Reference: hourly Liljegren on ERA5, then the daily maximum.
Models: ACCESS-CM2, EC-Earth3, GFDL-ESM4, MIROC6, MPI-ESM1-2-LR. Historical window 1990-2010.

## 1. Temporal cross-validation — train 1990-2002, score 2003-2010

Ensemble mean over 5 models, per site.

| site | variant | bias_c | median_abs_c | rmse_c | r | p99_bias_c | days_ge_32_ref | days_ge_32_cand |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bikaner | qdm_corrected | -0.016 | 1.679 | 2.785 | 0.839 | 0.210 | 86.927 | 85.702 |
| Bikaner | raw | -0.773 | 1.875 | 3.128 | 0.875 | 0.111 | 86.927 | 107.416 |
| Hyderabad | qdm_corrected | -0.234 | 1.546 | 2.384 | 0.613 | -0.160 | 50.847 | 45.850 |
| Hyderabad | raw | -1.011 | 1.978 | 2.886 | 0.560 | -1.964 | 50.847 | 18.466 |
| Kochi | qdm_corrected | -0.064 | 1.365 | 2.326 | 0.500 | -0.620 | 211.709 | 208.311 |
| Kochi | raw | -2.110 | 2.129 | 3.030 | 0.406 | -5.599 | 211.709 | 56.945 |
| Kolkata | qdm_corrected | -0.316 | 1.610 | 2.672 | 0.743 | -0.498 | 144.171 | 125.133 |
| Kolkata | raw | -0.495 | 1.698 | 2.816 | 0.755 | -0.595 | 144.171 | 147.695 |
| Lucknow | qdm_corrected | -0.158 | 2.038 | 3.202 | 0.786 | 0.117 | 123.557 | 119.710 |
| Lucknow | raw | -1.113 | 2.028 | 3.419 | 0.831 | -1.051 | 123.557 | 126.830 |
| Shimla | qdm_corrected | -0.012 | 1.621 | 2.911 | 0.811 | -0.317 | 0.000 | 0.000 |
| Shimla | raw | 0.101 | 1.763 | 3.047 | 0.842 | 0.008 | 0.000 | 0.000 |

## 2. Warm transfer — train on cool years [1992, 1993, 1994, 1995, 1996, 1997, 1998, 2003, 2006, 2008, 2009, 2010], score on warm years [1991, 1999, 2001, 2002, 2004, 2005, 2007]

The question the intercept refit failed. A correction fitted in a cooler climate
and applied to a hotter one either holds or it does not.

| site | variant | bias_c | median_abs_c | rmse_c | r | p99_bias_c | days_ge_32_ref | days_ge_32_cand |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bikaner | qdm_corrected | 0.040 | 1.640 | 2.698 | 0.845 | 0.333 | 79.090 | 83.089 |
| Bikaner | raw | -0.763 | 1.873 | 3.094 | 0.876 | 0.174 | 79.090 | 103.825 |
| Hyderabad | qdm_corrected | 0.235 | 1.519 | 2.333 | 0.635 | -0.018 | 47.128 | 51.413 |
| Hyderabad | raw | -0.770 | 1.851 | 2.765 | 0.578 | -1.964 | 47.128 | 18.824 |
| Kochi | qdm_corrected | 0.160 | 1.355 | 2.300 | 0.518 | 0.519 | 196.053 | 212.934 |
| Kochi | raw | -2.005 | 2.054 | 2.971 | 0.409 | -5.107 | 196.053 | 56.584 |
| Kolkata | qdm_corrected | 0.231 | 1.583 | 2.605 | 0.758 | 0.146 | 132.816 | 142.128 |
| Kolkata | raw | -0.182 | 1.623 | 2.665 | 0.773 | -0.210 | 132.816 | 152.638 |
| Lucknow | qdm_corrected | -0.027 | 1.960 | 3.059 | 0.802 | 0.138 | 128.960 | 117.763 |
| Lucknow | raw | -1.050 | 1.956 | 3.275 | 0.842 | -1.042 | 128.960 | 126.503 |
| Shimla | qdm_corrected | 0.166 | 1.568 | 2.795 | 0.820 | 0.358 | 0.000 | 0.000 |
| Shimla | raw | 0.209 | 1.725 | 2.925 | 0.852 | 0.524 | 0.000 | 0.000 |

## 3. Inter-model spread of the bias, before and after

| split | site | intermodel_sd_qdm_c | intermodel_sd_raw_c |
| --- | --- | --- | --- |
| temporal_cv | Bikaner | 0.185 | 0.170 |
| temporal_cv | Hyderabad | 0.072 | 0.096 |
| temporal_cv | Kochi | 0.156 | 0.191 |
| temporal_cv | Kolkata | 0.093 | 0.081 |
| temporal_cv | Lucknow | 0.170 | 0.150 |
| temporal_cv | Shimla | 0.191 | 0.136 |
| warm_transfer | Bikaner | 0.155 | 0.176 |
| warm_transfer | Hyderabad | 0.174 | 0.115 |
| warm_transfer | Kochi | 0.158 | 0.159 |
| warm_transfer | Kolkata | 0.160 | 0.106 |
| warm_transfer | Lucknow | 0.162 | 0.185 |
| warm_transfer | Shimla | 0.122 | 0.167 |

## 4. Warming-signal preservation — ssp585 2071-2080

QDM is constructed to preserve each model's own quantile delta. `signal_change_c`
is how much of that warming the correction actually moved.

| site | raw_warming_delta_c | qdm_warming_delta_c | signal_change_c |
| --- | --- | --- | --- |
| Bikaner | 3.055 | 3.060 | 0.005 |
| Hyderabad | 2.481 | 2.481 | -0.000 |
| Kochi | 2.275 | 2.277 | 0.002 |
| Kolkata | 2.352 | 2.354 | 0.002 |
| Lucknow | 2.860 | 2.855 | -0.005 |
| Shimla | 3.255 | 3.254 | -0.000 |

---

Reads the ERA5 cache and the local NEX archives; writes nothing under
`IRT_DATA_DIR`.
