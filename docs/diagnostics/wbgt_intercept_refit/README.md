# Is the Tier-2 intercept a constant?

Candidate `tier2_rh_at_tasmax` scored against `liljegren_daily_max`, 2005-2014, hourly ERA5 from
the CHG-0546 cache. The shipped intercept is **-2.1564**; the
pooled refit over every site and day is **-3.3497**.

The intercept is not a physical quantity — at zero radiation and zero wind the
sun–shade difference must be zero by definition. It is the anchor of a tangent
plane fitted over `rsds` ∈ (300.0, 900.0) and `wind` ∈ (0.5, 3.0), and it
absorbs everything the two predictors omit, including the fit's single
thermodynamic state (Ta = 35 °C, RH = 50 %). Recalibrating it is legitimate
**only if it is actually constant**. Three tests follow.

## 1. SPACE — does the intercept depend on place?

Per-site refit. Spread across the six sites: **0.893 °C**.

| site | regime | elevation_m | n_days | residual_bias_c | refit_intercept | shift_from_shipped_c |
| --- | --- | --- | --- | --- | --- | --- |
| Kochi | hot-humid coastal | 3.000 | 3651 | -1.271 | -3.428 | -1.271 |
| Kolkata | monsoon delta | 9.000 | 3651 | -0.944 | -3.101 | -0.944 |
| Bikaner | hot-dry Thar | 242.000 | 3651 | -0.956 | -3.112 | -0.956 |
| Lucknow | Gangetic pre-monsoon | 123.000 | 3651 | -1.266 | -3.422 | -1.266 |
| Hyderabad | semi-arid inland | 505.000 | 3651 | -0.915 | -3.071 | -0.915 |
| Shimla | elevation | 2276.000 | 3651 | -1.808 | -3.964 | -1.808 |

### Out of sample: leave one site out

Fit on five sites, apply blind to the sixth. Acceptance is the Stage A bar fixed
before any result was seen: median |bias| < 1.0 °C and
RMSE < 1.5 °C.

| held_out_site | n_test_days | train_intercept | incumbent_bias_c | incumbent_medabs_c | incumbent_rmse_c | incumbent_verdict | intercept_only_bias_c | intercept_only_medabs_c | intercept_only_rmse_c | intercept_only_verdict | full_refit_a | full_refit_b_rsds | full_refit_c_wind | full_refit_bias_c | full_refit_medabs_c | full_refit_rmse_c | full_refit_verdict |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bikaner | 3651 | -3.397 | -0.956 | 1.168 | 1.924 | FAIL | 0.285 | 1.243 | 1.694 | FAIL | -5.448 | -0.003 | 1.494 | -0.195 | 0.986 | 1.537 | FAIL |
| Hyderabad | 3651 | -3.405 | -0.915 | 0.872 | 1.299 | PASS | 0.334 | 0.665 | 0.981 | PASS | -5.789 | -0.002 | 1.463 | 0.063 | 0.525 | 0.884 | PASS |
| Kochi | 3651 | -3.334 | -1.271 | 1.214 | 1.776 | FAIL | -0.093 | 0.691 | 1.243 | PASS | -6.396 | -0.002 | 1.619 | 0.586 | 0.982 | 1.399 | PASS |
| Kolkata | 3651 | -3.399 | -0.944 | 0.993 | 1.469 | PASS | 0.299 | 0.701 | 1.165 | PASS | -5.727 | -0.003 | 1.495 | 0.293 | 0.660 | 1.072 | PASS |
| Lucknow | 3651 | -3.335 | -1.266 | 1.194 | 1.892 | FAIL | -0.087 | 0.781 | 1.409 | PASS | -5.682 | -0.003 | 1.484 | -0.235 | 0.650 | 1.325 | PASS |
| Shimla | 3651 | -3.227 | -1.808 | 1.571 | 2.469 | FAIL | -0.737 | 0.908 | 1.836 | FAIL | -5.431 | -0.003 | 1.386 | -0.415 | 0.740 | 1.661 | FAIL |

The `full_refit_*` columns run the identical protocol on all three parameters.
If they do not beat `intercept_only_*` out of sample, the slopes were already
right and only the anchor was wrong — which is the claim an intercept-only
refit rests on.

## 2. PERIOD — does it depend on when?

Per calendar year, pooled across sites. Spread: **0.187 °C**.

| year | n_days | residual_bias_c | refit_intercept |
| --- | --- | --- | --- |
| 2005 | 2184 | -1.225 | -3.382 |
| 2006 | 2190 | -1.191 | -3.347 |
| 2007 | 2190 | -1.171 | -3.328 |
| 2008 | 2196 | -1.242 | -3.398 |
| 2009 | 2190 | -1.090 | -3.246 |
| 2010 | 2190 | -1.183 | -3.340 |
| 2011 | 2190 | -1.206 | -3.363 |
| 2012 | 2196 | -1.179 | -3.335 |
| 2013 | 2190 | -1.277 | -3.434 |
| 2014 | 2190 | -1.168 | -3.325 |

Within the year, by season:

| site | season | n_days | residual_bias_c | refit_intercept |
| --- | --- | --- | --- | --- |
| Kochi | pre-monsoon (Mar-May) | 920 | -1.605 | -3.761 |
| Kochi | monsoon (Jun-Sep) | 1220 | -1.140 | -3.296 |
| Kochi | post/winter (Oct-Feb) | 1511 | -1.174 | -3.330 |
| Kolkata | pre-monsoon (Mar-May) | 920 | -0.315 | -2.472 |
| Kolkata | monsoon (Jun-Sep) | 1220 | -1.381 | -3.538 |
| Kolkata | post/winter (Oct-Feb) | 1511 | -0.974 | -3.131 |
| Bikaner | pre-monsoon (Mar-May) | 920 | -0.378 | -2.535 |
| Bikaner | monsoon (Jun-Sep) | 1220 | -0.184 | -2.340 |
| Bikaner | post/winter (Oct-Feb) | 1511 | -1.931 | -4.088 |
| Lucknow | pre-monsoon (Mar-May) | 920 | -0.736 | -2.892 |
| Lucknow | monsoon (Jun-Sep) | 1220 | -1.120 | -3.277 |
| Lucknow | post/winter (Oct-Feb) | 1511 | -1.706 | -3.862 |
| Hyderabad | pre-monsoon (Mar-May) | 920 | -0.895 | -3.051 |
| Hyderabad | monsoon (Jun-Sep) | 1220 | -0.972 | -3.128 |
| Hyderabad | post/winter (Oct-Feb) | 1511 | -0.881 | -3.038 |
| Shimla | pre-monsoon (Mar-May) | 920 | -1.445 | -3.601 |
| Shimla | monsoon (Jun-Sep) | 1220 | -1.156 | -3.313 |
| Shimla | post/winter (Oct-Feb) | 1511 | -2.555 | -4.711 |

## 3. SCENARIO — does it depend on the climate state?

ERA5 has no SSPs, so this is not scored directly. But a scenario is mechanically
a shift in the joint distribution of the state variables, and the adjustment
model takes **neither temperature nor humidity as input** — so all of its
thermodynamic dependence sits in the intercept. Any slope of the residual
against `tasmax` therefore means the intercept moves under warming.

| site | n_days | d_residual_d_tasmax_c_per_c | d_residual_d_rh_c_per_pct | tasmax_range_c |
| --- | --- | --- | --- | --- |
| Bikaner | 3651 | 0.1440 | 0.0094 | 29.5500 |
| Hyderabad | 3651 | 0.0220 | -0.0062 | 16.4000 |
| Kochi | 3651 | -0.1167 | -0.0309 | 10.8000 |
| Kolkata | 3651 | 0.0590 | -0.0311 | 17.5000 |
| Lucknow | 3651 | 0.0836 | -0.0111 | 26.1000 |
| Shimla | 3651 | 0.1661 | -0.0009 | 23.6000 |
| POOLED (site fixed effects) | 21906 | 0.1093 | -0.0017 | 34.1000 |

Read `d_residual_d_tasmax_c_per_c` as the implied intercept drift per degree of
warming. Multiply by the warming a scenario delivers to get the drift the
constant would carry into it.

Warm versus cool tercile, a within-record analogue of a hotter climate:

| site | tasmax_p33_c | tasmax_p67_c | refit_intercept_cool_third | refit_intercept_warm_third | warm_minus_cool_c |
| --- | --- | --- | --- | --- | --- |
| Kochi | 30.500 | 32.900 | -3.526 | -3.310 | 0.215 |
| Kolkata | 30.100 | 32.900 | -3.096 | -2.711 | 0.385 |
| Bikaner | 31.000 | 37.500 | -4.294 | -1.864 | 2.430 |
| Lucknow | 29.167 | 34.000 | -3.985 | -2.896 | 1.089 |
| Hyderabad | 29.800 | 33.000 | -3.326 | -2.914 | 0.412 |
| Shimla | 17.200 | 22.400 | -5.024 | -3.061 | 1.963 |

## 4. What an intercept cannot fix

A constant shifts the whole distribution; it cannot change its shape. The tail
that CHG-0554 flagged is unaffected in spread:

| site | p99_residual_before_c | p99_residual_after_c | p01_residual_before_c | p01_residual_after_c | residual_spread_p01_p99_c |
| --- | --- | --- | --- | --- | --- |
| Bikaner | 2.129 | 3.322 | -5.229 | -4.036 | 7.358 |
| Hyderabad | 1.036 | 2.229 | -3.539 | -2.346 | 4.575 |
| Kochi | 1.261 | 2.455 | -5.420 | -4.227 | 6.681 |
| Kolkata | 1.603 | 2.797 | -3.844 | -2.650 | 5.447 |
| Lucknow | 1.296 | 2.489 | -5.407 | -4.214 | 6.703 |
| Shimla | 0.666 | 1.859 | -7.416 | -6.223 | 8.082 |

---

Reads `scratch\wbgt_deployed_vs_reference_cache` only. No downloads, no writes under `IRT_DATA_DIR`.
