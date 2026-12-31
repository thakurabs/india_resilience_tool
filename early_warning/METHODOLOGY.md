# ReEWS forecast system: methodology

Last updated: 2026-12-19. Living document: update it in the same change as any methodology
change (a new threshold, source, formula, band or validation result), add a row to the change
record, and keep numbers traceable to code or to a stored study output.

## Purpose and scope

ReEWS turns each night's global weather forecasts into a plain-language 14-day forecast for each
Re Sustainability unit, sent by email at about 02:30 IST and shown on a public ArcGIS Dashboard.
This document records how every number in those products is made, what it is checked against,
and what is known about its accuracy.

| Product | Audience | Content |
| --- | --- | --- |
| Daily site email | Site teams listed for each unit: every address on the site contact sheet for the 22 integrated waste management units, plus three Resilience Actions monitoring copies (from 18 Dec 2026, CHG-1168); Samba and the bio-medical waste units have no contacts and get no email | Today panel, Week 1 forecast strip, Week 1 details, Week 2 outlook, heavy-rain warning when triggered, explanatory footer |
| Public forecast Dashboard | Anyone with the link | Map and list of all 39 units, 14-day table and rain chart per unit |
| Forecast archive Dashboard | Anyone with the link | Every past run, by issue date |
| Day-1 check report | Operator only | Yesterday's day-1 forecast against IMD rainfall and airport weather reports |

- **Units covered:** the 39 active units in `early_warning/units.csv` (integrated waste management
  and bio-medical waste units across 19 states). CHG-1168 (18 Dec 2026) added Virudhunagar,
  Tumakuru and Maneri; their coordinates come from the sites' Google Maps listings, checked against
  OpenStreetMap and public records. Study results below that name 36 units predate them.
- **What it is not:** the system describes expected weather only. It gives no operational advice
  (for example on covering or opening cells), raises no automated alerts beyond the heavy-rain
  warning in the email, and decisions stay with the site team (user rulings, Nov 2026).
- **Where the code lives:** `early_warning/`; module names below refer to files there.

## System overview and daily schedule

One run a day, the 12 UTC forecast, is processed by a scheduled ArcGIS Online notebook task
starting at 01:45 IST (`daily_update.py`). The Dashboard is updated before any email goes out,
and the status row last, so the banner only reports a run once its data is in.

```mermaid
flowchart LR
    A["Start 01:45 IST<br/>scheduled ArcGIS task"] --> B["Wait for sources<br/>poll 20 min, to 05:30 IST"]
    B --> C["Fetch and sample<br/>4 sources, 39 units"]
    C --> D["Check and build<br/>14 days, every unit"]
    D --> E["Publish Dashboard<br/>days, sites, status"]
    E --> F["Archive the run"]
    F --> G["Send emails<br/>then delete raw files"]
    A -. "any step fails" .-> X["Last good forecast stays, banner says so,<br/>operator emailed, raw files kept for a rerun"]
```

- **Waiting:** the job polls every 20 minutes until ECMWF (main and ensemble), GFS and GEFS have
  all published their 360 h step, and gives up at 05:30 IST (12 h after the run time). On normal
  nights ECMWF's ensemble is complete by about 01:15 IST, so fetching starts at once.
- **What can fail without stopping the emails:** the archive step (logged, operator emailed, redone later with `arcgis_forecast --archive`), the outdoor WBGT calculation and the `thermofeel` install (the column is left blank).
- **Checks before publishing:** six forecast tables must be present, every active unit must have
  days 1-14, and row counts are read back after publishing (units x 14 days, units, 1 status row).
- **Emails:** each recipient gets their own copy (no shared To or Cc), once per run; a sent log
  prevents duplicates on a rerun.
- **Second task:** the private day-1 check runs at 21:00 IST, after IMD usually publishes its
  real-time rainfall (see the day-1 check section).
- **Typical timing (1 Dec 2026):** started 01:47 IST, emails sent 02:36 IST, 49 minutes in total.

## Data sources and site sampling

All forecasts come from the 12 UTC runs of ECMWF and NOAA, read at the grid point nearest each
unit, every 3 hours to 144 h and every 6 hours to 360 h (`fetch_current.py`).

| Source | Members | Resolution | Fields used | Feeds |
| --- | --- | --- | --- | --- |
| ECMWF ensemble (IFS ENS, open data) | 50 | 0.25° | rain; gust | probability of rain, likely rain, heavier-rain amount |
| ECMWF ensemble, 25 km neighbourhood | 50 | every 0.25° point within 25 km | rain | heavier rain possible, heavy-rain "nearby" tier |
| ECMWF main forecast (IFS HRES, open data) | 1 | 0.25° | 2 m temperature and 3/6 h max/min, 2 m dew point, 10 m wind, gust, solar radiation (`ssrd`), surface pressure, total cloud cover | temperature, humidity, wind, sky icon, drying (ET0), outdoor WBGT |
| NOAA GEFS | 31 | 0.25° to 240 h, 0.5° after | rain, temperature, humidity, wind, radiation, pressure | probability of rain and likely rain (pooled with ECMWF); temperature and wind ranges |
| NOAA GFS | 1 | 0.25° | as GEFS | guidance and checks |

- **Rain pool:** probability and likely rain pool 81 forecasts per day, 50 ECMWF ensemble members
  and 31 GEFS members.
- **Everything else** in the email comes from the ECMWF main forecast. GFS humidity was 23-52
  points too dry over the northern plains against 13 airports (15-24 Nov 2026), so NOAA never
  feeds humidity or ET0.
- **Download:** ECMWF files are global, fetched from the Google mirror first and AWS second; NOAA
  comes through NOMADS for an India box. About 5 GB a night, deleted after a successful run.
- **Sampling:** the value at the nearest grid point to the unit's coordinates (eccodes
  nearest-neighbour). No interpolation or downscaling.
- **Forecast day:** 00-24 UTC, that is 05:30 to 05:30 IST, labelled by its IST start date. For a
  12 UTC run, day 1 starts at 05:30 IST on the morning the email arrives. Days 1-7 are the
  forecast, days 8-14 the outlook.
- **Units shown:** rain mm per day; temperature and WBGT °C; humidity %; wind and gust km/h; ET0
  mm per day.

## Rainfall

Every rain number is read straight from the raw ensemble at the unit's grid point; no statistical
post-processing is applied (the studies in the validation section found the raw values already
well calibrated). Each member's rain is totalled over the forecast day, 05:30 to 05:30 IST.

| Shown as | Definition | Members | Code |
| --- | --- | --- | --- |
| Probability of rain (%) | share of members giving at least 2.5 mm that day (IMD's rainy-day threshold) | 81 (ECMWF + GEFS) | `bulletin.rain_summary` |
| Likely rain (mm) | 25th to 75th percentile of the members' daily totals | 81 | `bulletin.rain_summary` |
| Heavier rain possible, "(n)" or "up to n mm possible" | 90th percentile, across ECMWF members, of each member's wettest grid point within 25 km (neighbourhood maximum, NMEP; Schwartz and Sobash 2017) | 50 (ECMWF) | `bulletin.possible_rain` |
| Week 1 rain (mm) | 25th to 75th percentile of each member's 7-day total (summed first, then ranked) | 81 | `bulletin.week_totals` |

**When the heavier-rain amount is shown** (`bulletin_html.possible_mm`): only when it is at least
5 mm (10 mm on a day with probability below 20 %), at least 1.5 times the upper end of the likely
range, and at least 2 mm above it. Otherwise it would repeat the likely range.

**Icons and words** use one set of thresholds everywhere (icon, word under today's temperature,
subject line, Dashboard):

| Probability of rain | Icon | Word |
| --- | --- | --- |
| 50 % or more | three drops | Rain likely |
| 20-49 % | one drop | Showers possible |
| below 20 % | daytime sky from ECMWF total cloud cover, mean of 03, 06, 09, 12 UTC (08:30-17:30 IST) | Clear (under 30 % cloud), Partly cloudy (30-70 %), Cloudy (70 % or more) |

- **Rounding:** rain in whole millimetres; a likely range whose upper end is under 0.5 mm shows as
  "0 mm"; probability in whole per cent.
- **Subject line:** "{site}, {issue date}: {headline}" from days 1-3: "Rain likely Wed, Thu" (days
  at 50 % or more), "Rain possible (up to 35%)" (highest 20-49 %), or "Dry next 3 days". A
  heavy-rain warning adds a prefix (next section).
- **Missing values** show as a dash; a unit without a complete 14-day forecast stops the run
  rather than going out incomplete.

## Heavy rain warning

A red warning goes out when the upper end of the likely rain at the unit reaches IMD's heavy-rain
threshold of 64.5 mm in a day; a softer amber note goes out when only the 25 km "possible" amount
reaches it (`categories.heavy_rain_tier`, days 1-7).

| Tier | Trigger | In plain terms | Class from | Shown in |
| --- | --- | --- | --- | --- |
| Heavy rain warning (red) | 75th percentile of the 81 members' daily rain at the unit's grid point ≥ 64.5 mm | about a quarter or more of the forecasts give 64.5 mm or more at the site | that 75th percentile | banner under the header; red outline and HEAVY tag on the day in the Week 1 strip; Today line when day 1 qualifies; subject prefix, e.g. "Very heavy rain warning Tue, Thu:"; Dashboard `heavy_rain` field |
| Heavy rain possible nearby (amber) | no warning, but the heavier-rain amount (90th percentile of the 50 ECMWF members' wettest point within 25 km) ≥ 64.5 mm | at least 1 in 10 ECMWF forecasts puts 64.5 mm or more somewhere within 25 km | that amount | banner note only; Dashboard field |

**IMD classes of 24-hour rainfall** used for the class word: heavy 64.5-115.5 mm, very heavy
115.6-204.4 mm, extremely heavy 204.5 mm or more. The subject prefix names the highest class among
the warning days.

**How often it fires and how often it verifies** (day-1 forecasts at the 36 unit cells against IMD
real-time gridded rainfall, ECMWF ensemble only):

| Trigger | Period | Warnings per unit per year | Heavy rain followed | Heavy-rain days caught |
| --- | --- | --- | --- | --- |
| Warning (likely at site) | Feb 2024-Nov 2026, 1,031 days | 1.7 | 43 % | 24 % |
| Nearby (25 km amount) | Feb 2024-Nov 2026, 1,031 days | 6.3 | 22 % | 47 % |
| Warning | Jul 2025-Nov 2026, 515 days | 1.8 | 32 % | 18 % |
| Nearby | Jul 2025-Nov 2026, 515 days | 6.6 | 19 % | 41 % |

- Heavy rain was observed on 0.8 % of unit-days (304 of 37,116). After a "nearby" note, at least
  20 mm fell about two-thirds of the time.
- These are day-1 scores; days 2-7 are less reliable. The bulletin's likely range pools 81 members
  where the check used ECMWF's 50, so the live trigger differs slightly.
- IMD's grid is about 25 km, so a local downpour can be missed in the observations.
- The tiers were chosen by the user on 2 Dec 2026 from these numbers (CHG-1062), replacing the
  single CHG-1034 notice that fired on either amount.
- Source data: `<EWS_DATA_DIR>/experiments/postproc/features_sites.parquet`.

## Temperature, humidity and wind

Temperature, humidity and wind come from the ECMWF main forecast at the unit's grid point,
summarised per forecast day (`met_daily.daily_weather`).

| Shown as | Definition | Notes |
| --- | --- | --- |
| High / low (°C) | largest and smallest of the day's period maximum/minimum messages (3-hourly to 144 h, 6-hourly after) and its instantaneous 2 m temperatures | whole degrees |
| Humidity (%) | mean over the day's instants of relative humidity from 2 m temperature and dew point (FAO-56 eq. 11 saturation vapour pressure), capped at 100 % | 8 instants a day to 144 h, 4 after; sampled extremes understate the true range |
| Wind (km/h) and direction | mean 10 m speed over the day's instants; direction the vector-mean wind blows from, as a 16-point compass name | whole km/h; Week 1 details show "NE 13 (35)": mean wind, gust in brackets, Beaufort word below |
| Gust (km/h) | largest 10 m gust message of the day | ECMWF open data publish no gust from 93 to 144 h, so those days may show none |
| Wind word | Beaufort force of the day's mean wind, by whole knots (`categories.beaufort`) | gusts are not classified |

**Beaufort bands** (mean wind; WMO convention is the 10-minute mean at 10 m, here the daily mean of
the model's 10 m wind):

| Force | Name | Knots | km/h (approx.) |
| --- | --- | --- | --- |
| 0 | Calm | <1 | <2 |
| 1 | Light air | 1-3 | 2-6 |
| 2 | Light breeze | 4-6 | 7-12 |
| 3 | Gentle breeze | 7-10 | 13-19 |
| 4 | Moderate breeze | 11-16 | 20-30 |
| 5 | Fresh breeze | 17-21 | 31-39 |
| 6 | Strong breeze | 22-27 | 40-50 |
| 7 | Near gale | 28-33 | 51-61 |
| 8 | Gale | 34-40 | 62-74 |
| 9 | Strong gale | 41-47 | 75-87 |
| 10 | Storm | 48-55 | 88-102 |
| 11 | Violent storm | 56-63 | 103-117 |
| 12 | Hurricane force | 64 or more | 118 or more |

- **Why Beaufort:** IMD's cyclone categories classify a storm system by its central sustained wind
  (3-minute mean), not the wind at a place, and IMD's Cyclone Warning SOP (July 2024) gives no
  numeric definitions for land wind terms such as squall or strong wind; it does pair wind speeds
  with Beaufort numbers for sea state (Tables 5.4 and 6.10). User decision 2 Dec 2026; may be
  refined later.
- **Ranges:** GEFS 10-90 % ranges for temperature and wind are computed
  (`met_daily.bulletin_weather`); the email shows the ECMWF main values.

## Potential drying condition

The drying condition is the day's FAO-56 Penman-Monteith reference evapotranspiration (ET0, mm per
day) from the ECMWF main forecast, put into four bands that are proposed operational thresholds,
not published standards (`met_daily.et0_fao56`, `met_daily.drying_class`).

```
ET0 = [0.408 Δ Rn + γ (900 / (T + 273)) u2 (es - ea)] / [Δ + γ (1 + 0.34 u2)]
```

- **Inputs per day:** daily max and min temperature; mean actual vapour pressure (mean over
  instants of the saturation pressure at the dew point); 2 m wind from the 10 m mean speed
  (FAO-56 eq. 47); incoming solar radiation de-accumulated from `ssrd`; mean surface pressure.
- **Net radiation:** shortwave with albedo 0.23 minus longwave (FAO-56 eqs. 21, 37, 39),
  clear-sky radiation using an elevation derived from surface pressure (eq. 7 inverted). Soil heat
  flux is 0 for daily steps.
- **Complete days only:** 24 h of radiation, both temperature extremes and the humidity, wind and
  pressure means must be present; otherwise ET0 is blank.

| ET0 (mm/day) | Class | Meaning |
| --- | --- | --- |
| below 2.0 | Low | Relatively low evaporative demand |
| 2.0-4.0 | Moderate | Moderate evaporative demand |
| 4.0-6.0 | High | High evaporative demand |
| 6.0 and above | Very high | Very high evaporative demand |

- **Shown as** the class chip and the value rounded down to 0.1 mm/day, so the number always lies
  in its band (1.96 shows as 1.9, Low). Rain does not change the class; days with probability of
  rain 50 % or more add "rain likely".
- **Status:** the bands are proposed operational thresholds (CHG-1057, user wording 1 Dec 2026).
  The footer cites FAO-56 Table 2 as the benchmark for typical ET0 ranges. They replaced the
  earlier Good/Fair/Poor classes (CHG-1017a, CHG-1054).
- **Not validated** against observed evaporation; ET0 inherits the ECMWF errors in temperature,
  humidity, wind and radiation.

## Outdoor WBGT

The email's Outdoor WBGT is the day's peak wet bulb globe temperature in the sun, calculated with
the Liljegren et al. (2008) physical model from the ECMWF main forecast at every whole IST hour,
for days 1-7, with no bias correction (`wbgt.py`; CHG-1060, CHG-1062).

```
WBGT = 0.7 Tnw + 0.2 Tg + 0.1 Ta
```

The natural wet-bulb temperature (Tnw) and globe temperature (Tg) are solved from their energy
balances by `thermofeel.calculate_wbgt_liljegren` (version 2.3.0), the method KNMI uses
operationally and the full-physics reference of IRT's earlier outdoor WBGT work.

**Inputs and time handling** (instants at hh:30 UTC, that is every whole IST hour, so none sits on
a forecast-step boundary):

| Input | From | Handling |
| --- | --- | --- |
| Air temperature | 2 m temperature | linear in time between steps |
| Humidity | 2 m dew point | vapour pressure interpolated linearly, then relative humidity at the hour's temperature (FAO-56 eq. 11), capped at 100 % |
| Wind | 10 m u and v | speed interpolated linearly; thermofeel applies the KNMI 0.62 m/s floor and its own 10 m to 2 m profile |
| Pressure | surface pressure | linear in time, hPa |
| Solar radiation | `ssrd`, accumulated since the run start | de-accumulated to each interval's mean flux, then shaped within the interval by the top-of-atmosphere flux, so each interval keeps its energy |
| Direct-beam fraction | not in ECMWF open data | Erbs, Klein and Duffie (1982) from the interval clearness index; thermofeel caps it at 0.9 and sets it to 0 within 0.5° of the horizon |
| Sun angle | date, time, unit coordinates | NOAA solar equations |

- **Daily value:** the largest of the day's 24 hourly values (05:30 to 05:30 IST), to one decimal;
  its hour is kept for the Dashboard. Days 1-6 must have 3-hourly steps between 08:00 and
  17:00 IST.
- **Day 7:** the forecast is 6-hourly there, which puts the peak about 0.56 °C low (ERA5 test). The
  6-hour maximum temperature for 11:30-17:30 IST (`mx2t6`) is placed as an extra point at
  13:30 IST, which brings the ERA5 bias to -0.04 °C. The pin is not a correction against
  observations. eccodes versions name this field `mx2t6` or `max_2t`; both are accepted.
- **Safeguards:** thermofeel returns a finite but wrong value for some unit errors (pressure 100
  times too small), so each input is range-checked (temperature -40 to 60 °C, humidity 0-100 %,
  pressure 450-1,100 hPa, wind 0-75 m/s, radiation 0-1,500 W/m²) and the run stops on an
  impossible value; it also stops if more than 1 % of complete hours return no value. If WBGT
  cannot be computed the email still goes out without it.

**Bands** (revised 2 Dec 2026 on physiological grounds):

| WBGT (°C) | Heat stress | Basis |
| --- | --- | --- |
| below 25 | Low | below the ISO 7243 reference value for heavy work |
| 25-28 | Moderate | ISO 7243 heavy-work reference (about 25-26 °C); US military White flag |
| 28-30 | High | ISO 7243 moderate-work reference (28 °C); US military Green flag from 27.8 °C |
| 30-32 | Very high | ISO 7243 light-work reference (30 °C); US military Yellow and Red flags |
| 32 and above | Extreme | US military Black flag from 32.2 °C, when non-essential physical activity stops |

- 28, 30 and 32 °C are also the thresholds of IRT's climate metrics
  `wbgt_outdoor_route_b_days_ge_28/30/32`.
- ISO 7243 values are for acclimatised workers and were read from a secondary copy of Annex A; the
  exact figures should be checked against the official standard.
- The labels describe heat stress only; no work-rest advice is given.

## Validation evidence

The outdoor WBGT is unbiased against airport-based values with a typical error of about
1.2-1.45 °C on days 1-7, and the raw rain ensemble was found well calibrated, so neither gets a
statistical correction.

### Outdoor WBGT hindcast (CHG-1061)

122 past 12 UTC ECMWF runs (1 Mar-30 Jun 2025) were re-run through the operational code for all
36 units (`wbgt_hindcast.py`). Two references:

- **ERA5 hourly** at the same 0.25° grid points, WBGT by the same method (and once with ERA5's own
  direct radiation).
- **Station-anchored value** at 18 units with an airport within 50 km (NOAA ISD-Lite reports):
  Liljegren WBGT from the airport's temperature, dew point and wind, with ERA5 radiation and
  pressure, peak over 11:00-15:00 IST.

| Lead day | Station-days | Bias (°C) | Typical error (°C) | Same band (five bands) | Days ≥ 30 °C caught | Hot calls wrong |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1,727 | -0.10 | 1.19 | 59 % | 88 % | 12 % |
| 2 | 1,727 | -0.03 | 1.29 | 56 % | 89 % | 13 % |
| 3 | 1,717 | -0.01 | 1.34 | 54 % | 88 % | 15 % |
| 4 | 1,715 | +0.07 | 1.38 | 55 % | 89 % | 16 % |
| 5 | 1,718 | +0.12 | 1.40 | 53 % | 90 % | 17 % |
| 6 | 1,715 | +0.12 | 1.42 | 53 % | 89 % | 17 % |
| 7 | 1,717 | +0.31 | 1.45 | 53 % | 91 % | 18 % |

- 94 % of forecasts fall within one band of the station value. The hot tail agrees within about
  0.3 °C from the median to the 99th percentile (days 1-3).
- **Why ERA5 is not the yardstick:** the forecast runs 0.7-0.9 °C below ERA5, but ERA5 runs about
  0.5 °C above the stations because its dew point is about 0.6 °C too high. The forecast's own
  midday dew point is about 1.8 °C too dry against stations, offset by other effects (Erbs about
  +0.2 °C, 3-hourly steps about -0.2 °C).
- **Per-unit biases** range from -0.9 to +1.4 °C but partly describe the stations (up to 47 km
  away) and one season; no per-unit correction is applied.
- **Not tested:** the monsoon season (July-September) and units without an airport nearby.
  Outputs: `<EWS_DATA_DIR>/experiments/wbgt_hindcast/report/`.

### Rainfall studies

| Study | Data | Finding | Decision |
| --- | --- | --- | --- |
| Post-processing, EMOS phase 1 and EMOS+ (CHG-1050) | ECMWF ensemble day 1 vs IMD gridded rain, 2 Feb 2024-28 Nov 2026, 1,244 points near the units | Raw ensemble and the 25 km "possible" amount are already calibrated when judged on the days shown (observed above "possible" 10.4 % and 10.2 %, ideal 10 %); EMOS+ gave no real gain. The earlier "heavy tail too narrow" finding came from scoring only heavy days. | No post-processing in production |
| AIFS vs IFS ensemble (CHG-1052) | 515 days x 36 units, Jul 2025-Nov 2026 | AIFS raw CRPS 7.4 % better, but its "possible" amount runs low (14.3 % exceedance); pooling both improves discrimination at 10 and 20 mm; neither caught the Bargur event of 26-27 Nov 2026 | AIFS not added (user judgement) |
| Heavy-rain triggers (CHG-1062) | Same 1,031 days, day 1 | See the heavy rain warning section | Two tiers |
| Humidity source check (CHG-1022) | Day-1 forecasts vs 13 airports' METARs, 15-24 Nov 2026 | GFS 2 m humidity 23-52 points too dry over the northern plains | Humidity and ET0 from ECMWF only |

## Private day-1 forecast check

Each evening at 21:00 IST a second task compares the day-1 forecast of every bulletin whose day has
ended with IMD rainfall and airport weather reports, and emails one report per day to the operator
only (`verify_day1.py`, CHG-1036).

- **Forecast checked:** day 1 of the bulletin issued on day D (the 12 UTC run of D-1), recomputed
  from the stored forecast tables with the bulletin's own code, so the numbers are those that went
  out.
- **Rain truth:** IMD real-time gridded rainfall (gauge-based, 0.25°, IMD Pune) at the unit's own
  cell. IMD's file for date F covers 08:30 IST on F-1 to 08:30 IST on F, so the forecast is
  re-totalled over that same window (03 to 03 UTC). The product is preliminary and can change
  slightly in IMD's later release.
- **Rain verdicts** on a rain day (observed 2.5 mm or more): hit (forecast likely, 50 %+), missed
  rain (forecast dry, under 20 %), false alarm (likely, no rain), correct dry (dry, no rain);
  "possible" (20-49 %) is reported but not scored. A day with at least 10 mm observed and above
  the members' 90th percentile is flagged "more than forecast" (added after Bargur, 27 Nov 2026:
  forecast 2-5 mm, IMD 21.8 mm).
- **Weather truth:** airport METARs (aviationweather.gov) from the nearest airport within 50 km:
  max and min temperature (whole degrees, sampled every 30-60 min), mean humidity from temperature
  and dew point, mean wind and highest gust, and daytime sky from cloud amounts (FEW 1.5, SCT 3.5,
  BKN 6, OVC 8 oktas, same 30 % / 70 % classes as the icons). Units without an airport get the
  rain check only.
- **Network errors** (CHG-1059): the IMD request is tried three times (pauses 30 and 120 s); if it still fails the day stays due for the next evening. A failed airport list gives a rain-only check, and an error on one day leaves that day due without stopping the others.
- **State:** `verify/checked.json` (days reported) and `verify/results.csv` (one row per unit and
  day, for 7- and 30-day scorecards). A day stays due until IMD's file is available, so a missed
  evening is caught up the next evening.

## Dashboard, archive and email delivery

The Dashboard and the email show the same numbers from the same daily table; the Dashboard is
written first and the emails go out only after it reads back correctly.

| Output | Where | What is written | Code |
| --- | --- | --- | --- |
| `forecast_days` table | ArcGIS hosted service (public read-only view) | one row per unit and day (14 per unit): rain probability, likely rain, temperature, humidity, wind, drying, outdoor WBGT, heavy rain, Beaufort word | `arcgis_forecast.forecast_day_rows` |
| `forecast_sites` layer | same | one point per unit with the 3-day headline and list order (highest rain chance first) | `arcgis_forecast.site_features` |
| `run_status` table | same | run shown, status, banner text, next update; written last | `arcgis_forecast.run_status_row` |
| `forecast_archive`, `site_archive` | same | every run kept, keyed by run and issue date | `arcgis_forecast.archive_rows` |
| Site emails | Gmail API, from noreply@resilience.org.in, replies to info@resilience.org.in | one HTML + plain-text email per unit and recipient | `bulletin.render`, `mailer.send_run` |

- **Email layout:** header with the unit name and a Resilience Actions and IRT logo pair (38 px on
  phones, 56 px on screens 600 px or wider); heavy-rain banner when triggered; Today panel; Week 1
  strip (icon, high/low, probability bar, likely rain, heavier amount); Week 1 details (Outdoor
  WBGT, humidity, wind with Beaufort word, drying); Week 2 outlook; footer with explanations, band
  tables, links and numbered references.
- **Checks before a layout change ships:** all 36 units' emails rendered at 360, 390 and 700 px
  wide with no sideways scrolling, and each email under Gmail's 102 kB clipping limit (about 50 kB
  as of 2 Dec 2026).
- **Recipients:** a private contacts list per unit, kept outside the repo; each address gets its
  own copy. A site without contacts is skipped and listed in the log. Test sends go to one address
  with "[TEST]" in the subject and are not recorded as sent.
- **Sending pace (CHG-1169):** sends are at least 2 s apart (about 30 a minute; 151 emails take
  about 5 minutes), and a Gmail rate-limit refusal (HTTP 429, or 403 "Quota exceeded") is retried
  after 1, 2, 4 and 8 minutes. The first full send (19 Dec 2026) went out unpaced, stopped at 61 of
  151 on Gmail's per-user per-minute limit, and the other 90 were resent the same morning.
- **Sender authentication (checked 18 Dec 2026):** `resilience.org.in` publishes SPF
  (`include:_spf.google.com`), a Google DKIM key and DMARC `p=none`; the site teams' domain is also
  on Google Workspace. Delivery problems are not monitored automatically: a bounce comes back to
  the `noreply@` mailbox, which the job does not read (sending scope is `gmail.send` only); the
  operator checks that mailbox by hand (user, 18 Dec 2026).
- **New fields (live 2 Dec 2026):** `wbgt_max_c`, `wbgt_band`, `wbgt_text`, `heavy_rain` and
  `beaufort` were added to the live tables with `arcgis_forecast --apply-fields`. The source service
  has hosted views, which refuse schema changes while `sourceSchemaChangesAllowed` is false, so the
  step switches it on, adds the fields, switches it back off and then shows the fields in the view
  (definitions saved first under `<EWS_DATA_DIR>/arcgis/schema_backups/`). Publishing leaves out any
  field a live table does not have (`arcgis_publish.only_known_fields`). Both Dashboards show
  "Outdoor WBGT °C" and "Heavy rain" after the temperature column.

## Limitations, known issues and open items

The main limits are the 0.25° (about 25 km) grid, validation that covers day 1 for rain and one hot
season for WBGT, and thresholds for drying that are proposed rather than published.

**Method limits**

- **Grid scale:** values are for the nearest 0.25° grid point, without downscaling; coastal and
  hill units can differ from their cell, and local convective downpours are often missed (Bargur,
  26-27 Nov 2026, by both ECMWF ensembles).
- **Rain verification** covers day 1 only; warnings for days 2-7 are less reliable. IMD real-time
  rainfall is preliminary.
- **WBGT** was checked for March-June 2025 only, at 18 of 36 units, against airports up to 47 km
  away, with ERA5 standing in for observed sunshine. The monsoon season is untested. The
  forecast's midday dew point runs about 1.8 °C dry, offset by other effects.
- **Drying bands** are proposed operational thresholds, not validated against observed drying.
- **Wind words** use the daily mean wind, which is lower than the afternoon wind; ECMWF open data
  carry no gust from 93 to 144 h.
- **Archive comparability:** archive rows before 2 Dec 2026 use the Good/Fair/Poor drying classes
  and have no WBGT, heavy-rain or Beaufort fields.

**Known issues and open items (as of 18 Dec 2026)**

| Item | Status |
| --- | --- |
| Day-1 check stops on a network error (IMD lookup failed 1 Dec 2026, 21:01 IST) | Fixed in code (CHG-1059: IMD request retried 3 times, then the day stays due; airport list failure leaves a rain-only check; one day's error no longer stops the others); not yet deployed |
| Dashboard list and map clicks conflict (EWS-BUG-01) | Partial fix in a private test Dashboard; no longer blocks the rollout to site teams (user, 18 Dec 2026: the Dashboard is fine as it is) |
| Sky icons against airport cloud reports | Check planned about 12 Dec 2026 (BL-0041) |
| Re-score rain against IMD final gridded rainfall | Backlog (BL-0044) |
| WRF case study of a Bargur-like missed event | Backlog (BL-0042) |
| IMD real-time endpoint is undocumented; ECMWF's AWS mirror throttles | Accepted; Google mirror first, AWS fallback |
| Bounced or spam-filtered emails are not detected by the job; bounces land in the unread `noreply@` mailbox | Accepted: IT does not allow automatic forwarding, so bounces are checked by hand in the `noreply@` mailbox under a `Bounces` label (user, 18 Dec 2026) |
| Gmail sign-in on noreply@ can be revoked by a password change | Accepted; sign-in procedure documented in the repo |
| If publishing to ArcGIS fails, no emails go out that night (email and Dashboard never disagree) | Accepted (user, 2 Dec 2026): the job itself runs on ArcGIS Online, so an outage there stops everything; the same holds on any cloud platform |

## Change record

Methodology decisions by change ID, newest first; dates are the git commit dates of
`early_warning/`. Some IDs (CHG-1015, CHG-1058) are also used by the parallel Ask IRT work and
will be renumbered in `docs/HANDOFF.md`.

| Date | Change | Methodology effect |
| --- | --- | --- |
| 2026-12-19 | CHG-1169 | Emails paced 2 s apart with rate-limit retries; no change to forecast content |
| 2026-12-18 | CHG-1168 | Three IWM units added (Virudhunagar, Tumakuru, Maneri; 39 active); contacts for all 22 IWM units from the site contact sheet; no method change |
| 2026-12-02 | CHG-1059, CHG-1062 | Crash audit: day-1 check survives network errors; archive, WBGT and optional-install failures no longer stop the emails; wind column "NE 13 (35)" with the Beaufort word below |
| 2026-12-02 | CHG-1062 | Outdoor WBGT column (days 1-7), five heat bands (revised the same day: 25/28/30/32 °C), two-tier IMD heavy-rain warning, Beaufort wind words, Dashboard fields; this methodology document added to the repo |
| 2026-12-02 | CHG-1060, CHG-1061 | WBGT method (Liljegren via thermofeel, day-7 pin) and the March-June 2025 hindcast check; no bias correction |
| 2026-12-01 | CHG-1058 | Logo pair 56 px on wide screens (presentation only) |
| 2026-12-01 | CHG-1057 | Drying bands Low / Moderate / High / Very high replace Good / Fair / Poor; rain no longer forces a class; Timing column removed; layout order Week 1, details, Week 2 |
| 2026-11-30 | CHG-1055, CHG-1056 | Dashboard wording matches the email; ET0 explanation and FAO-56 benchmark in the footer; numbered references |
| 2026-11-30 | CHG-1053, CHG-1054 | "Probability of rain" wording; heavier-rain amount in brackets; drying shown in mm/day |
| 2026-11-30 | CHG-1052 | AIFS vs IFS ensemble study; AIFS not added |
| 2026-11-29 | CHG-1050 | EMOS+ post-processing study; raw ensemble kept |
| 2026-11-28 | CHG-1037 | Heavier-rain amount from the 25 km neighbourhood maximum (NMEP) |
| 2026-11-28 | CHG-1036 | Private day-1 check against IMD rainfall and airport reports |
| 2026-11-28 | CHG-1035 | Dry-day sky icons from ECMWF cloud cover (30 % / 70 %) |
| 2026-11-28 | CHG-1034 | Bulletin layout; single heavy-rain notice (superseded by CHG-1062); one threshold set for icons, words and subject |
| 2026-11-28 | CHG-1031 | One email copy per recipient; sent log |
| 2026-11-27 | CHG-1030, CHG-1033 | ArcGIS notebook runs the job; forecast archive |
| 2026-11-26 | CHG-1019 | Daily job: wait for sources, checks, publish order, failure handling |
| 2026-11-25 | CHG-1022 | Humidity and ET0 from ECMWF only (GFS too dry) |
| 2026-11-25 | CHG-1020, CHG-1021 | Google mirror first, AWS fallback |
| 2026-11-25 | CHG-1016, CHG-1017a | Daily weather summaries and FAO-56 ET0 |
| 2026-11-25 | CHG-1015 | 15-day plan: 3-hourly to 144 h, 6-hourly to 360 h |

## References

1. Allen, R.G., Pereira, L.S., Raes, D. and Smith, M. (1998). Crop evapotranspiration: guidelines
   for computing crop water requirements. FAO Irrigation and Drainage Paper 56. FAO, Rome.
   [Chapter 1, reference evapotranspiration](https://www.fao.org/4/X0490E/x0490e04.htm)
2. Schwartz, C.S. and Sobash, R.A. (2017). Generating probabilistic forecasts from
   convection-allowing ensembles using neighborhood approaches: a review and recommendations.
   Monthly Weather Review 145, 3397-3418. [doi:10.1175/MWR-D-16-0400.1](https://doi.org/10.1175/MWR-D-16-0400.1)
3. Liljegren, J.C., Carhart, R.A., Lawday, P., Tschopp, S. and Sharp, R. (2008). Modeling the wet
   bulb globe temperature using standard meteorological measurements. Journal of Occupational and
   Environmental Hygiene 5(10), 645-655. [doi:10.1080/15459620802310770](https://doi.org/10.1080/15459620802310770)
4. Erbs, D.G., Klein, S.A. and Duffie, J.A. (1982). Estimation of the diffuse radiation fraction
   for hourly, daily and monthly-average global radiation. Solar Energy 28(4), 293-302.
5. ISO 7243:2017. Ergonomics of the thermal environment: assessment of heat stress using the WBGT
   (wet bulb globe temperature) index. [iso.org](https://www.iso.org/standard/67188.html)
6. US Army (2019). [WBGT aids safe work, training, exercise; sets flag conditions](https://www.army.mil/article/222263/wbgt_aids_safe_work_training_exercise_sets_flag_conditions);
   US Marine Corps, [Heat condition flags](https://www.ready.marines.mil/Stay-Informed/Natural-Hazards/Extreme-Heat/Flag-Conditions/).
7. Met Office. [Beaufort wind force scale](https://weather.metoffice.gov.uk/guides/coast-and-sea/beaufort-scale);
   US National Weather Service, [Beaufort scale](https://www.weather.gov/mfl/beaufort).
8. India Meteorological Department (2024). Cyclone Warning in India: Standard Operation Procedure
   (July 2024), Tables 1.1, 5.4, 6.7, 6.10.
   [RSMC New Delhi](https://rsmcnewdelhi.imd.gov.in/uploads/report/61/61_245057_Cyclone%20Warning%20SOP%20Booklet%20final.pdf)
9. Scheuerer, M. and Hamill, T.M. (2015). Statistical postprocessing of ensemble precipitation
   forecasts by fitting censored, shifted gamma distributions. Monthly Weather Review 143,
   4578-4596. [doi:10.1175/MWR-D-15-0061.1](https://doi.org/10.1175/MWR-D-15-0061.1)
10. thermofeel 2.3.0, ECMWF's thermal-comfort library (`calculate_wbgt_liljegren`), installed from
    PyPI.
