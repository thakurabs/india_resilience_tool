# CRAVIS Atlas inventory

Status: Read on 2026-11-10 (CHG-0825). Describes what the public Atlas showed on
that date; it is not a statement about what the Ask CRAVIS assistant can reach.

## How this was gathered

The Atlas at `https://cravis.ai/visualisation-tool` is public. It was opened
without signing in, and the inventory was read from the catalogue files and the
district data the page itself loads, plus the options visible in its menus. No
question was sent to Ask CRAVIS and none of the monthly allowance was used.
CRAVIS is operated by CEEW.

## Places and time

| Aspect | What the Atlas holds |
|---|---|
| Places | 734 districts; a grid view is offered as an alternative to district boundaries |
| Observed history | India Meteorological Department (IMD) yearly values, 1981 to 2022 |
| Projections | One regional climate model, labelled "CMIP5-CORDEX (IITM-RegCM4)", yearly values 2006 to 2099 |
| Scenarios | RCP 4.5 ("less emission") and RCP 8.5 ("more emission"); a separate "warming scenarios" mode |
| Periods | Historical 1981-2010 and 2011-2024; projected 2031-2050 and 2051-2070 |
| Values per district and period | Mean, minimum and its year, maximum and its year, change; a trend per decade is shown |
| Model spread | None. One value per district and year; no per-model values |

The 2011-2024 label is the Atlas's own; the observed yearly series in the data
loaded for the default indicator ended at 2022.

## Climate indicators

There are 18 indicators, 82 counting monthly and seasonal versions.

| Group | Indicators |
|---|---|
| Temperature and rainfall basics | Maximum, minimum, and average temperature; total rainfall. Each is available annually, for every month, and for three seasons (summer, monsoon, post-monsoon) |
| Heat | Days with maximum temperature above 35 °C; days above 40 °C; days with minimum temperature above 20 °C; days above 25 °C; highest maximum temperature in a year; average day-night temperature difference; cooling degree days (base 22 °C) |
| Cold | Heating degree days (base 15.5 °C) |
| Rainfall | Wet days; wet days in the extended monsoon; heaviest 1-day rainfall; heaviest 3-day rainfall; heaviest 3-month rainfall; longest dry spell |

Not present: humid heat (wet-bulb or WBGT), drought indices such as SPI or
aridity, sea level, and cold-night or cold-spell counts.

## Ready-made risk indices

Six indices, each a score shown in five classes from Very Low to Very High. Each
is attributed to an outside source; none is described as built within CRAVIS
from its own climate indicators.

| Index | Stated source | Stated basis |
|---|---|---|
| Heat | CEEW | "CEEW Study on Heat risk" |
| Flood | Hydrosense Lab, IIT Delhi | District Flood Susceptibility Index |
| Cyclone | IMD Pune | Historical events from the IMD hazard atlas |
| Lightning | IMD Pune | Historical events from the IMD hazard atlas |
| Forest fire | Forest Survey of India | Historical fire alerts |
| Landslide | Geological Survey of India | Landslide susceptibility mapping and the landslide inventory |

## Sector and exposure layers

| Sector | Layers |
|---|---|
| Power | Power plant locations and capacity for coal, gas, oil, hydro, solar, and wind |
| Agriculture | District production of wheat, rice, sugarcane, and cotton |
| Extreme events | Flood-susceptible area share (1998-2022); forest fire frequency (2022-24); cyclone return period; lightning days (1969-2019 average); total landslides |
| Land cover | District shares of water, crops, trees, shrubs, built-up, and barren land; a 2025 land-cover raster |
| Public health | Locations of secondary and tertiary healthcare facilities (2023) |
| Infrastructure | Data centre locations |
| Population | District population for 2025 |
| Water | Reservoir locations and usable capacity |

The Atlas also lets a signed-in user upload their own data.

## Comparison with the IRT data delivery

| Aspect | CRAVIS Atlas | IRT delivery (`shared_data_20261029`) |
|---|---|---|
| Places | 734 districts, plus a grid view | 784 districts and 7,137 blocks |
| Climate indicators | 18 | 60 |
| Observed history | Yes, IMD | None; historical values are modelled |
| Rainfall totals | Yes, monthly and seasonal | None |
| Humid heat, drought indices, sea level | None | Yes |
| Projection models | One | 18 to 24, depending on the metric |
| Model spread | None | Per-model yearly series for 56 of 60 metrics |
| Scenarios | RCP 4.5, RCP 8.5 | SSP2-4.5, SSP5-8.5 |
| Ready-made risk indices | Six, from outside sources | None; composites were retired |
| Exposure and sector layers | Yes | None |

RCP and SSP scenarios are different families and must not be treated as
equivalent without documented support. A difference in source or method is not
by itself a gap in either product.

## Not covered by this inventory

- The warming-scenarios mode and its warming levels.
- The grid view and its resolution.
- The Resources page, including methodology documents, Heat Action Plans, and
  CSV downloads.
- How the risk indices are calculated, beyond the one-line source statements.
- Whether the Ask CRAVIS assistant reads the same data as the Atlas.
