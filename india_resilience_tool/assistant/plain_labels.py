"""Plain, code-free metric names for the text Ask IRT shows to users (CHG-1116, wave 2, C-04).

User decision 2026-12-10: metric codes such as "(TX90p)" or "(TR, TN > 25°C)" stay in the
descriptions the model reads (``catalogue.ASSISTANT_LABELS`` and the metric cards) but not in
what users read; codes may appear only in method details. Each entry gives:

- ``name``: what a planner would call the measure, without codes or abbreviations;
- ``counts``: what one value means, with its unit in words, for the answer brief
  (design_chg1082_plain_answers.md §4, field ``metric``).

Written from each metric's registry description and units (``config.metrics_registry``).
Reviewed 2026-12-10 by a separate session (accuracy against the registry, plainness, distinct
names); its replacements are applied. Percentile metrics whose registry baseline is not 1990-2010
say "the recent past (the baseline period)" until the baseline actually used is confirmed.
"""

from __future__ import annotations

from typing import NamedTuple


class PlainLabel(NamedTuple):
    """A user-facing metric name and what one value of it counts."""

    name: str
    counts: str


PLAIN_LABELS: dict[str, PlainLabel] = {
    'txge30_hot_days': PlainLabel(
        "Days at or above 30 °C",
        "days a year when the daily high reaches 30 °C or more"),
    'txge35_extreme_heat_days': PlainLabel(
        "Days at or above 35 °C",
        "days a year when the daily high reaches 35 °C or more"),
    'tx90p_hot_days_pct': PlainLabel(
        "Unusually hot days",
        "share of days (%) when the daily high is above the level reached on only the hottest 10 % of days at that time of year in the recent past (the baseline period); about 10 % in the baseline itself"),
    'txx_annual_max': PlainLabel(
        "Hottest day of the year",
        "the highest daily high temperature in a year, in °C"),
    'tasmax_summer_mean': PlainLabel(
        "Average summer daytime high",
        "the average daily high from March to May, in °C"),
    'wsdi_warm_spell_days': PlainLabel(
        "Days in hot spells of 6 days or more",
        "days a year inside runs of 6 or more days in a row when the daily high is above the level reached on only the hottest 10 % of days at that time of year in the recent past (the baseline period)"),
    'hwfi_events_tmean_90p': PlainLabel(
        "Number of heatwaves (by daily high)",
        "heatwaves a year: runs of 5 or more days in a row when the daily high is above the level reached on only the hottest 10 % of days at that time of year in the recent past (the baseline period)"),
    'hwfi_tmean_90p': PlainLabel(
        "Heatwave days (by daily average temperature)",
        "days a year inside heatwaves: runs of days in a row when the daily average temperature is above the level reached on only the hottest 10 % of days at that time of year in the recent past (the baseline period)"),
    'hwa_heatwave_amplitude': PlainLabel(
        "Peak heatwave temperature",
        "the highest daily high in the year's most intense heatwave (5 or more days in a row above the local hottest-10 % level), in °C"),
    'tasmin_tropical_nights_gt25': PlainLabel(
        "Hot nights above 25 °C",
        "nights a year when the temperature stays above 25 °C"),
    'tasmin_tropical_nights_gt28': PlainLabel(
        "Very hot nights above 28 °C",
        "nights a year when the temperature stays above 28 °C"),
    'tn90p_warm_nights_pct': PlainLabel(
        "Unusually warm nights",
        "share of nights (%) when the overnight low is above the level reached on only the warmest 10 % of nights at that time of year in the recent past (the baseline period); about 10 % in the baseline itself"),
    'tnx_annual_max': PlainLabel(
        "Warmest night of the year",
        "the highest overnight low in a year, in °C"),
    'twb_annual_max': PlainLabel(
        "Highest wet-bulb temperature of the year (humid heat)",
        "the year's highest daily-average wet-bulb temperature, in °C (wet-bulb combines heat and humidity and reads lower than air temperature)"),
    'twb_annual_mean': PlainLabel(
        "Average wet-bulb temperature (humid heat)",
        "the yearly average of the daily wet-bulb temperature, in °C (wet-bulb combines heat and humidity and reads lower than air temperature)"),
    'twb_summer_mean': PlainLabel(
        "Average summer wet-bulb temperature (humid heat)",
        "the average daily wet-bulb temperature (heat and humidity combined) from March to May, in °C"),
    'twb_days_ge_28': PlainLabel(
        "Humid-heat days (wet-bulb 28 °C and above)",
        "days a year when the daily-average wet-bulb temperature (heat and humidity combined) is 28 °C or more"),
    'twb_days_ge_30': PlainLabel(
        "Humid-heat days (wet-bulb 30 °C and above)",
        "days a year when the daily-average wet-bulb temperature (heat and humidity combined) is 30 °C or more"),
    'wbgt_outdoor_route_b_annual_max': PlainLabel(
        "Peak heat stress in the sun",
        "the year's highest heat-stress index in direct sun (WBGT, which combines heat, humidity, sun and wind), in °C"),
    'wbgt_outdoor_route_b_annual_mean': PlainLabel(
        "Average heat stress in the sun",
        "the yearly average heat-stress index in direct sun (WBGT, which combines heat, humidity, sun and wind), in °C"),
    'wbgt_outdoor_route_b_days_ge_28': PlainLabel(
        "Heat-stress days in the sun (28 °C and above)",
        "days a year when the heat-stress index in direct sun (WBGT: heat, humidity, sun and wind) reaches 28 °C or more; can be a fraction because it averages across the district"),
    'wbgt_outdoor_route_b_days_ge_30': PlainLabel(
        "Heat-stress days in the sun (30 °C and above)",
        "days a year when the heat-stress index in direct sun (WBGT: heat, humidity, sun and wind) reaches 30 °C or more; can be a fraction because it averages across the district"),
    'wbgt_outdoor_route_b_days_ge_32': PlainLabel(
        "Heat-stress days in the sun (32 °C and above)",
        "days a year when the heat-stress index in direct sun (WBGT: heat, humidity, sun and wind) reaches 32 °C or more; can be a fraction because it averages across the district"),
    'wbgt_shade_stull_annual_mean': PlainLabel(
        "Average heat stress in the shade",
        "the yearly average of each day's peak heat-stress index in the shade (WBGT without direct sun: heat and humidity), in °C"),
    'wbgt_shade_stull_days_ge_28': PlainLabel(
        "Heat-stress days in the shade (28 °C and above)",
        "days a year when the heat-stress index in the shade (WBGT without direct sun: heat and humidity) peaks at 28 °C or more; can be a fraction because it averages across the district"),
    'wbgt_shade_stull_days_ge_30': PlainLabel(
        "Heat-stress days in the shade (30 °C and above)",
        "days a year when the heat-stress index in the shade (WBGT without direct sun: heat and humidity) peaks at 30 °C or more; can be a fraction because it averages across the district"),
    'wbgt_shade_stull_days_ge_32': PlainLabel(
        "Heat-stress days in the shade (32 °C and above)",
        "days a year when the heat-stress index in the shade (WBGT without direct sun: heat and humidity) peaks at 32 °C or more; can be a fraction because it averages across the district"),
    'tas_annual_mean': PlainLabel(
        "Average temperature",
        "the yearly average of the daily average temperature, in °C"),
    'tas_summer_mean': PlainLabel(
        "Average summer temperature",
        "the average temperature from March to May, in °C"),
    'tas_winter_mean': PlainLabel(
        "Average winter temperature",
        "the average temperature from December to February, in °C"),
    'tasmin_winter_mean': PlainLabel(
        "Average winter overnight low",
        "the average overnight low from December to February, in °C"),
    'tasmin_winter_min': PlainLabel(
        "Coldest winter night",
        "the lowest overnight low from December to February, in °C"),
    'tnn_annual_min': PlainLabel(
        "Coldest night of the year",
        "the lowest overnight low in a year, in °C"),
    'tnle10_cold_nights': PlainLabel(
        "Cold nights (10 °C or below)",
        "nights a year when the temperature falls to 10 °C or below"),
    'tnle10_consecutive_cold_nights': PlainLabel(
        "Longest run of cold nights (10 °C or below)",
        "the most nights in a row in a year when the overnight low falls to 10 °C or below"),
    'tnle5_severe_cold_nights': PlainLabel(
        "Severe cold nights (5 °C or below)",
        "nights a year when the temperature falls to 5 °C or below"),
    'txle15_cold_days': PlainLabel(
        "Cold days (15 °C or below)",
        "days a year when the daily high stays at 15 °C or below"),
    'tn10p_cool_nights_pct': PlainLabel(
        "Unusually cool nights",
        "share of nights (%) when the overnight low is below the level reached on only the coolest 10 % of nights at that time of year in 1990-2010; about 10 % in that period itself"),
    'tx10p_cool_days_pct': PlainLabel(
        "Unusually cool days",
        "share of days (%) when the daily high is below the level reached on only the coolest 10 % of days at that time of year in 1990-2010; about 10 % in that period itself"),
    'csdi_cold_spell_days': PlainLabel(
        "Cold spell days",
        "days a year inside runs of 6 or more nights in a row when the overnight low is below the level reached on only the coldest 10 % of nights at that time of year in 1990-2010"),
    'pr_max_1day_precip': PlainLabel(
        "Wettest day of the year",
        "the most rain on any single day in a year, in mm"),
    'pr_max_5day_precip': PlainLabel(
        "Wettest five days of the year",
        "the most rain in any five days in a row in a year, in mm"),
    'r20mm_very_heavy_precip_days': PlainLabel(
        "Very heavy rain days",
        "days a year with 20 mm of rain or more"),
    'r95p_very_wet_precip': PlainLabel(
        "Rain from very wet days",
        "rain in a year that falls on very wet days (days wetter than 95 % of rainy days in the recent past, the baseline period), in mm"),
    'r99p_extreme_wet_precip': PlainLabel(
        "Rain from extremely wet days",
        "rain in a year that falls on extremely wet days (days wetter than 99 % of rainy days in the recent past, the baseline period), in mm"),
    'r95ptot_contribution_pct': PlainLabel(
        "Share of rain from very wet days",
        "the share (%) of a year's rain on rainy days that falls on very wet days (days wetter than 95 % of rainy days in the baseline period)"),
    'r95p_interannual_variability': PlainLabel(
        "Year-to-year swing in rain from very wet days",
        "how much the yearly rain from very wet days varies across the years of the chosen period (spread divided by average, a ratio; higher means less steady)"),
    'cwd_consecutive_wet_days': PlainLabel(
        "Longest wet spell",
        "the longest run of days in a year with at least 1 mm of rain"),
    'pr_consecutive_dry_days_lt1mm': PlainLabel(
        "Longest dry spell",
        "the longest run of days in a year with less than 1 mm of rain"),
    'aridity_index_p_over_pet': PlainLabel(
        "Rainfall against evaporation demand (aridity)",
        "yearly rainfall divided by the water that heat would evaporate from soil and plants if it were there (a ratio; lower means drier; below 0.65 counts as dryland, below 0.20 as arid)"),
    'spi3_count_months_lt_minus1': PlainLabel(
        "Months in 3-month rainfall drought",
        "months a year when rainfall over the past three months is well below normal for that place and season (moderate drought or worse)"),
    'spi3_count_events_lt_minus1': PlainLabel(
        "3-month rainfall drought episodes",
        "separate drought episodes a year, each a run of months when rainfall over the past three months is well below normal (moderate drought or worse)"),
    'spi3_max_spell_lt_minus1': PlainLabel(
        "Longest 3-month rainfall drought",
        "the longest run of months within any one year of the period when rainfall over the past three months was well below normal (moderate drought or worse), in months"),
    'spi6_count_events_lt_minus1': PlainLabel(
        "6-month rainfall drought episodes",
        "separate drought episodes a year, each a run of months when rainfall over the past six months is well below normal (moderate drought or worse)"),
    'spi6_max_spell_lt_minus1': PlainLabel(
        "Longest 6-month rainfall drought",
        "the longest run of months within any one year of the period when rainfall over the past six months was well below normal (moderate drought or worse), in months"),
    'spi12_count_events_lt_minus1': PlainLabel(
        "12-month rainfall drought episodes",
        "separate drought episodes a year, each a run of months when rainfall over the past twelve months is well below normal (moderate drought or worse)"),
    'spi12_max_spell_lt_minus1': PlainLabel(
        "Longest 12-month rainfall drought",
        "the longest run of months within any one year of the period when rainfall over the past twelve months was well below normal (moderate drought or worse), in months"),
    'jrc_flood_depth_rp100': PlainLabel(
        "Flood depth in a 1-in-100-year river flood",
        "water depth in the deeper parts of the flooded land (only 5 % of flooded ground is deeper) in a flood with a 1 % chance each year, in metres; present-day map, not a climate projection"),
    'jrc_flood_extent_rp100': PlainLabel(
        "Share of area flooded in a 1-in-100-year river flood",
        "share (%) of the area under water in a river flood with a 1 % chance each year; present-day map, not a climate projection"),
    'relative_sea_level_change_mm': PlainLabel(
        "Sea-level rise",
        "how much higher the sea stands against the land than in 1995-2014, in mm, projected for a single year (for example 2050 for 2040-2060); coastal areas only"),
}


def plain_name(slug: str, fallback: str) -> str:
    """The user-facing name for ``slug``; ``fallback`` (the model-facing label) when none is written."""
    entry = PLAIN_LABELS.get(slug)
    return entry.name if entry else fallback
