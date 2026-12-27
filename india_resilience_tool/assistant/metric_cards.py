"""Metric cards: what each permitted metric measures and which questions it can inform (CHG-1014).

DRAFT, awaiting scientific review. No runtime code reads these cards yet. They are the
knowledge the model will use to choose metrics itself (ARCHITECTURE.md "Direction",
rulings 1 and 9), so each field is short and written in plain language.

Fields:
    family: hazard group used to shortlist cards for a question.
    measures: one or two sentences on the quantity, units and time window.
    use_for: kinds of question the metric can inform.
    not_for: what it cannot establish, and common misreadings.
    related: (slug, distinction) pairs for metrics it is easily confused with.
    notes: data caveats a user needs to interpret a value.

Facts common to every climate-model metric, stated once here and to be shown by code:
values are NEX-GDDP-CMIP6 model output, not observations; "historical" model runs end in
2014; scenarios are SSP2-4.5 and SSP5-8.5; periods are 20-year windows (1990–2010
reference, 2020–2040, 2040–2060, 2060–2080); district and block values are area-weighted
averages of grid-cell results; the ensemble statistic is the mean or median across models.

Sources: ``config/metrics_registry.py`` descriptions and ``docs/technical_guidance_note.md``.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace

#: Review status for every card until a scientist signs it off.
DRAFT = "draft"


@dataclass(frozen=True)
class MetricCard:
    """Plain-language description of one permitted metric for metric selection."""

    slug: str
    family: str
    measures: str
    use_for: tuple[str, ...]
    not_for: str
    related: tuple[tuple[str, str], ...] = field(default_factory=tuple)
    notes: str = ""
    status: str = DRAFT


_RELATIVE = ("Thresholds are set from each place's own past climate, so the value is near the "
             "percentile's share everywhere in the reference period. It shows change relative to local "
             "conditions, not which place is hottest or coldest.")
_SPI = ("SPI compares rainfall with each place's own 1981–2010 rainfall distribution. A dry region and a wet "
        "region can show the same SPI. It does not include evaporation, soil moisture, groundwater or reservoirs.")
_WBGT_OUTDOOR = ("Estimated from daily temperature and humidity with solar radiation and wind, bias-corrected "
                 "against the UHE-Daily reference (1985–2014). It is an environmental estimate for an average "
                 "sunny location, not a measurement at a worksite.")
_WBGT_SHADE = ("Estimated from daily temperature and humidity for shaded conditions, bias-corrected against "
               "the UHE-Daily reference (1985–2014). It leaves out direct sunshine, so it understates exposure "
               "in the sun.")
_TWB = ("Estimated from daily mean temperature and relative humidity (Stull 2011) and bias-corrected "
        "against ERA5 (release qdm_v1, 19 models). A daily-mean estimate is lower than the afternoon peak.")

CARDS: tuple[MetricCard, ...] = (
    # ----- Daytime heat -----------------------------------------------------------------
    MetricCard(
        "txge35_extreme_heat_days", "daytime heat",
        "Days per year when the daily maximum temperature reaches 35°C or more.",
        ("how often places get very hot days", "ranking places by frequency of extreme daytime heat",
         "how the number of very hot days changes by mid-century"),
        "Ignores humidity and night-time heat. It counts days; it does not say how hot they get.",
        (("txge30_hot_days", "lower 30°C threshold; saturates in hot plains"),
         ("txx_annual_max", "the single hottest day, not how often"),
         ("tx90p_hot_days_pct", "hot relative to local climate, not an absolute 35°C"),
         # CHG-1269: g1q PD-03 answered "heatwave days" with this measure.
         ("hwfi_tmean_90p", "heatwave days: days inside sustained hot spells relative to local climate, not a fixed "
                            "35°C threshold"))),
    MetricCard(
        "txge30_hot_days", "daytime heat",
        "Days per year when the daily maximum temperature reaches 30°C or more.",
        ("warm-season length in cooler or hilly places", "change in hot days where 35°C is rarely reached"),
        "In most of the plains almost every day of the warm season passes 30°C, so it separates places poorly there.",
        (("txge35_extreme_heat_days", "35°C threshold; better for extreme heat in the plains"),)),
    MetricCard(
        "txx_annual_max", "daytime heat",
        "The highest daily maximum temperature of the year, in °C, averaged over the period.",
        ("peak heat intensity", "how hot the hottest day gets now and in future"),
        "One day per year; says nothing about how often or how long hot conditions last.",
        (("txge35_extreme_heat_days", "frequency of hot days"),
         ("hwa_heatwave_amplitude", "peak day within the hottest heatwave spell"))),
    MetricCard(
        "tasmax_summer_mean", "daytime heat",
        "Average daily maximum temperature over March–May, in °C.",
        ("typical pre-monsoon daytime heat", "comparing seasonal daytime temperatures between places"),
        "An average; it hides extremes. March–May misses heat in June before the monsoon arrives in the north.",
        (("tas_summer_mean", "daily mean, not daily maximum"),
         ("txx_annual_max", "single hottest day"))),
    MetricCard(
        "tx90p_hot_days_pct", "daytime heat",
        "Percentage of days when the daily maximum temperature is above the local 90th percentile for that "
        "time of year (1981–2010 reference).",
        ("how much more often unusually hot days occur than in the past", "change in locally unusual heat"),
        "Not for counting 'hot days' as people usually mean it: use the counts of days at or above 30°C or 35°C. "
        "Despite the shared name, this is the share of days that are unusually hot for that place. "
        "Not a measure of absolute heat. " + _RELATIVE,
        (("txge35_extreme_heat_days", "absolute 35°C threshold, comparable between places"),),
        "About 10% everywhere in the reference period by construction."),
    MetricCard(
        "wsdi_warm_spell_days", "heatwaves",
        "Days per year inside warm spells: runs of at least 6 days with daily maximum above the local 90th "
        "percentile (1981–2010 reference).",
        ("how much time is spent in prolonged locally unusual heat", "'warm spells', 'how long hot spells last'"),
        "About runs of hot days; for hot nights use Tropical Nights. "
        "Relative to local climate; a warm spell in a hill district can be much cooler than an ordinary day in the "
        "plains. " + _RELATIVE,
        (("hwfi_tmean_90p", "uses daily mean temperature and 5-day spells"),
         ("hwfi_events_tmean_90p", "counts spells, not days"))),
    MetricCard(
        "hwfi_tmean_90p", "heatwaves",
        "Days per year inside heatwave spells: runs of at least 5 days with daily mean temperature above the "
        "local 90th percentile (1981–2010 reference).",
        ("time spent in sustained hot spells", "persistence of heat, day and night combined",
         "'heatwave days', 'time spent in warm spells'"),
        "Relative to local climate and not an IMD heatwave declaration. " + _RELATIVE,
        (("hwfi_events_tmean_90p", "number of spells, based on daily maximum"),
         ("wsdi_warm_spell_days", "daily maximum and 6-day spells"))),
    MetricCard(
        "hwfi_events_tmean_90p", "heatwaves",
        "Number of separate heatwave spells per year: runs of at least 5 days with daily maximum temperature "
        "above the local 90th percentile (1981–2010 reference).",
        ("how often heatwave episodes occur",),
        "Counts episodes, not their length or intensity. Relative to local climate; not an IMD heatwave declaration.",
        (("hwfi_tmean_90p", "days in spells, based on daily mean"),),
        "Computed from daily maximum temperature, following IMD heatwave practice; the 'tmean' in the slug is "
        "historical."),
    MetricCard(
        "hwa_heatwave_amplitude", "heatwaves",
        "Peak daily maximum temperature, in °C, within the year's hottest heatwave spell (spells of at least 5 "
        "days above the local 90th percentile, 1981–2010 reference).",
        ("how intense the worst heatwave of the year gets",),
        "Describes one spell per year; not frequency or duration.",
        (("txx_annual_max", "hottest day of the year, whether or not in a spell"),)),
    # ----- Night-time heat --------------------------------------------------------------
    MetricCard(
        "tasmin_tropical_nights_gt25", "night-time heat",
        "Nights per year when the daily minimum temperature stays above 25°C. The default for 'tropical nights' when no "
        "threshold is given (user ruling 2026-12-05): the international ETCCDI index counts nights above 20°C, which is "
        "not published, and 25°C is the nearest published threshold.",
        ("lack of night-time relief from heat", "ranking places by warm nights"),
        "Ignores humidity and daytime heat.",
        (("tasmin_tropical_nights_gt28", "stricter 28°C threshold"),
         ("tnx_annual_max", "the single warmest night"),
         ("tn90p_warm_nights_pct", "warm relative to local climate"))),
    MetricCard(
        "tasmin_tropical_nights_gt28", "night-time heat",
        "Nights per year when the daily minimum temperature stays above 28°C. Use only when the user names 28°C or asks "
        "for very warm nights; plain 'tropical nights' means the 25°C count.",
        ("very warm nights in the hottest places",),
        "Rare outside the hottest and most humid places, so many places read zero.",
        (("tasmin_tropical_nights_gt25", "25°C threshold; more places have values"),)),
    MetricCard(
        "tnx_annual_max", "night-time heat",
        "The highest daily minimum temperature of the year (the warmest night), in °C.",
        ("how warm the warmest night gets",),
        "One night per year; not how often warm nights occur.",
        (("tasmin_tropical_nights_gt25", "frequency of warm nights"),)),
    MetricCard(
        "tn90p_warm_nights_pct", "night-time heat",
        "Percentage of nights with daily minimum temperature above the local 90th percentile for that time of "
        "year (1981–2010 reference).",
        ("change in locally unusual warm nights",),
        "Not warm spells (runs of hot days): for warm spells use WSDI. "
        "Not a measure of absolute night-time heat. " + _RELATIVE,
        (("tasmin_tropical_nights_gt25", "absolute 25°C threshold"),),
        "About 10% everywhere in the reference period by construction."),
    # ----- Average temperature ----------------------------------------------------------
    MetricCard(
        "tas_annual_mean", "average temperature",
        "Annual average of daily mean temperature, in °C.",
        ("overall warming", "comparing typical temperatures between places"),
        "Hides extremes and seasons; a small change in the mean can hide a large change in hot days. Not what "
        "'the mean' or 'the average' means in a follow-up: there it is the ensemble statistic of the metric already "
        "shown.",
        (("tas_summer_mean", "March–May only"),)),
    MetricCard(
        "tas_summer_mean", "average temperature",
        "Average daily mean temperature over March–May, in °C.",
        ("typical pre-monsoon temperature", "seasonal warming"),
        "An average of day and night; not peak heat.",
        (("tasmax_summer_mean", "daily maximum, not daily mean"),
         ("twb_summer_mean", "includes humidity"))),
    MetricCard(
        "tas_winter_mean", "cold",
        "Average daily mean temperature over December–February, in °C. Lower values mean colder winters.",
        ("typical winter temperature", "winter warming"),
        "An average; it hides cold spells and the coldest nights.",
        (("tasmin_winter_mean", "night-time minimum"), ("tnn_annual_min", "coldest night"))),
    # ----- Humid heat --------------------------------------------------------------------
    MetricCard(
        "twb_days_ge_28", "humid heat",
        "Days per year with estimated daily wet-bulb temperature of 28°C or more.",
        ("how often hot and humid conditions occur", "humid heat stress on the body"),
        "No sunshine or wind; not a workplace heat-stress standard.",
        (("twb_days_ge_30", "stricter 30°C threshold"),
         ("wbgt_outdoor_route_b_days_ge_30", "outdoor WBGT includes sunshine and wind"),
         ("txge35_extreme_heat_days", "dry daytime heat only")),
        _TWB),
    MetricCard(
        "twb_days_ge_30", "humid heat",
        "Days per year with estimated daily wet-bulb temperature of 30°C or more.",
        ("very severe humid heat",),
        "Rare in the reference period, so many places read zero. No sunshine or wind.",
        (("twb_days_ge_28", "28°C threshold"),), _TWB),
    MetricCard(
        "twb_annual_max", "humid heat",
        "The highest daily wet-bulb temperature estimate of the year, in °C.",
        ("peak humid heat",),
        "A daily-mean estimate, not the afternoon peak; one day per year.",
        (("twb_days_ge_28", "frequency of humid-heat days"),), _TWB),
    MetricCard(
        "twb_annual_mean", "humid heat",
        "Annual average of daily wet-bulb temperature estimates, in °C.",
        ("overall humidity-adjusted warmth",),
        "An annual average; hides seasonal peaks.",
        (("twb_summer_mean", "March–May only"),), _TWB),
    MetricCard(
        "twb_summer_mean", "humid heat",
        "Average daily wet-bulb temperature over March–May, in °C.",
        ("typical pre-monsoon humid heat",),
        "Misses the humid monsoon months, when wet-bulb temperatures are often highest in the east and on coasts.",
        (("tas_summer_mean", "temperature without humidity"),), _TWB),
    # ----- Heat stress on the body (WBGT) ----------------------------------------------
    MetricCard(
        "wbgt_outdoor_route_b_days_ge_30", "workplace heat stress",
        "Days per year when estimated outdoor wet-bulb globe temperature (WBGT) reaches 30°C or more.",
        ("heat stress for people working or active outdoors", "ranking places for outdoor-worker protection"),
        "Not a measurement at any site; ignores clothing, workload, acclimatisation and shade.",
        (("wbgt_outdoor_route_b_days_ge_28", "lower 28°C threshold"),
         ("wbgt_shade_stull_days_ge_30", "shaded conditions, no sunshine"),
         ("twb_days_ge_28", "humid heat without sunshine or wind")),
        _WBGT_OUTDOOR),
    MetricCard(
        "wbgt_outdoor_route_b_days_ge_28", "workplace heat stress",
        "Days per year when estimated outdoor WBGT reaches 28°C or more.",
        ("outdoor heat stress at a lower, more frequent level",),
        "Saturates in the hottest places. Not a site measurement.",
        (("wbgt_outdoor_route_b_days_ge_30", "30°C threshold"),), _WBGT_OUTDOOR),
    MetricCard(
        "wbgt_outdoor_route_b_days_ge_32", "workplace heat stress",
        "Days per year when estimated outdoor WBGT reaches 32°C or more.",
        ("severe outdoor heat stress",),
        "Rare in many places in the reference period. Not a site measurement.",
        (("wbgt_outdoor_route_b_days_ge_30", "30°C threshold"),), _WBGT_OUTDOOR),
    MetricCard(
        "wbgt_outdoor_route_b_annual_max", "workplace heat stress",
        "Highest daily outdoor WBGT estimate of the year, in °C.",
        ("peak outdoor heat stress",),
        "One day per year; not frequency.",
        (("wbgt_outdoor_route_b_days_ge_30", "frequency of high-WBGT days"),), _WBGT_OUTDOOR),
    MetricCard(
        "wbgt_outdoor_route_b_annual_mean", "workplace heat stress",
        "Annual average of daily outdoor WBGT estimates, in °C.",
        ("overall outdoor heat-stress level",),
        "An annual average; hides the hot season.",
        (("wbgt_outdoor_route_b_days_ge_30", "frequency of high-WBGT days"),), _WBGT_OUTDOOR),
    MetricCard(
        "wbgt_shade_stull_days_ge_30", "workplace heat stress",
        "Days per year when estimated daily peak WBGT in shade reaches 30°C or more.",
        ("heat stress for indoor or shaded work without cooling",),
        "Excludes direct sunshine; not for outdoor work in the sun.",
        (("wbgt_outdoor_route_b_days_ge_30", "outdoor, with sunshine and wind"),
         ("wbgt_shade_stull_days_ge_28", "28°C threshold")),
        _WBGT_SHADE + " The slug says stull; the method is CarbonPlan's shade formula."),
    MetricCard(
        "wbgt_shade_stull_days_ge_28", "workplace heat stress",
        "Days per year when estimated daily peak WBGT in shade reaches 28°C or more.",
        ("shaded heat stress at a lower, more frequent level",),
        "Excludes direct sunshine.",
        (("wbgt_shade_stull_days_ge_30", "30°C threshold"),), _WBGT_SHADE),
    MetricCard(
        "wbgt_shade_stull_days_ge_32", "workplace heat stress",
        "Days per year when estimated daily peak WBGT in shade reaches 32°C or more.",
        ("severe shaded heat stress",),
        "Excludes direct sunshine; rare in many places in the reference period.",
        (("wbgt_shade_stull_days_ge_30", "30°C threshold"),), _WBGT_SHADE),
    MetricCard(
        "wbgt_shade_stull_annual_mean", "workplace heat stress",
        "Annual average of daily peak shaded WBGT estimates, in °C.",
        ("overall shaded heat-stress level",),
        "An annual average; hides the hot season. Excludes direct sunshine.",
        (("wbgt_shade_stull_days_ge_30", "frequency of high-WBGT days"),), _WBGT_SHADE),
    # ----- Cold ---------------------------------------------------------------------------
    MetricCard(
        "tnle10_cold_nights", "cold",
        "Nights per year when the daily minimum temperature falls to 10°C or below.",
        ("how often cold nights occur in the plains and central India",),
        "Near zero in the south and on coasts; near year-round in high mountains.",
        (("tnle5_severe_cold_nights", "stricter 5°C threshold"),
         ("tnle10_consecutive_cold_nights", "longest run, not total count"))),
    MetricCard(
        "tnle5_severe_cold_nights", "cold",
        "Nights per year when the daily minimum temperature falls to 5°C or below.",
        ("severe night-time cold",),
        "Zero in much of the country.",
        (("tnle10_cold_nights", "10°C threshold"),)),
    MetricCard(
        "tnle10_consecutive_cold_nights", "cold",
        "The longest run of consecutive nights per year with minimum temperature at or below 10°C.",
        ("how long cold spells last",),
        "One run per year; not the total number of cold nights.",
        (("tnle10_cold_nights", "total cold nights"), ("csdi_cold_spell_days", "cold relative to local climate"))),
    MetricCard(
        "txle15_cold_days", "cold",
        "Days per year when the daily maximum temperature stays at or below 15°C.",
        ("cold days with little daytime warming",),
        "Mostly confined to the north and the mountains.",
        (("tnle10_cold_nights", "night-time cold"),)),
    MetricCard(
        "tnn_annual_min", "cold",
        "The lowest daily minimum temperature of the year (the coldest night), in °C. Lower means colder.",
        ("how cold the coldest night gets",),
        "One night per year; not how often cold nights occur.",
        (("tasmin_winter_min", "coldest December–February night"),)),
    MetricCard(
        "tasmin_winter_min", "cold",
        "The lowest daily minimum temperature in December–February, in °C. Lower means colder.",
        ("coldest winter night",),
        "One night per season.",
        (("tnn_annual_min", "coldest night in the whole year"),)),
    MetricCard(
        "tasmin_winter_mean", "cold",
        "Average daily minimum temperature over December–February, in °C. Lower means colder nights.",
        ("typical winter night-time temperature",),
        "An average; hides cold spells.",
        (("tas_winter_mean", "daily mean, not minimum"),)),
    MetricCard(
        "csdi_cold_spell_days", "cold",
        "Days per year inside cold spells: runs of at least 6 days with minimum temperature below the local 10th "
        "percentile (1990–2010 reference).",
        ("time spent in locally unusual cold spells",),
        "Relative to local climate; usually falls with warming. " + _RELATIVE,
        (("tnle10_consecutive_cold_nights", "absolute 10°C threshold"),)),
    MetricCard(
        "tn10p_cool_nights_pct", "cold",
        "Percentage of nights with minimum temperature below the local 10th percentile (1990–2010 reference).",
        ("change in locally unusual cool nights",),
        "Not a measure of absolute cold. " + _RELATIVE,
        (("tnle10_cold_nights", "absolute 10°C threshold"),),
        "About 10% everywhere in the reference period by construction."),
    MetricCard(
        "tx10p_cool_days_pct", "cold",
        "Percentage of days with maximum temperature below the local 10th percentile (1990–2010 reference).",
        ("change in locally unusual cool days",),
        "Not a measure of absolute cold. " + _RELATIVE,
        (("txle15_cold_days", "absolute 15°C threshold"),),
        "About 10% everywhere in the reference period by construction."),
    # ----- Extreme rainfall -----------------------------------------------------------
    MetricCard(
        "pr_max_1day_precip", "extreme rainfall",
        "The year's largest one-day rainfall total, in mm.",
        ("intensity of the heaviest rain day", "short-duration flash-flood and drainage concern",
         "'wettest day of the year', 'heaviest one-day rain'"),
        "Not a count of rain days: for 'how many heavy rain days' use R20mm. "
        "Not flood depth or extent; ignores terrain, drainage and river flow.",
        (("pr_max_5day_precip", "five-day totals, for multi-day events"),
         ("r20mm_very_heavy_precip_days", "how often heavy rain days occur"),
         # CHG-1269: the river-flood snapshot went unmentioned in 4 of 5 PD-11 runs (flood risk, Kosi belt).
         ("jrc_flood_extent_rp100", "river flooding itself: share of area flooded in a 100-year river flood, a present-day snapshot with no future period"))),
    MetricCard(
        "pr_max_5day_precip", "extreme rainfall",
        "The year's largest five-day rainfall total, in mm.",
        ("multi-day heavy rain events", "river and landslide concern from sustained rain", "'wettest five days'"),
        "Not flood depth or extent.",
        (("pr_max_1day_precip", "single heaviest day"),
         ("jrc_flood_depth_rp100", "modelled river flood depth"),
         ("jrc_flood_extent_rp100", "river flooding itself: share of area flooded in a 100-year river flood, a present-day snapshot with no future period"))),
    MetricCard(
        "r20mm_very_heavy_precip_days", "extreme rainfall",
        "Days per year with 20 mm of rain or more.",
        ("how often heavy rain days occur",
         "any question counting rain days: 'heavy rain days', 'very heavy rain days', 'extreme rainfall days'"),
        "Not the amount of rain on the wettest day (Rx1day) or over five days (Rx5day). "
        "A fixed threshold: common in wet regions, rare in dry ones.",
        (("r95p_very_wet_precip", "rain on locally extreme days"),
         ("jrc_flood_extent_rp100", "river flooding itself: share of area flooded in a 100-year river flood, a present-day snapshot with no future period"))),
    MetricCard(
        "r95p_very_wet_precip", "extreme rainfall",
        "Annual rainfall that falls on very wet days (above the local 95th percentile of wet days, 1981–2010), "
        "in mm.",
        ("how much rain comes from locally heavy days",),
        "An amount of rain (mm), not a count of days. "
        "Relative to local climate; not comparable as absolute intensity between wet and dry regions.",
        (("r95ptot_contribution_pct", "the same rain as a share of the total"),
         ("r99p_extreme_wet_precip", "99th percentile, rarer days"),
         ("jrc_flood_extent_rp100", "river flooding itself: share of area flooded in a 100-year river flood, a present-day snapshot with no future period"))),
    MetricCard(
        "r99p_extreme_wet_precip", "extreme rainfall",
        "Annual rainfall that falls on extremely wet days (above the local 99th percentile of wet days, "
        "1981–2010), in mm.",
        ("rain from the rarest heavy days",),
        "An amount of rain (mm), not a count of days. Relative to local climate; many years have zero.",
        (("r95p_very_wet_precip", "95th percentile"),
         ("jrc_flood_extent_rp100", "river flooding itself: share of area flooded in a 100-year river flood, a present-day snapshot with no future period"))),
    MetricCard(
        "r95ptot_contribution_pct", "extreme rainfall",
        "Share of annual wet-day rainfall that comes from very wet days (above the local 95th percentile of wet "
        "days, 1981–2010), in %.",
        ("whether rain is becoming more concentrated in heavy events",),
        "A share; a rising value can coincide with falling total rainfall.",
        (("r95p_very_wet_precip", "the amount in mm"),)),
    MetricCard(
        "r95p_interannual_variability", "extreme rainfall",
        "Year-to-year variability of very-wet-day rainfall within a period: the coefficient of variation of "
        "annual R95p (ratio), computed for each climate model and summarised across models (CHG-1041).",
        ("how erratic heavy-rain years are", "hydropower and water-supply planning"),
        "Variability of heavy-rain totals, not of total annual rainfall.",
        (("r95p_very_wet_precip", "the average amount"),)),
    MetricCard(
        "cwd_consecutive_wet_days", "wet and dry spells",
        "The longest run of consecutive days with at least 1 mm of rain each year.",
        ("length of continuous rainy spells",),
        "Says nothing about rain amounts.",
        (("pr_consecutive_dry_days_lt1mm", "dry spells"),)),
    # ----- Drought and aridity -------------------------------------------------------
    MetricCard(
        "pr_consecutive_dry_days_lt1mm", "drought",
        "The longest run of consecutive days with less than 1 mm of rain each year.",
        ("length of dry spells", "dry-season length"),
        "In much of India it mostly measures the normal dry season, not drought. No evaporation or soil moisture.",
        (("spi3_count_months_lt_minus1", "rainfall below each place's normal"),)),
    MetricCard(
        "spi3_count_months_lt_minus1", "drought",
        "Months per year with three-month SPI below −1 (moderately dry compared with local normal rainfall).",
        ("how often seasonal meteorological drought occurs",),
        _SPI,
        (("spi3_count_events_lt_minus1", "number of separate episodes"),
         ("spi6_count_events_lt_minus1", "six-month window, longer droughts"),
         ("aridity_index_p_over_pet", "overall dryness of the climate"))),
    MetricCard(
        "spi3_count_events_lt_minus1", "drought",
        "Separate episodes per year with three-month SPI below −1.",
        ("how often short drought episodes start",),
        _SPI,
        (("spi3_count_months_lt_minus1", "months in drought"),)),
    MetricCard(
        "spi3_max_spell_lt_minus1", "drought",
        "The longest run of months within a year with three-month SPI below −1, taking the worst year in the "
        "period.",
        ("the longest seasonal drought spell",),
        _SPI + " The period value is the maximum, not the average year.",
        (("spi3_count_months_lt_minus1", "average months per year"),)),
    MetricCard(
        "spi6_count_events_lt_minus1", "drought",
        "Separate episodes per year with six-month SPI below −1.",
        ("how often medium-term drought episodes occur",),
        _SPI,
        (("spi3_count_events_lt_minus1", "three-month window"), ("spi12_count_events_lt_minus1", "twelve-month window"))),
    MetricCard(
        "spi6_max_spell_lt_minus1", "drought",
        "The longest run of months within a year with six-month SPI below −1, taking the worst year in the period.",
        ("the longest medium-term drought spell",),
        _SPI + " The period value is the maximum, not the average year.",
        (("spi6_count_events_lt_minus1", "number of episodes"),)),
    MetricCard(
        "spi12_count_events_lt_minus1", "drought",
        "Separate episodes per year with twelve-month SPI below −1.",
        ("long-term rainfall deficits relevant to water supply",),
        _SPI,
        (("spi6_count_events_lt_minus1", "six-month window"),)),
    MetricCard(
        "spi12_max_spell_lt_minus1", "drought",
        "The longest run of months within a year with twelve-month SPI below −1, taking the worst year in the "
        "period.",
        ("the longest long-term drought spell",),
        _SPI + " The period value is the maximum, not the average year.",
        (("spi12_count_events_lt_minus1", "number of episodes"),)),
    MetricCard(
        "aridity_index_p_over_pet", "drought",
        "Annual rainfall divided by potential evapotranspiration (ratio). Lower values mean a drier climate: below "
        "0.05 hyper-arid, 0.05–0.20 arid, 0.20–0.50 semi-arid, 0.50–0.65 dry sub-humid.",
        ("how dry the climate is overall", "whether a place is moving towards a drier class"),
        "Long-term climate dryness, not drought episodes. Potential evapotranspiration uses only temperature "
        "(Hargreaves–Samani).",
        (("spi3_count_months_lt_minus1", "drought episodes relative to normal rainfall"),),
        "Lakshadweep is blanked (values up to 237 were unrealistic)."),
    # ----- Floods and sea level --------------------------------------------------------
    MetricCard(
        "jrc_flood_depth_rp100", "river flooding",
        "Modelled river flood depth for a flood expected once in 100 years on average, in metres (JRC). Blocks use "
        "the 95th percentile of depth in flooded cells; districts average their blocks by flooded area.",
        ("where deep river flooding is possible",),
        "A single present-day snapshot, with no scenario or future period. River floods only; not rainfall-driven "
        "urban flooding or coastal surge.",
        (("jrc_flood_extent_rp100", "share of area flooded"),
         ("pr_max_5day_precip", "heavy rainfall, not flooding")),
        "External JRC layer, not climate-model output. JRC notes that very high depths can be modelling "
        "artefacts from terrain-data sinks or tile edges."),
    MetricCard(
        "jrc_flood_extent_rp100", "river flooding",
        "Share of each unit's area flooded in a modelled 100-year river flood, in % (JRC).",
        ("how much of a place could be inundated by a major river flood",),
        "A single present-day snapshot, with no scenario or future period. River floods only.",
        (("jrc_flood_depth_rp100", "flood depth"),),
        "External JRC layer, not climate-model output."),
    MetricCard(
        "relative_sea_level_change_mm", "sea level",
        "Projected change in relative sea level from the 1995–2014 average, in mm (IPCC AR6 median, medium "
        "confidence).",
        ("how much sea level may rise along a coast",),
        "Not flooded area or storm surge. Period labels stand for single years: 2020–2040 is 2030, 2040–2060 is "
        "2050, 2060–2080 is 2070.",
        (),
        "Only coastal units (within 1 km of the coastline) have values; inland units are blank, not zero."),
)

#: Metrics still calibrated on 1981–2010 although IRT adopted 1990–2010 as its single reference
#: period (decision of 2026-06-24, not yet applied in code). Option A of 2026-11-25: cards state
#: the period actually used and say that it will change.
PLANNED_REFERENCE_NOTE = ("Calibrated on 1981–2010; IRT plans to move it to its standard 1990–2010 reference "
                          "period, which will change the values.")
_OLD_REFERENCE = frozenset({
    "tx90p_hot_days_pct", "tn90p_warm_nights_pct", "wsdi_warm_spell_days", "hwfi_tmean_90p",
    "hwfi_events_tmean_90p", "hwa_heatwave_amplitude", "r95p_very_wet_precip", "r95ptot_contribution_pct",
    "r99p_extreme_wet_precip", "r95p_interannual_variability", "spi3_count_months_lt_minus1",
    "spi3_count_events_lt_minus1", "spi3_max_spell_lt_minus1", "spi6_count_events_lt_minus1",
    "spi6_max_spell_lt_minus1", "spi12_count_events_lt_minus1", "spi12_max_spell_lt_minus1",
})
CARDS = tuple(replace(card, notes=" ".join(part for part in (card.notes, PLANNED_REFERENCE_NOTE) if part))
              if card.slug in _OLD_REFERENCE else card for card in CARDS)

CARDS_BY_SLUG: dict[str, MetricCard] = {card.slug: card for card in CARDS}


@dataclass(frozen=True)
class ConcernDefault:
    """A reviewed default metric for a common concern (CHG-1024, DRAFT for scientific review).

    When a question clearly names the concern and nothing more specific, the model may use
    the default and disclose it, instead of asking. Broad concerns such as "heat risk" or
    "climate risk" deliberately have no default: they always lead to a clarifying question.
    Not read by runtime code until reviewed.
    """

    concern: str
    default: str
    alternatives: tuple[str, ...]
    ask_when: str
    status: str = DRAFT


CONCERN_DEFAULTS: tuple[ConcernDefault, ...] = (
    ConcernDefault("very hot days, daytime heat", "txge35_extreme_heat_days",
                   ("txx_annual_max", "tasmax_summer_mean"),
                   "the user asks how hot the hottest day gets (use annual maximum) rather than how often"),
    ConcernDefault("peak daytime temperature", "txx_annual_max", ("hwa_heatwave_amplitude",),
                   "the user asks about heatwave peaks specifically"),
    ConcernDefault("hot nights, no relief at night", "tasmin_tropical_nights_gt25",
                   ("tasmin_tropical_nights_gt28", "tnx_annual_max"),
                   "the user names a stricter night threshold"),
    ConcernDefault("humid heat", "twb_days_ge_28", ("twb_days_ge_30", "twb_annual_max", "twb_summer_mean"),
                   "the user asks about the most extreme humid days only"),
    ConcernDefault("heat stress for outdoor work", "wbgt_outdoor_route_b_days_ge_30",
                   ("wbgt_outdoor_route_b_days_ge_28", "wbgt_outdoor_route_b_days_ge_32"),
                   "the user names a work-rest standard with a different WBGT level"),
    ConcernDefault("heat stress indoors or in shade", "wbgt_shade_stull_days_ge_30",
                   ("wbgt_shade_stull_days_ge_28", "wbgt_shade_stull_days_ge_32"),
                   "it is unclear whether the work is in the sun or in shade"),
    ConcernDefault("heatwaves", "hwfi_tmean_90p", ("hwfi_events_tmean_90p", "wsdi_warm_spell_days"),
                   "the user asks how many separate heatwave episodes occur (use the event count)"),
    ConcernDefault("heat that is unusual for the place", "tx90p_hot_days_pct", ("wsdi_warm_spell_days",),
                   "the user wants absolute heat compared between places (then use days at or above 35°C)"),
    ConcernDefault("extreme rainfall events", "pr_max_5day_precip", ("pr_max_1day_precip", "r20mm_very_heavy_precip_days"),
                   "the user asks about short intense bursts or drainage (use one-day maximum)"),
    ConcernDefault("how often heavy rain falls", "r20mm_very_heavy_precip_days", ("r95p_very_wet_precip",),
                   "the user asks about rain relative to local norms"),
    ConcernDefault("rain becoming more concentrated", "r95ptot_contribution_pct", ("r95p_very_wet_precip",), ""),
    ConcernDefault("dry spells", "pr_consecutive_dry_days_lt1mm", ("spi3_max_spell_lt_minus1",),
                   "the user means rainfall deficits rather than runs of rainless days"),
    ConcernDefault("drought", "spi3_count_months_lt_minus1",
                   ("spi6_count_events_lt_minus1", "spi12_count_events_lt_minus1", "aridity_index_p_over_pet"),
                   "the user's purpose implies long-term water supply (use SPI-12) or climate dryness (aridity)"),
    ConcernDefault("long-term water shortage", "spi12_count_events_lt_minus1", ("spi12_max_spell_lt_minus1",), ""),
    ConcernDefault("how dry the climate is", "aridity_index_p_over_pet", (), ""),
    ConcernDefault("cold nights", "tnle10_cold_nights", ("tnle5_severe_cold_nights", "tnn_annual_min"),
                   "the user asks about severe frost-level cold (use nights at or below 5°C)"),
    ConcernDefault("cold spells", "tnle10_consecutive_cold_nights", ("csdi_cold_spell_days",),
                   "the user means cold relative to local norms (use the cold spell duration index)"),
    ConcernDefault("coldest night of the year", "tnn_annual_min", ("tasmin_winter_min",), ""),
    ConcernDefault("river flooding", "jrc_flood_extent_rp100", ("jrc_flood_depth_rp100",),
                   "the user asks how deep floods get (use flood depth)"),
    ConcernDefault("sea-level rise", "relative_sea_level_change_mm", (), ""),
    ConcernDefault("overall warming", "tas_annual_mean", ("tas_summer_mean", "tas_winter_mean"),
                   "the user names a season"),
)
