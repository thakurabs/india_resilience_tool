# India Resilience Tool: Technical Guidance Note
## Climate Risk Methodology: Data and Individual Metrics

**Status:** Draft; final review pending.
**Scope:** Climate data sources, downscaling, calculations on the source grid, and individual hazard metrics.
**Audience:** Climate scientists, GIS specialists, and policy and planning stakeholders.

This note explains IRT's hazard indicators. Exposure, vulnerability and adaptive capacity require separate assessment. Dashboard operation and pipeline tooling are outside its scope.

> **How to read this note**
> - Each method is explained in words alongside its equations. Readers interested mainly in planning can follow the prose without working through the mathematics.
> - Section links such as §4.2 lead to related explanations. Appendix A provides definitions, units and baseline periods for quick reference.
> - Mathematical notation appears inline or in displayed equations. In tables, “Not applicable” means that a metric does not use a baseline.

---

## 1. Introduction and Framing

Climate adaptation in India requires information at the scales where decisions are made: states, districts and, increasingly, blocks. Planners need to understand which physical hazards affect their area, how those hazards may change, and where further assessment is most urgent. Global climate projections provide essential evidence, but translating that evidence into information usable for subnational planning requires attention to geographic scale, individual hazards and local climatic conditions.

India’s policy framework has long recognised the importance of subnational adaptation. The National Action Plan on Climate Change (Government of India 2008) established the basis for State Action Plans on Climate Change. Reviews of the first generation of these plans identified heterogeneous vulnerability assessments, limited attention to local conditions, and an emphasis on listing implementable actions rather than integrating climate resilience into development planning (Dubash & Jogesh 2014; Singh et al. 2017). Subsequent initiatives have sought a more consistent scientific basis for assessment, including the Department of Science and Technology’s common framework for climate vulnerability and risk assessment across Indian states and districts (DST 2021).

Practitioners have also identified gaps in the information available to them. In a 2022–23 Reserve Bank of India survey, roughly 95% of responding financial institutions reported inadequate data for assessing climate risk. Respondents specifically called for a national database of climate scenarios at a disaggregated geographic level to support physical-hazard assessment (RBI 2023). The India Resilience Tool (IRT) addresses part of this need by organising climate-hazard indicators into district- and block-level summaries that users can compare across locations, scenarios and analysis periods.

India’s climatic diversity makes this geographic detail essential. The arid northwest, monsoon core, Himalayan region, peninsular plateau and coastal regions face different combinations of hazards. A district in the Indo-Gangetic plains may need to consider heat and riverine flooding together; a coastal district may face intense rainfall and flood disruption; and a central Indian district may need to plan for heat, dry spells and rainfall variability within the same planning cycle. National averages alone cannot describe these differences. IRT therefore brings together indicators of extreme heat, humid heat, winter cold, drought, heavy rainfall and riverine flooding, allowing users to examine several hazard pressures affecting the same area.

District-level climate information has also been used to inform policy in India. The Government of India’s *Economic Survey 2017–18* used district-level temperature and rainfall percentile thresholds to examine the effects of extremes on crop yields (Government of India 2018). IRT adopts the same practical emphasis on information relevant to administrative decisions, extending it across multiple hazards and to both district and block geographies. Most indicators draw on downscaled CMIP6 climate projections; riverine flooding is represented by a separate, static hazard dataset. Administrative summaries make these datasets easier to use in planning, while retaining the limitations of their underlying spatial resolution.

IRT contributes the **hazard** component of a wider climate-risk assessment. Its indicators describe physical conditions, how often events occur, how long they last, or how conditions differ from the local historical climate. Assessing what those conditions mean for people, infrastructure, agriculture or livelihoods also requires information about exposure, vulnerability and adaptive capacity, together with local knowledge and sector-specific analysis (IPCC 2022). IRT provides the hazard information that can support these assessments. Its indicators do not directly estimate damage or financial loss.

[FIGURE: fig_02_hazard_exposure_vulnerability_scope.svg | Climate risk arises from interactions among hazard, exposure and vulnerability. This note covers IRT’s hazard indicators; assessing impacts or losses also requires exposure and vulnerability information. The overlaps illustrate interaction rather than quantitative relationships. Adapted from the IPCC (2022) risk framing.]

The following sections explain the data sources (§2), downscaling context (§3), computation and spatial and temporal aggregation (§4), and individual metric definitions and interpretation (§5). Appendix A provides the metric reference.

---

## 2. Climate Data Sources

IRT combines future climate projections from CMIP6/NEX-GDDP-CMIP6 with a static riverine flood hazard layer from the Joint Research Centre (JRC). The datasets differ in their scenarios, time coverage and spatial resolution, as described below.

### 2.1 CMIP6: Model Ensemble and Scenarios

The Coupled Model Intercomparison Project Phase 6 (CMIP6) is the sixth generation of coordinated global climate model experiments and provides the primary projection basis for the IPCC Sixth Assessment Report (AR6). IRT draws on outputs from 24 general circulation models (GCMs), using the **r1i1p1f1** variant for all models and scenarios. This variant denotes the first realisation (r1), initialisation method (i1), physics configuration (p1), and forcing configuration (f1).

**Scenarios**

Two Shared Socioeconomic Pathways (SSPs) are used:

| Scenario | Label | Description |
|----------|-------|-------------|
| SSP2-4.5 | Middle-of-the-road | Social, economic, and technological trends evolve without dramatic departure from historical patterns; radiative forcing stabilises at approximately 4.5 W m⁻² by 2100. |
| SSP5-8.5 | Fossil-fuelled development | Rapid economic growth driven largely by fossil fuels; radiative forcing reaches approximately 8.5 W m⁻² by 2100. |

**GCM ensemble**

| # | Model | Modelling Centre | Country |
|---|-------|-----------------|---------|
| 1 | ACCESS-CM2 | CSIRO / Bureau of Meteorology (BOM) | Australia |
| 2 | ACCESS-ESM1-5 | CSIRO | Australia |
| 3 | BCC-CSM2-MR | Beijing Climate Center (BCC), China Meteorological Administration | China |
| 4 | CMCC-CM2-SR5 | Centro Euro-Mediterraneo sui Cambiamenti Climatici (CMCC) | Italy |
| 5 | CMCC-ESM2 | CMCC | Italy |
| 6 | CanESM5 | Canadian Centre for Climate Modelling and Analysis (CCCma) | Canada |
| 7 | EC-Earth3 | EC-Earth Consortium | Europe |
| 8 | EC-Earth3-Veg-LR | EC-Earth Consortium | Europe |
| 9 | GFDL-CM4 | NOAA Geophysical Fluid Dynamics Laboratory (GFDL) | USA |
| 10 | GFDL-ESM4 | NOAA GFDL | USA |
| 11 | IITM-ESM | Indian Institute of Tropical Meteorology (IITM) | India |
| 12 | INM-CM4-8 | Institute of Numerical Mathematics (INM), Russian Academy of Sciences | Russia |
| 13 | INM-CM5-0 | INM, Russian Academy of Sciences | Russia |
| 14 | IPSL-CM6A-LR | Institut Pierre-Simon Laplace (IPSL) | France |
| 15 | KACE-1-0-G | National Institute of Meteorological Sciences / Korea Meteorological Administration (NIMS-KMA) | South Korea |
| 16 | KIOST-ESM | Korea Institute of Ocean Science and Technology (KIOST) | South Korea |
| 17 | MIROC6 | JAMSTEC / AORI / NIES / R-CCS | Japan |
| 18 | MPI-ESM1-2-HR | Max Planck Institute for Meteorology (MPI-M) | Germany |
| 19 | MPI-ESM1-2-LR | MPI-M | Germany |
| 20 | MRI-ESM2-0 | Meteorological Research Institute (MRI) | Japan |
| 21 | NESM3 | Nanjing University of Information Science and Technology (NUIST) | China |
| 22 | NorESM2-LM | Norwegian Climate Centre (NCC) | Norway |
| 23 | NorESM2-MM | NCC | Norway |
| 24 | TaiESM1 | Research Center for Environmental Changes (RCEC), Academia Sinica | Taiwan |

**Two models are left out of temperature-based indicators.** The daily maximum and minimum temperature files of CMCC-CM2-SR5 and TaiESM1 are faulty. The original model output was retracted (NASA NEX-GDDP-CMIP6 Technical Note, revision 5, 2024), and in the files used here both models have a daily minimum about 7.8 °C too warm in the historical period. IRT excludes both from every indicator that uses daily temperature, including aridity, wet-bulb temperature and WBGT. Their rainfall is unaffected, so rainfall-only indicators keep them.

### 2.2 Temporal Coverage and Analysis Periods

**Raw data temporal span**

| Scenario | Period |
|----------|--------|
| Historical | 1950–2014 |
| SSP2-4.5 | 2015–2100 |
| SSP5-8.5 | 2015–2100 |

Historical and projection files are contiguous across models: each model contributes one annual NetCDF file per variable per year spanning 1950–2100 across the historical and SSP runs.

**Analysis periods**

IRT aggregates individual-year climate indices into the following multi-year windows:

[FIGURE: fig_05_temporal_coverage_analysis_windows.svg | Historical and SSP climate runs support the 1990–2010 baseline and three inclusive 21-year future windows. Adjacent windows share endpoint years. The static riverine flood input sits outside this timeline and has no SSP pathway or averaging window.]

| Label | Period | Role |
|-------|--------|------|
| Historical baseline | 1990–2010 | Historical indicator reference |
| Early century | 2020–2040 | Near-term projection |
| Mid-century | 2040–2060 | Mid-century projection |
| Late century | 2060–2080 | Late-century projection |

Each future window contains 21 years, including both endpoints: 2020–2040 covers 2020 through 2040. Adjacent windows share the years 2040 and 2060. Most metrics report a period mean; SPI maximum-spell metrics use a period maximum before spatial aggregation (§4.3).

The label **`Current`** is used for static present-day layers, including the Riverine Flood severity index (§2.4, §5.5). It is paired with the **Snapshot** scenario. It represents a single externally modelled present-day state and has no multi-year averaging window or SSP pathway.

### 2.3 NASA-NEX GDDP-CMIP6: The Downscaled Product

IRT uses the **NASA Earth Exchange Global Daily Downscaled Projections, CMIP6** (NEX-GDDP-CMIP6) as its primary climate input. NASA applied the spatial disaggregation and bias correction before data release; the downscaling method is described in §3.

The following variables were obtained from the NEX-GDDP-CMIP6 product:

| Variable | Description | Source units |
|----------|-------------|--------------|
| `tas` | Daily mean near-surface air temperature | K |
| `tasmin` | Daily minimum near-surface air temperature | K |
| `tasmax` | Daily maximum near-surface air temperature | K |
| `pr` | Daily mean precipitation flux | kg m⁻² s⁻¹ |
| `huss` | Near-surface specific humidity | kg kg⁻¹ |
| `hurs` | Near-surface relative humidity | % |

Temperature variables are converted from kelvin to degrees Celsius (°C) and precipitation is converted from kg m⁻² s⁻¹ to mm day⁻¹ (× 86400) during pre-processing (→ §4.1).

**Spatial resolution and domain:** NEX-GDDP-CMIP6 is provided at **0.25° × 0.25°** horizontal resolution (~25 km at the equator). All data are clipped to the India domain: **68.0°E–98.0°E, 6.0°N–38.0°N** (grid dimensions and resolution implications for district vs block analysis are detailed in §3.3).

**Source:** Thrasher et al. (2022); full citation in References.

### 2.4 JRC Global Flood Data

Riverine flood metrics (→ §5.5) are derived from the **CEMS-GloFAS Global River Flood Hazard Maps** (Version 2.1), a product of the Copernicus Emergency Management Service (CEMS) published by the European Commission Joint Research Centre. IRT uses the **RP-100** (1-in-100-year return period) raster layers: flood depth (metres) and flood extent (binary inundation mask).

The maps use LISFLOOD hydrological simulations and LISFLOOD-FP inundation modelling (Baugh et al. 2024). They describe modelled riverine flood hazard, rather than observed inundation from a particular event. Because this is a static modelled hazard product rather than a future climate projection, the Riverine Flood domain carries a "Snapshot" scenario label in the tool and is not available under SSP2-4.5 or SSP5-8.5.

**Source:** Baugh et al. (2024); full citation in References.

---

## 3. Downscaling: What It Is and How NASA-NEX Applies It

IRT uses climate projections that NASA has already bias-corrected and downscaled to a 0.25° grid. It does not perform its own statistical downscaling. Understanding this method helps users interpret the climate indicators and recognise the spatial detail and limitations of district- and block-level results.

### 3.1 What Statistical Downscaling Means

GCMs simulate global climate processes, including atmospheric circulation, ocean–atmosphere coupling and radiative transfer. Their native grid spacing is typically 100–300 km, so a single cell can cover an area comparable to a large Indian state. At that scale, the models cannot resolve many local effects of terrain, coastlines and land surfaces on district- or block-level temperature and rainfall.

**Downscaling** is the process of translating GCM output from its native coarse resolution to a finer spatial scale more appropriate for regional and local analysis. Two broad approaches exist:

- **Dynamic downscaling** nests a higher-resolution regional climate model (RCM) within the GCM domain, simulating regional atmospheric dynamics explicitly. It is computationally intensive and not available at the pan-India, 24-model scale required here.
- **Statistical downscaling** uses the statistical relationship between coarse-resolution GCM output and observed fine-resolution climatology to correct and spatially disaggregate GCM fields. It can be applied across large multi-model ensembles.

NASA-NEX GDDP-CMIP6 uses statistical downscaling. IRT uses the published product without changing NASA's method.

### 3.2 The BCSD Method in NASA-NEX GDDP

The NASA-NEX GDDP-CMIP6 product employs a **daily variant of Bias Correction and Spatial Disaggregation (BCSD)** (Wood et al. 2002; Maurer et al. 2010; Thrasher et al. 2022). The method combines distributional bias correction with spatial disaggregation to a 0.25° grid:

[FIGURE: fig_06_bcsd_schematic.svg | Illustrative summary of NASA’s BCSD processing. Quantile mapping adjusts model values against a historical reference distribution; spatial disaggregation uses reference spatial patterns to produce the 0.25° NEX-GDDP-CMIP6 product. GMFD is the Global Meteorological Forcing Dataset. The coarse and fine grids represent the same illustrative area; their subdivisions do not specify a fixed resolution ratio. IRT uses the released product and does not perform this BCSD processing.]

**Step 1: Bias correction**

For each GCM and variable, the method compares historical model output with the Global Meteorological Forcing Dataset (GMFD; Sheffield et al. 2006) over **1960–2014**, NASA's bias-correction reference period. The GMFD reference fields are first interpolated to the GCM grid. For each calendar day, daily values within a **±15-day window** are pooled across the 55 reference years to construct the model and reference distributions. Quantile mapping then adjusts each daily model value using those distributions (Thrasher et al. 2022).

Let $F_{\text{obs}}$ and $F_{\text{mod}}$ denote the empirical cumulative distribution functions (CDFs) of the observed and modelled distributions over the bias-correction reference period. The bias-corrected value $x'$ for a raw model value $x$ is:

$$x' = F_{\text{obs}}^{-1}\!\bigl(F_{\text{mod}}(x)\bigr)$$

The bias-correction relationship is estimated using model and reference data from the same historical period, then applied to historical and future daily values. For temperature, NASA first separates out the model’s long-term trend using a nine-year running average for each calendar month. It adds this trend back after bias correction to preserve the modelled warming or cooling. Quantile mapping alone does not guarantee that all projected changes, including changes in extremes, are preserved.

**Step 2: Spatial disaggregation**

After bias correction, the model data are transferred from the coarse GCM grid to the finer 0.25° GMFD grid. The method uses the observed average climate, or climatology, to supply spatial detail. First, the observed climatology is expressed on the coarse model grid and removed from the bias-corrected model values. For temperature, this means subtracting the climatology to obtain a temperature difference. For precipitation and related moisture variables, it means dividing by the climatology to obtain a ratio. These differences or ratios are then interpolated onto the finer 0.25° grid. Finally, the observed fine-grid climatology is added back for temperature, or multiplied back for precipitation and moisture variables. This combines the model’s simulated variations with the finer spatial patterns in the reference dataset.

**What BCSD corrects and what it does not**

BCSD adjusts the distribution of each variable and adds observed historical spatial detail. It does not change the GCM's large-scale atmospheric dynamics, weather-system circulation or sequence of events, and **it cannot create new meteorological information below the source-model scale.** Biases in monsoon onset, fluctuations within the season, and the frequency or sequencing of daily extremes may remain after downscaling (§3.4).

### 3.3 Grid Resolution and Spatial Domain

The 0.25° × 0.25° NEX-GDDP-CMIP6 grid represents distances of roughly 25–28 km over India, depending on latitude and direction. A 0.25° latitude interval is about 27.8 km; the longitude interval narrows from about 27.6 km near 6°N to 21.9 km near 38°N.

IRT uses the data within 68.0°E–98.0°E and 6.0°N–38.0°N, covering 120 grid cells in longitude and 128 in latitude. These coordinates mark the outer edges of the grid. Cell centres range from 68.125°E to 97.875°E and from 6.125°N to 37.875°N.

[FIGURE: fig_08_district_block_resolution_zoom.svg | Illustrative hot-day counts (TX ≥ 30°C), in days per year. Blocks fully partition the district, and the linked zoom preserves their proportions relative to the climate grid. Blocks A1 and A2 lie within the same cell and both receive 62 days; C receives 48. Block B has 60% of its area in the 62-day cell and 40% in the 48-day cell, giving 56.4 days. The district averages 55 days across six cells. Geometry and counts are illustrative; equal-area cells are assumed for the district calculation. Actual summaries use physical overlap areas (§4.2).]

**Resolution implications at district vs block level**

IRT summarises climate indicators for 784 districts (mean area approximately 4,171 km²) and 7,137 sub-district blocks (mean area approximately 458 km²). These administrative summaries support comparison and planning at both levels. The spatial detail available within each unit depends on the underlying 0.25° climate grid.

- Districts generally overlap several grid cells, so their values combine climate information across a larger area.
- Blocks cover smaller areas and may overlap only a few cells. Some lie entirely within one cell. Neighbouring blocks within the same cell can therefore receive identical climate-derived values, while blocks overlapping different cells can receive different values.

Block-level results make climate information available for the administrative areas where local decisions are made. They can help identify shared hazard pressures, compare blocks and guide further local assessment. Their interpretation should account for the source resolution: the results do not capture all differences in terrain, land cover or local climate within a grid cell. Some contrasts between neighbouring blocks may also reflect their overlap with different grid cells.

Section §4.2 explains how grid-cell values are weighted by their area of overlap with each district or block.

### 3.4 Provenance and Reproducibility Notes

**Dataset access and version**

NEX-GDDP-CMIP6 is publicly available via the NASA Center for Climate Simulation (https://www.nccs.nasa.gov/services/data-collections/land-based-products/nex-gddp-cmip6). The IRT pipeline ingests the product as released (all 24 GCMs, variant r1i1p1f1, both SSPs). The authoritative dataset description and processing documentation are Thrasher et al. (2022) for the product itself, with Wood et al. (2002) and Sheffield et al. (2006) documenting the underlying BCSD method and reference forcing dataset respectively.

**Published evaluations over India**

Published studies have compared NASA’s NEX-GDDP datasets with observations over India. These evaluations help establish how well the datasets represent historical climate and identify differences that matter when interpreting their projections.

Jain et al. (2019) evaluated the earlier, CMIP5-based NEX-GDDP product against India Meteorological Department (IMD) observations for 1975–2005. They compared its representation of the Indian summer monsoon with raw CMIP5 outputs and CORDEX regional climate simulations. NEX-GDDP better represented seasonal temperature and rainfall patterns, interannual rainfall variability and the annual cycle. The study also reported improvements in the simulation of extremes. These findings provide background for the use of statistical downscaling, although they do not directly evaluate the CMIP6 product used by IRT.

More recent research has evaluated NEX-GDDP-CMIP6 directly. Varghese et al. (2025) compared 29 models with IMD rainfall observations for 1980–2014, examining Indian summer-monsoon rainfall and extremes. They selected 12 models based on their representation of observed spatial patterns and interannual variability. The selected ensemble reproduced important features of seasonal rainfall, including rainfall over the core monsoon region. Differences remained in rainfall variability over the Western Ghats and in the R95p extreme-rainfall index. The results demonstrate useful performance for the evaluated rainfall characteristics while identifying regional and metric-specific limitations.

Roulo et al. (2026) evaluated precipitation from 24 NEX-GDDP-CMIP6 models against IMD observations over 27 Indian river basins for 1981–2010. Model performance varied between basins, with no single model consistently performing best everywhere. Their evaluation also found that models performing well for mean rainfall did not necessarily perform equally well for extreme rainfall. This distinction matters when interpreting indicators of rainfall totals, intensity and frequency.

**Implications for IRT**

These studies provide evidence for the use of NEX-GDDP data in climate assessment over India. They also show that performance depends on the variable, region, season and statistic being examined. Agreement in seasonal mean rainfall, for example, does not establish equivalent agreement in heavy-rainfall intensity or dry-spell duration.

The findings should be interpreted within each study’s scope. The CMIP5 evaluation provides historical context, while the two CMIP6 studies assess rainfall. Their model selections and ensemble methods also differ from IRT’s. They therefore inform the interpretation of IRT’s source data without constituting independent validation of every district- and block-level indicator. IRT’s metric definitions and aggregation methods are documented separately in §§4–5.

**Known limitations relevant to India**

Three limitations are especially relevant when interpreting results for India:

**Monsoon dynamics**

The Indian Summer Monsoon involves interactions between atmospheric circulation, moisture transport, ocean conditions and land surfaces. Its variability includes active and break spells within a season, as well as differences between years influenced by the El Niño–Southern Oscillation (ENSO) and Indian Ocean Dipole (IOD). Reviews describe these interacting processes and the challenges they pose for modelling and future projections (Wang et al. 2021; Hrudya et al. 2021; Annamalai et al. 2021).

Mountains influence the monsoon through both thermal and mechanical effects. Their role extends beyond lifting moist air to produce local rainfall: the Himalayas and adjacent ranges also limit the intrusion of cool, dry air into the monsoon region (Molnar et al. 2010). Boos and Hurley (2013) linked overly smoothed mountain barriers to excessive dry-air intrusion and monsoon biases in earlier model generations. This identifies a physical mechanism to consider when evaluating models, rather than establishing the same error in every CMIP6 model.

CMIP6 evaluations show improvements in mean monsoon rainfall alongside remaining regional biases and errors in relationships with equatorial Indian Ocean variability (Rajendran et al. 2022). Performance therefore depends on the model and the monsoon feature being examined. BCSD adjusts the statistical distributions of daily values and adds reference spatial detail; it does not rerun the atmospheric circulation or explicitly resolve missing weather processes (Thrasher et al. 2022).

**Himalayan terrain**

The 0.25° grid cannot represent all the elevation differences, valleys and slopes within a Himalayan district or block. Research over High Mountain Asia documents temperature, precipitation and snow-cover biases in CMIP6 models, together with uncertainty in the observational datasets used to assess them (Lalande et al. 2021).

A central-Himalayan study comparing regional simulations at 15, 5 and 1 km resolution found that better-resolved terrain improved the representation of local meteorology (Singh et al. 2021). This supports attention to source resolution when interpreting mountain results; the study's numerical errors are not estimates of error in IRT. District- and block-level summaries should therefore be interpreted with attention to elevation and local observations, rather than as resolving conditions at every site within their boundaries.

**Coastal terrain and small islands**

Rainfall near coastal mountains depends on how moist winds interact with terrain. Research including the Western Ghats shows that tropical orographic rainfall can be highly sensitive to winds crossing mountain slopes (Nicolas and Boos 2025). These local contrasts and their response to circulation changes are not fully described by a coarse grid or by bias correction alone. The implications for IRT follow from its source resolution and statistical downscaling method (§§3.2–3.3), rather than from a measured error for every coastal district.

Climate estimates for small islands need extra care. NASA notes that NEX-GDDP-CMIP6 values may be unrealistic for smaller islands because its reference dataset, GMFD, has not been validated over oceans (NASA 2024, §4.2). When interpreting these results, check how the grid covers the island and compare them with local observations where available. 

---

## 4. Grid-First Compute and Post-Processing

IRT first calculates climate indicators for each 0.25° grid cell. It then combines these results to describe conditions across districts and blocks over the selected analysis period. The results from individual climate models are combined into an ensemble summary, with each model given equal weight. The calculation follows rules specific to each indicator because changing the order of these steps can change the result.

### 4.1 Why Grid-First

IRT calculates climate indices at the native 0.25° grid resolution before averaging them over administrative boundaries. This grid-first approach retains threshold crossings and spells that could be lost if daily temperatures or rainfall were averaged first.

[FIGURE: fig_09_admin_first_vs_grid_first.svg | Illustrative five-day example for two equal-area cells, using a threshold of TX ≥ 35°C. Counting qualifying days in each cell first gives (5 + 0) / 2 = 2.5 hot days. Averaging daily temperatures first gives a district average below the threshold on all five days, yielding zero hot days. The 2.5 is a spatial mean of cell counts over the five days shown, not an event lasting 2.5 days.]

An admin-first approach would average daily GCM values over each administrative unit before calculating the indices. Averaging first is appropriate for linear statistics such as mean temperature, but can change the result for nonlinear indices.

Consider a district with two equal-area cells, one covering a dense urban area and the other a river valley. Over the same five consecutive days, the city cell records 36–38°C and the valley cell 28–30°C. Averaging temperatures first gives a district mean of 32–34°C, below the 35°C threshold on every day. The admin-first method therefore reports zero extreme-heat days. Calculating counts first gives five hot days for the city cell and zero for the valley cell, or an area-weighted district mean of 2.5 hot days.

In this example, averaging temperatures first removes the threshold exceedance affecting half the district. Spell lengths, percentile-exceedance fractions and the SPI Gamma transform can also change when calculated from spatially averaged inputs.

Keeping the per-cell index fields also allows results to be recalculated for revised administrative boundaries without repeating the more intensive daily index calculations.

For each GCM, scenario and year, the pipeline produces a two-dimensional field of annual cell values. These fields support annual administrative values and period summaries. Drought summaries, including SPI maximum spells, are calculated on cells before polygon aggregation (§4.3).

### 4.2 Spatial Aggregation to District and Block

**Aggregation method**

IRT combines grid-cell values into a district or block average according to the area each cell covers within its boundary. A cell covering a large part of the unit contributes more than one covering only a small part. This is called **fractional area overlap weighting**.

To calculate these overlaps, IRT represents each 0.25° grid cell as a box whose edges lie halfway between adjacent cell centres. Formally, a cell centred at latitude $\phi$ and longitude $\lambda$ occupies the tile

$$[\phi-\delta/2,\,\phi+\delta/2]\times[\lambda-\delta/2,\,\lambda+\delta/2],\qquad \delta=0.25^\circ.$$

Each cell therefore extends 0.125° north, south, east and west of its centre. IRT measures the portion of this box inside the district or block boundary. Even a cell whose centre lies outside the boundary can contribute if part of its area falls inside. Including these partial overlaps is particularly useful for small or irregularly shaped units.

The overlap must be measured in physical area. The boundary files use latitude and longitude, measured in degrees, within WGS 84, a standard reference system for positions on Earth identified by the code EPSG:4326. Degrees do not represent a fixed distance everywhere: lines of longitude become closer together towards the poles, so a 0.25° cell covers less area in northern India than in southern India.

IRT therefore converts the boundaries and grid-cell boxes to an equal-area map projection, identified as EPSG:6933, before measuring their overlap in square metres. Each weight combines the fraction of a cell inside the boundary with that cell’s full physical area: $a_{ij}=f_{ij}A_j$, where $f_{ij}$ is the overlap fraction and $A_j$ is the cell area. This accounts for differences in cell size across latitudes.

The average is calculated by multiplying each cell’s indicator value by its overlap area, adding these contributions, and dividing by the total overlap area:

$$\bar{v}_i = \frac{\sum_j a_{ij}\,v_j}{\sum_j a_{ij}}$$

Here, $v_j$ is the indicator value for cell $j$, and $a_{ij}$ is the area, in m², shared by that cell and administrative unit $i$. Only intersecting cells with valid indicator values contribute. If a cell’s value is missing, its overlap area is also excluded from the denominator, so the average represents the area with valid data.

[FIGURE: fig_10_fractional_area_overlap_weights.svg | Illustrative area-weighted average of annual hot-day counts (TX ≥ 35°C). Cells A–D contain 30, 50, 70 and 60 days/year and overlap the block by 300, 600, 150 and 300 km², respectively. Multiplying values by overlap areas gives a total of 67,500; dividing by the total overlap area of 1,350 km² gives 50 days/year. Cell colour shows the hot-day count; the black outline marks the block. Each schematic cell covers 600 km². Areas are shown in km² for readability; IRT measures physical overlaps in m², and either unit gives the same weighted average.]

**Administrative boundary set**

IRT uses administrative boundaries derived from the `LGD_Blocks` dataset distributed by bharatlas. The block polygons form the base layer; district boundaries are created by merging blocks belonging to the same district. This ensures that block and district boundaries align consistently. The boundary set used by IRT contains:

- **Districts (ADM2):** 784 units, India-wide
- **Blocks / sub-districts (ADM3):** 7,137 units, India-wide

IRT calculates district and block results separately from the same 0.25° climate grid. For each administrative unit, a lookup table identifies the overlapping grid cells and records how much area each cell covers inside its boundary. The lookup table supplies the area weights; the climate grid supplies the indicator values.

For each calculation, IRT multiplies each cell’s indicator value by its overlap area, adds these contributions, and divides by the total contributing area. For example, suppose two cells cover 30 km² and 70 km² of a block and record 10 and 20 hot days respectively. The block average is:

$$(10\times30+20\times70)/(30+70)=17\text{ hot days}.$$

The overlap areas can be reused across indicators, years and climate models because they depend on the grid and administrative boundaries. If an indicator value is missing for a cell, its overlap area is excluded from that calculation. District results use district overlap areas, while block results use block overlap areas. Each block’s result therefore comes directly from the grid cells it overlaps.

Where blocks together cover exactly the same area as their parent district, combining their means using the area represented by each block gives the same district mean as calculating it directly from the grid, provided both calculations include the same valid data. Results can differ when missing values change the area represented, or when the calculation involves operations such as taking a maximum rather than a mean.

### 4.3 Period Aggregation and Ensemble Handling

IRT combines daily climate data into results for a selected analysis period, such as 2040–2060. It first calculates annual indicators, then summarises them over the period for each climate model. Finally, it combines the model results into an **ensemble summary**.

The calculation follows three stages.

**1. Calculate annual indicators**

For each climate model and scenario, IRT calculates an annual indicator value at every grid cell. Depending on the indicator, this may be an average, a count of days above a threshold, a peak intensity or a drought measure derived from SPI. Some calculations also require data from the preceding year. Section 5 explains the rules for each indicator.

**2. Summarise the analysis period**

Most indicators describe average annual conditions over the selected period, but the order of spatial and temporal averaging differs by metric:

- **Heat, cold and extreme rainfall:** IRT first combines annual cell values into district or block values using the area weights described in §4.2. It then averages these annual administrative values over the analysis period.
- **Drought event counts and aridity:** IRT first averages annual values over the period at each grid cell. It then combines the cell averages into district or block values.
- **SPI maximum drought spell:** At each cell, IRT selects the largest annual longest-spell value recorded during the period. It then combines these cell maxima using area weights.

The SPI result therefore summarises the longest within-year drought spells at individual cells. Those spells may occur in different years, so a district or block value need not represent one drought experienced across the whole area. Area weighting can also produce a fractional duration.

The order matters when taking a maximum. Suppose two equal-area cells record longest drought spells of 2 and 8 months in one year, followed by 8 and 2 months in the next. Each cell has a period maximum of 8 months, so their area-weighted average is 8 months. Averaging the cells first would give 5 months in both years and a period maximum of only 5 months. IRT uses the first approach for SPI maximum drought spell.

For ordinary means, reversing the order of spatial and temporal averaging gives the same result when the weights and contributing data remain unchanged. Missing data and coverage requirements can affect this agreement.

[FIGURE: fig_11_temporal_aggregation_ensemble_chain.svg | The three stages are annual grid-cell indicators, metric-specific period summaries and ensemble summaries. Separate paths show the order of spatial and temporal operations. The SPI example gives 8 months when cell maxima are area-weighted, compared with 5 months if cells are averaged first. The ensemble panel uses eight illustrative valid model values to show how the mean and median are calculated. These summaries are available in the webapp where supported; the dots illustrate the calculation. Missing model values are excluded.]

**3. Combine climate models**

For each district or block, indicator, scenario and period, IRT calculates the ensemble mean by giving equal weight to every available model result with a valid value. For SPI maximum drought spell, these are the model results obtained from the cell maxima described above.

Missing model values are excluded, rather than treated as zero. The number of contributing models can therefore vary with data availability and coverage. The webapp presents the ensemble mean and, for metrics that support it, the ensemble median. Some processing outputs also retain standard deviation and 5th and 95th percentiles, but the webapp does not publish these statistics.

Combining models reduces dependence on any single model, although models can share biases (Tebaldi and Knutti 2007). Equal weighting gives each valid model result the same contribution; it does not adjust weights according to year-to-year variability or make the models independent.

**Interpreting the period summaries**

A period mean describes average annual conditions over the selected window. Averaging reduces the influence of year-to-year fluctuations, including those associated with ENSO and the Indian Ocean Dipole. A period maximum describes the largest annual value at each cell, followed by the spatial and model summaries explained above. Neither is a forecast for a particular year.

Longer averaging periods can help distinguish changes driven by external influences, such as greenhouse gas emissions, from natural climate variability (Santer et al. 2011). Hawkins and Sutton (2012) describe the *time of emergence* as the point when this climate-change signal becomes distinguishable from natural variability. Averaging does not remove that variability entirely, and district- and block-level results can retain substantial local fluctuations.

The analysis periods used by IRT are listed in §2.2.

## 5. Individual Metric Definitions

This section explains what each hazard indicator measures, how IRT calculates it and how to interpret the result. Where an indicator follows a definition from the Expert Team on Climate Change Detection and Indices (ETCCDI), that definition is used and any IRT-specific choices are explained. Indicators developed or adapted for IRT include their calculation steps. Appendix A provides a compact reference.

### 5.1 Temperature and Heat Metrics

IRT uses temperature indicators to describe hot days, warm nights, heatwaves and cold spells. These indicators appear across three domains:

- **Heat Risk:** daytime and night-time extremes, together with heatwave frequency, duration and intensity.
- **Heat Stress:** humid-heat indicators (§5.4), alongside the Warm Spell Duration Index (WSDI) and warm-night frequency (TN90p), which also appear under Heat Risk.
- **Cold Risk:** low-temperature extremes and the persistence of cold conditions.

The calculations use daily mean (`tas`), maximum (`tasmax`) or minimum (`tasmin`) temperature, converted from kelvin to degrees Celsius. In the index names below, **TX** refers to daily maximum temperature and **TN** to daily minimum temperature.

The indicators describe five aspects of temperature:

- **Average conditions:** annual and seasonal mean temperature. Summer covers March–May (MAM), while winter covers December–February (DJF).
- **Individual extremes:** the highest daily maximum (TXx), highest daily minimum (TNx) and lowest daily minimum (TNn) in a year, together with the lowest daily minimum during winter. These describe the most extreme individual days or nights, rather than sustained spells.
- **Days crossing a fixed temperature threshold:** for example, days with maximum temperature ≥ 30°C, ≥ 35°C or ≥ 40°C. IRT also counts tropical nights using minimum temperature > 25°C for Heat Risk and > 28°C for Heat Stress. Cold indicators use minimum temperature ≤ 10°C or ≤ 5°C, and maximum temperature ≤ 15°C.
- **Days unusually warm or cold for the location and season:** TX90p and TN90p measure the percentage of unusually warm days and nights; TX10p and TN10p measure the percentage of unusually cool days and nights. Their historical thresholds are explained below.
- **Consecutive spells:** the Warm Spell Duration Index (WSDI) and Cold Spell Duration Index (CSDI) count days belonging to qualifying warm and cold spells. Other indicators describe heatwave spell days, the number of heatwave events, heatwave amplitude and the longest run of nights with minimum temperature ≤ 10°C.

IRT’s hot-day thresholds of ≥ 30°C and ≥ 35°C follow the TXge30 and TXge35 indices in the Climdex catalogue. These counts describe days crossing a temperature threshold. IMD heatwave declarations use additional criteria that account for terrain, departures from normal or higher absolute temperatures, duration and station coverage (IMD, FAQ on Heat Wave).

**Days at or above 40°C and the start of the 40°C season**

Days at or above 40°C are counted in the same way as the other fixed thresholds. Compared with IMD gridded maximum temperature for 1990–2010, the district average is close (19.3 days against 18.2), but the models give about 10 days too few in Delhi and about 10 too many in Punjab.

The start of the 40°C season is the first day of the year’s first run of at least three consecutive days with maximum temperature ≥ 40°C. IRT reports it as a date and, separately, as the number of days earlier than 1990–2010. The second is the main value: it compares each climate model with its own 1990–2010 average for the same place. This is IRT’s own definition, not an IMD heatwave season.

A start date is only meaningful where 40°C is reached almost every year. For each grid cell, IRT counts the baseline years with such a run across all climate models together. A cell qualifies if the run occurs in at least 90% of them. A district or block needs at least half its area in qualifying cells; otherwise it is left blank, and blanks are not filled from neighbouring areas. Judging all models together means every place with a date uses the same 21 models. In 1990–2010, 366 of 784 districts have a date, and the same rule applied to IMD observations agrees in 91% of districts.

The modelled start dates are about 5 days later than IMD on average, 8 days in Rajasthan, 12 in Haryana and 15 in Delhi. The shift is less affected, but it may be overstated in that area.

**Day-of-year percentile thresholds**

A temperature that is unusual in January may be ordinary in May. IRT therefore uses a separate historical threshold for each calendar day when calculating percentile-based temperature indicators. Each threshold is specific to the grid cell, climate model and temperature variable.

A percentile identifies a position within a set of historical temperatures. The **90th percentile** marks the upper end of the distribution, with approximately 10% of historical values above it. The **10th percentile** marks the lower end, with approximately 10% below it.

The four temperature-frequency indicators use these thresholds as follows:

| Indicator | What it measures |
|---|---|
| **TX90p — warm days** | Percentage of days when daily maximum temperature exceeds its historical 90th-percentile threshold |
| **TN90p — warm nights** | Percentage of days when daily minimum temperature exceeds its historical 90th-percentile threshold |
| **TX10p — cool days** | Percentage of days when daily maximum temperature falls below its historical 10th-percentile threshold |
| **TN10p — cool nights** | Percentage of days when daily minimum temperature falls below its historical 10th-percentile threshold |

These indicators describe temperatures relative to the local historical climate. A qualifying warm day in a cooler region need not reach the same temperature as one in a hotter region.

To calculate the thresholds, IRT uses the **1990–2010 baseline** and a five-day window centred on each calendar day. For example, the threshold for 1 May uses temperatures from 29 April to 3 May in every baseline year. Across 21 years, this provides up to 105 values. IRT takes the required percentile of these values to establish the threshold for that day, following the ETCCDI approach described by Zhang et al. (2011).

[FIGURE: fig_12_doy_percentile_threshold_curve.svg | Single-cell example from NEX-GDDP-CMIP6, model ACCESS-CM2, at 21.125°N, 78.125°E. All 105 temperatures from 29 April to 3 May across 1990–2010 are pooled to calculate the 1 May 90th-percentile threshold of 44.4°C; 11 samples lie above it. The annual panel shows the full baseline threshold curve and all 365 daily temperatures in model year 2041 under SSP2-4.5. There are 93 days above their calendar-day thresholds, giving TX90p = 25.5%. The thresholds remain fixed during evaluation. Both panels use the same model cell.]

Formally, the threshold for calendar day $d$ is:

$$\tau_d=\operatorname{quantile}_p\!\left(\{x_{y,d'}:y\in[y_1,y_2],\ |d'-d|\leq2\}\right)$$

Here, $x_{y,d'}$ is the daily temperature, $[y_1,y_2]$ is the baseline period and $p$ is the required percentile. The calculation uses a 365-day calendar, excluding 29 February.

The warm-spell and heatwave indicators also use 90th-percentile thresholds. CSDI uses 10th-percentile thresholds. In each case, the threshold is calculated from the temperature variable used by that indicator.

Warm indicators count temperatures **above** the relevant daily threshold; cold indicators count temperatures **below** it. A temperature exactly equal to the threshold does not qualify. Indicators based on fixed temperatures retain their separately stated comparisons, such as ≥ 35°C.

Once calculated, the historical thresholds remain unchanged when evaluating other years, including future SSP projections. This provides a consistent reference for identifying changes relative to the local historical climate.

**How the baseline is used**

The 1990–2010 baseline has two roles. It supplies the data used to calculate temperature thresholds, rainfall percentile thresholds (§5.2) and SPI distribution fits (§5.3). It also provides the historical indicator values used in comparisons with future periods.

These are separate steps: IRT first establishes the thresholds or fits, then calculates indicators that can be compared across periods.

**Identifying spells**

A spell is an uninterrupted run of days meeting the indicator’s temperature condition. It ends when a day no longer meets that condition.

WSDI counts days in runs of at least **6 consecutive days** with daily maximum temperature above its historical 90th-percentile threshold. CSDI counts days in runs of at least **6 consecutive days** with daily minimum temperature below its historical 10th-percentile threshold. These durations follow the ETCCDI convention.

IRT’s heatwave indicators require at least **5 consecutive days** with daily maximum temperature above its historical 90th-percentile threshold. Spells are evaluated within each calendar year and do not continue across the year boundary.

These definitions differ from IMD’s operational heatwave declaration rules, which use a two-consecutive-day duration criterion alongside the other qualifying conditions.

**Worked example: TX90p**

Suppose the historical 90th-percentile threshold for 1 May at a grid cell is 41.2°C. If the daily maximum temperature on 1 May in an evaluation year exceeds 41.2°C, that day qualifies as unusually warm. IRT repeats this comparison using the appropriate threshold for every day of the year.

TX90p is the percentage of evaluated days that exceed their daily threshold:

$$\mathrm{TX90p}=100\times\frac{1}{N}\sum_t\mathbb{1}\!\left[x_t>\tau_{d(t)}\right]$$

Here, $N$ is the number of evaluated days, and the indicator function $\mathbb{1}$ equals 1 when the temperature exceeds the threshold and 0 otherwise.

Under conditions similar to the baseline climate, approximately 10% of days would exceed the 90th-percentile thresholds. A higher TX90p indicates that unusually warm days have become more frequent relative to that historical reference.

**Heatwave amplitude**

Heatwave amplitude describes the peak temperature within the heatwave selected as the most intense of the year. This is an IRT-specific indicator.

For each grid cell, IRT first identifies spells of at least **5 consecutive days** when daily maximum temperature (`tasmax`) exceeds its historical day-of-year 90th-percentile threshold. These thresholds use the 1990–2010 baseline.

If several spells qualify, IRT compares how far their temperatures rise above the daily thresholds. For each spell $s$, it calculates the average exceedance:

$$\bar{\epsilon}_s=\frac{1}{|s|}\sum_{t\in s}\left(x_t-\tau_{d(t)}\right)$$

Here, $|s|$ is the number of days in the spell, $x_t$ is daily maximum temperature and $\tau_{d(t)}$ is the historical threshold for that calendar day.

IRT selects the spell with the highest average exceedance, denoted by $s^*$. Heatwave amplitude is then the highest daily maximum temperature recorded within that spell:

$$\text{Heatwave amplitude}=\max_{t\in s^*}x_t\quad({}^\circ\mathrm{C})$$

The result is a temperature in °C. For example, an amplitude of 45°C means that the selected heatwave reached 45°C. The threshold exceedance determines **which spell is selected**; the reported amplitude is its peak temperature.

The selected spell need not contain the hottest day of the year: another spell could reach a higher peak but have a smaller average exceedance above its daily thresholds.

### 5.2 Precipitation and Extreme Rainfall Metrics

IRT uses six indicators to describe heavy rainfall, rainfall accumulation and the persistence of wet conditions. All use daily precipitation (`pr`), converted from kg m⁻² s⁻¹ to mm day⁻¹.

Four indicators describe rainfall using fixed amounts or durations, following established ETCCDI definitions:

| Indicator | What it measures |
|---|---|
| **Rx1day: maximum one-day rainfall** | The largest rainfall total recorded in a single day during the year, in mm |
| **Rx5day: maximum five-day rainfall** | The largest rainfall total over five consecutive days during the year, in mm |
| **R20mm: heavy-rainfall days** | The number of days in the year with rainfall ≥ 20 mm |
| **CWD: consecutive wet days** | The longest run of consecutive days in the year with rainfall ≥ 1 mm each day |

Rx1day and Rx5day describe how much rain falls during the wettest short periods. R20mm describes how often the fixed rainfall threshold is reached, while CWD describes how long wet conditions persist. Appendix A provides the parameter details.

**Identifying very wet days**

The remaining two indicators, R95p and R95pTOT, use a threshold derived from the local historical rainfall distribution.

For each grid cell, IRT pools all **wet-day rainfall amounts from 1990–2010**, defining a wet day as one with rainfall ≥ 1 mm. The 95th percentile of these amounts becomes the threshold for a **very wet day**. Approximately 5% of baseline wet-day amounts exceed this threshold.

Unlike the temperature thresholds in §5.1, rainfall uses one threshold per cell and climate model for the whole year. It does not use a separate threshold for each calendar day. The historical threshold remains fixed when evaluating other years.

**R95p: rainfall contributed by very wet days**

R95p adds up the rainfall on days exceeding the historical 95th-percentile threshold. The result is an annual rainfall total in millimetres.

For example, if the threshold is 50 mm and three days record 60, 80 and 100 mm, those days contribute 240 mm to R95p. The calculation includes their full rainfall amounts, rather than only the amounts above 50 mm.

**R95pTOT: share of rainfall contributed by very wet days**

R95pTOT expresses R95p as a percentage of the year’s total wet-day rainfall:

$$\mathrm{R95pTOT}=\frac{\mathrm{R95p}}{\mathrm{PRCPTOT}}\times100\quad(\%)$$

Here, **PRCPTOT** is the annual rainfall total from all wet days with rainfall ≥ 1 mm.

For example, if very wet days contribute 240 mm and total wet-day rainfall is 1,000 mm, R95pTOT is 24%. R95p describes the amount of rain contributed by very wet days; R95pTOT describes their share of annual wet-day rainfall.

### 5.3 Drought Indicators

IRT uses four types of indicators to describe dry conditions. They answer different questions: how long dry weather lasts, how much rain falls, how annual rainfall compares with evaporative demand, and whether rainfall is unusually low for a location.

| Indicator | Question it answers | Result |
|---|---|---|
| **Consecutive Dry Days (CDD)** | How long is the longest uninterrupted run of days with less than 1 mm of rain? | Duration in days |
| **Aridity index (P/PET)** | How does annual rainfall compare with estimated reference evaporative demand? | A dimensionless ratio |
| **Longest monsoon dry spell** | How long is the longest run of days with less than 1 mm of rain between 1 June and 30 September? | Duration in days |
| **Annual and June–September rainfall** | How much rain falls in the year, and in the southwest monsoon season? | Rainfall total in mm |
| **Standardized Precipitation Index (SPI)** | How unusual is rainfall accumulated over 3, 6 or 12 months compared with the local historical climate? | A standardised measure of rainfall departure |

CDD and the aridity index describe physical conditions using the same definitions across locations. SPI instead measures rainfall relative to each location’s history. A humid region and a desert can therefore have similar SPI values when both experience similarly unusual rainfall deficits, even though their rainfall totals differ greatly.

Reading these indicators together helps distinguish a normally dry climate or seasonal dry spell from an unusual rainfall shortage.

#### 5.3.1 Consecutive Dry Days (CDD)

CDD measures the longest run of consecutive days within a year when daily rainfall remains below 1 mm. A day with rainfall ≥ 1 mm ends the run. This follows the Climdex definition (Zhang et al. 2011; Appendix A.6).

The threshold allows for small amounts of rain: a day with 0.5 mm still counts as dry for this indicator. IRT calculates the longest run for each year and averages these annual values over the selected analysis period.

A long run can occur in an arid region or in a wetter region with a pronounced dry season. CDD therefore describes the persistence of dry weather, but does not by itself establish whether rainfall is unusually low or whether annual water supply is limited. The aridity index and SPI provide those additional perspectives.

**Longest monsoon dry spell and rainfall totals**

The year’s longest dry spell usually falls in the dry season, so it cannot show breaks in the monsoon. The monsoon dry spell applies the same 1 mm rule to 1 June–30 September only; a dry spell that began before June is counted from 1 June. Climate models project more monsoon rain for most of India, so this measure changes little. That does not mean drought risk is unchanged: it does not count evaporation, groundwater or water demand.

The rainfall totals add the rain of every day, not only wet days, as IMD’s seasonal totals do. June–September is not the main rainy season in Tamil Nadu, where it brings about a third of the year’s rain.

Compared with IMD gridded rainfall for 1990–2010, the district averages are close for June–September (945 mm against 959) and about 5% low for the year (1,231 mm against 1,300). The difference is large in some wet hill and coastal states: the models give about half of IMD’s annual rainfall in Goa and about a third less in Arunachal Pradesh and Sikkim, and more than IMD in Mizoram and Manipur. The monsoon dry spell averages 15.6 days against IMD’s 14.1.

#### 5.3.2 Aridity Index and Reference Evapotranspiration

The aridity index compares annual rainfall with estimated evaporative demand:

$$\text{Aridity index}=\frac{\text{Annual precipitation}}{\text{Annual potential evapotranspiration}}=\frac{P}{\mathrm{PET}}$$

Both quantities are measured in millimetres, so the ratio has no units. A value of 1 means annual rainfall equals estimated demand; a value below 1 means rainfall is smaller. Lower values indicate a drier climate relative to that demand.

**What evaporative demand means**

Evapotranspiration combines water evaporating from surfaces with water released by plants through transpiration. The amount that actually occurs depends on both atmospheric conditions and the water available.

IRT estimates **reference evapotranspiration**, written as $ET_0$: the evapotranspiration expected from a standard, well-watered grass surface. It uses this reference estimate as a proxy for potential evapotranspiration, or PET (Allen et al. 1998).

The resulting ratio describes climatic water supply relative to reference evaporative demand. It does not directly account for runoff, soil-water storage, groundwater or irrigation, and it does not estimate actual evapotranspiration.

**Estimating daily PET**

IRT uses the **Hargreaves–Samani equation**, which estimates reference evapotranspiration from daily maximum and minimum temperature, latitude and day of year (Hargreaves and Samani 1985; Allen et al. 1998, eq. 52):

$$\mathrm{PET}=0.0023\,(T_{\mathrm{mean}}+17.8)\sqrt{T_{\max}-T_{\min}}\;R_a$$

Here:

- $T_{\max}$ and $T_{\min}$ are daily maximum and minimum temperature in °C.
- $T_{\mathrm{mean}}=(T_{\max}+T_{\min})/2$, following the FAO-56 definition. It is calculated from these two temperatures rather than taken from the daily mean temperature variable.
- $R_a$ is extraterrestrial radiation, expressed as an equivalent depth of evaporated water in mm day⁻¹.
- PET is estimated in mm day⁻¹.

The equation combines three influences. The mean-temperature term increases the estimate as conditions become warmer. The daily temperature range acts as an empirical proxy for surface solar radiation: clear days often have a wider range than cloudy days. Extraterrestrial radiation accounts for the solar energy available at a given latitude and time of year.

Hargreaves–Samani does not use humidity, wind or measured surface radiation. FAO presents it as an alternative when meteorological inputs are limited; **FAO Penman–Monteith** is the standard reference method.

**Calculating extraterrestrial radiation**

Extraterrestrial radiation is the solar energy arriving at the top of the atmosphere. IRT calculates it from latitude and day of year using the FAO-56 equations:

$$R_a=\frac{24(60)}{\pi}\,G_{sc}\,d_r
\left[\omega_s\sin\varphi\sin\delta+
\cos\varphi\cos\delta\sin\omega_s\right]$$

Here, $G_{sc}=0.0820$ MJ m⁻² min⁻¹ is the solar constant, $\varphi$ is latitude in radians, $\delta$ is solar declination, $d_r$ describes the changing Earth–Sun distance, and $\omega_s$ is the sunset hour angle (Allen et al. 1998, eqs. 21–25).

This calculation gives radiation in MJ m⁻² day⁻¹. Before using it in the Hargreaves–Samani equation, IRT converts it to an equivalent water depth by multiplying by **0.408**. The factor comes from the energy needed to evaporate water, approximately 2.45 MJ kg⁻¹. This conversion keeps the PET estimate in mm day⁻¹.

**Method limitations and data checks**

Hargreaves–Samani estimates evaporative demand from temperature and calculated extraterrestrial radiation. Its accuracy depends on local climatic conditions. FAO recommends comparison with Penman–Monteith estimates and local calibration where needed, noting that Hargreaves can underestimate demand in high winds and overestimate it under high relative humidity (Allen et al. 1998).

Days when maximum temperature is below minimum temperature are treated as missing and count against the monthly coverage requirement. Equal maximum and minimum temperatures produce zero PET under the equation. For otherwise valid temperature pairs, negative estimates are set to zero; these can occur when mean temperature is below −17.8°C.

**Calculating the annual ratio**

IRT sums daily rainfall and PET into calendar-month totals. Each series must have at least **90% daily coverage** for a month to be retained. A year contributes only when all twelve months have valid totals for both rainfall and PET:

$$\text{P/PET}_y=
\frac{\sum_{m=1}^{12}P_{m,y}}
{\sum_{m=1}^{12}\mathrm{PET}_{m,y}}$$

The annual ratios are calculated separately at each grid cell, then averaged over the analysis period and combined into district or block values using area weights.

Calculating PET from an average district temperature would give a different result because the equation depends nonlinearly on temperature. IRT therefore completes the cell-level calculation before spatial averaging. With matching boundaries and valid-data coverage, combining block results by area reproduces the district mean (§4.2).

**Interpreting the value**

The following aridity classes provide broad climatic reference categories (Middleton and Thomas 1992):

| Class | P/PET |
|---|---|
| Hyper-arid | Below 0.05 |
| Arid | 0.05 to below 0.20 |
| Semi-arid | 0.20 to below 0.50 |
| Dry sub-humid | 0.50 to below 0.65 |
| Humid | 0.65 or above |

These boundaries are classification conventions. They do not establish whether enough water is available for a particular crop, ecosystem or community. That also depends on rainfall timing, soils, vegetation and water management. The PET method and averaging period can affect the classification.

The ratio has no upper bound. For example, Kerala district values are roughly 1.3–1.9. Nagpur, at approximately 0.62, and Jaisalmer, at approximately 0.07, illustrate how the index distinguishes climates with very different annual supply-to-demand balances, even where their longest dry spells are of similar duration.

**Interpreting projected changes**

An increase in P/PET means annual rainfall has increased relative to estimated evaporative demand. It does not necessarily mean drought hazard has decreased.

For example, annual rainfall could increase while becoming concentrated into fewer events, leaving longer dry spells between them. The annual ratio would not show that change in rainfall timing. Read projected P/PET alongside CDD and SPI for the selected location, scenario and period. A higher ratio alone does not establish improved soil moisture, streamflow or agricultural water availability.

The PET estimate also omits changes in humidity, wind and plant physiology. Elevated CO₂ can reduce water loss through plant stomata, a response that this reference-demand calculation does not represent. Research shows that some PET-based approaches can overstate future drying compared with modelled land-surface responses (Roderick et al. 2015; Milly and Dunne 2016).

Changes in IRT’s P/PET therefore describe changes in this climatic indicator. They do not directly predict actual evapotranspiration, soil moisture or ecosystem drought.

**Model coverage**

PET requires both `tasmax` and `tasmin`. IITM-ESM, one of the 24 models listed in §2.1, supplies neither variable, and CMCC-CM2-SR5 and TaiESM1 are excluded for faulty temperature files. The aridity ensemble therefore uses up to **21 models**, compared with up to 24 for the precipitation-only indicators. The contributing count also depends on valid-data coverage (§4.3).

#### 5.3.3 Standardised Precipitation Index (SPI)

The **Standardised Precipitation Index (SPI)** describes how unusually wet or dry a period is compared with the local historical rainfall distribution (McKee et al. 1993).

SPI uses accumulated rainfall over a specified number of months:

| Indicator | Physical interpretation |
|---|---|
| **SPI-3: rainfall over three months** | Highlights recent or seasonal rainfall deficits, relevant to soil moisture, crop establishment and rain-fed agriculture. |
| **SPI-6: rainfall over six months** | Highlights deficits persisting across a growing season or monsoon period, relevant to seasonal water availability. |
| **SPI-12: rainfall over twelve months** | Highlights sustained rainfall deficits that may contribute to reduced streamflow, reservoir inflows and groundwater recharge. |

Each indicator includes the current month and the preceding months in its accumulation window. These applications reflect typical response times; SPI measures rainfall departures, while actual effects depend on local soils, catchments, aquifers and water management.

Negative SPI values indicate less rainfall than expected from the historical distribution; positive values indicate more. A value near zero represents conditions near the middle of that distribution. Because SPI accounts for local rainfall patterns, a dry region and a humid region can have similar SPI values despite receiving very different rainfall amounts.

**Preparing the rainfall series**

IRT converts daily precipitation (`pr`) to millimetres and sums it into calendar-month totals. A month must have valid data for at least **90% of its days**; otherwise its total is marked missing.

The monthly series retains every calendar month, including those marked missing, and is trimmed to complete January–December years. The `climate_indices` Python package (Adams 2021) then calculates rolling rainfall totals over 3, 6 or 12 months.

**Establishing the historical reference**

IRT fits a separate rainfall distribution for each grid cell, climate model, calendar month and accumulation timescale, using **1990–2010** as the baseline.

For example, the July SPI-3 reference uses May–July rainfall totals from successive baseline years. January SPI-3 has its own reference, based on November–January totals. This ensures that each accumulated rainfall value is compared with the appropriate season.

Each fit uses at most 21 baseline accumulated totals. Missing data or incomplete accumulation windows can reduce the number available.

**Converting rainfall totals to SPI**

The calculation first estimates where an accumulated rainfall total falls within its historical distribution. It then converts that position into an SPI value.

Positive accumulated totals are fitted to a two-parameter **Gamma distribution**, using the Method of Moments:

$$f(x;\alpha,\beta)=
\frac{x^{\alpha-1}e^{-x/\beta}}
{\beta^\alpha\Gamma(\alpha)},\qquad x>0$$

Here, $x$ is accumulated rainfall, $\alpha$ controls the distribution’s shape and $\beta$ its scale. The Method of Moments estimates these parameters from the positive baseline totals.

Some accumulation windows may have no rainfall. Their frequency is represented separately by $q$, the fraction of valid baseline totals equal to zero. Combining this with the Gamma cumulative distribution gives:

$$H(x)=q+(1-q)\,G(x;\alpha,\beta)$$

Here, $G(x)$ gives the cumulative probability for positive rainfall totals, and $H(x)$ includes the possibility of zero rainfall.

SPI is calculated by converting this cumulative probability to the corresponding value on a standard normal distribution:

$$\mathrm{SPI}=\Phi^{-1}\!\left(H(x)\right)$$

The standard normal distribution has a mean of zero and a standard deviation of one. This conversion puts rainfall departures from different locations and seasons onto a common scale.

[FIGURE: fig_14_spi_derivation.svg | Illustrative July SPI-3 calculation. May, June and July rainfall totals of 30, 80 and 130 mm give 240 mm. An illustrative Gamma reference with shape 6, scale 80 mm and q = 0 has a mean of 480 mm. The 240 mm total has cumulative probability approximately 0.084, corresponding to SPI ≈ −1.38. A shared probability scale links the rainfall and standard-normal distributions; shading marks SPI < −1. The dashed bracket shows how the three-month window moves to June–August. These totals and reference parameters are illustrative. IRT fits each calendar month and accumulation timescale separately using its 1990–2010 baseline.]

The fitted parameters remain unchanged when evaluating future SSP data. Historical and future SPI values therefore describe departures from the same historical reference.

**Interpreting SPI**

SPI describes rainfall departures, rather than water availability directly. It does not include evaporative demand, soil moisture, groundwater or water management.

The fitted distribution is an estimate, so very large positive or negative SPI values should be interpreted with care. Uncertainty in the fit can also affect whether a month falls below the **−1 threshold** used by IRT’s drought indicators.

**Annual drought indicators**

IRT derives two indicators from each monthly SPI series:

- **Drought event count:** the number of separate episodes within a year when SPI remains below −1. Consecutive qualifying months belong to the same episode.
- **Maximum drought spell:** the longest run of consecutive months within a year when SPI remains below −1, measured in months.

IRT summarises these annual cell values differently over the selected analysis period. It takes the **mean annual event count**, but the **largest annual maximum-spell value** at each cell. It then combines the cell results into district or block values using area weights (§§4.2–4.3).

The resulting maximum-spell value can combine cell-level droughts that occurred in different years. It need not represent a single drought shared across the district or block.

Annual administrative series are also available. Taking the maximum of those spatially averaged annual values can give a different result from selecting each cell’s maximum first, as explained in §4.3.

### 5.4 Wet-Bulb Temperature and Wet-Bulb Globe Temperature

Air temperature alone does not describe the heat people experience. Humidity affects how readily sweat evaporates, while sunlight and air movement affect heat exchange with the surroundings. IRT uses two related measures to describe these conditions:

| Measure | What it describes |
|---|---|
| **Wet-bulb temperature** | The combined effect of air temperature and humidity on evaporative cooling |
| **Wet-bulb globe temperature (WBGT)** | Environmental heat stress under specified conditions, with separate estimates for shade and sun exposure |

Both are expressed in °C, but their values have different meanings. A wet-bulb temperature of 30°C and a WBGT of 30°C are not equivalent conditions.

#### 5.4.1 Wet-Bulb Temperature

Wet-bulb temperature describes the temperature reached through evaporative cooling under specified conditions. Higher values generally indicate that evaporation is less effective at removing heat.

IRT estimates wet-bulb temperature from daily mean air temperature (`tas`) and relative humidity (`hurs`) using the Stull (2011) approximation:

$$\begin{aligned}
T_{wb}={}&T\,\arctan\!\left(0.151977\sqrt{RH+8.313659}\right)\\
&+\arctan(T+RH)-\arctan(RH-1.676331)\\
&+0.00391838\,RH^{1.5}\arctan(0.023101\,RH)-4.686035
\end{aligned}$$

Here, $T$ is air temperature in °C and $RH$ is relative humidity in percent.

The approximation has a reported mean absolute error below 0.3°C within its stated range: air temperature from −20°C to 50°C and relative humidity from 5% to 99%, excluding jointly cold and low-humidity conditions. This describes the approximation’s performance against psychrometric wet-bulb temperature; it does not include uncertainty from climate-model inputs or daily averaging.

IRT calculates the daily estimate at each grid cell before spatial aggregation. It reports annual and March–May means, the annual maximum, and counts of days reaching 28°C or 30°C.

These calculations use **daily mean inputs**. The annual maximum is therefore the largest daily estimate, rather than an hourly peak. Likewise, threshold counts describe days whose daily estimate reaches the threshold; they do not measure hours of exposure.

**Interpreting heat stress**

Wet-bulb temperature helps describe the environmental constraint on evaporative cooling, but a person’s response also depends on radiation, air movement, clothing, activity and physiology.

Sherwood and Huber (2010) proposed 35°C wet-bulb as a theoretical limit under idealised conditions. Laboratory work subsequently found uncompensable heat stress at lower wet-bulb temperatures: Vecellio et al. (2022) reported an average of about 30.6°C in warm, humid conditions among young, healthy adults undertaking low-intensity activity, with lower critical wet-bulb temperatures in hotter, drier conditions.

IRT’s 28°C and 30°C thresholds help compare the frequency of high wet-bulb conditions. They do not define universal safe exposure limits.

#### 5.4.2 WBGT in Shade

**Wet-bulb globe temperature (WBGT)** combines temperature components representing evaporative cooling, radiant heat and air temperature. IRT’s shaded WBGT follows the approach developed by CarbonPlan, using daily climate data to estimate daily peak conditions (Chegwidden and Freeman 2023).

The calculation uses:

- Daily maximum air temperature (`tasmax`).
- Daily mean specific humidity (`huss`).
- Surface pressure estimated from grid-cell elevation and daily mean temperature (`tas`).

Specific humidity and estimated pressure are used to calculate relative humidity at the daily maximum temperature. This avoids pairing the hottest temperature of the day with daily mean relative humidity, which generally represents a different time of day.

Following CarbonPlan’s shaded calculation, IRT assumes mean radiant temperature equals air temperature and uses a fixed wind speed of **0.5 m/s**. The temperature components are combined as:

$$\mathrm{WBGT}_{\mathrm{shade,raw}}
=0.7T_w+0.2T_g+0.1T_a$$

Here, $T_w$ is the estimated wet-bulb temperature, $T_g$ is the estimated globe temperature under the shaded assumptions, and $T_a$ is air temperature. The calculation uses daily maximum air temperature to approximate the daily peak WBGT. It does not reconstruct the full hourly cycle.

**Bias correction**

IRT adjusts the shaded estimates using **additive quantile delta mapping (QDM)** against the UHE-Daily reference over **1985–2014**. QDM adjusts the historical distribution towards the reference while retaining the model’s projected temperature changes at corresponding quantiles.

UHE-Daily provides estimated daily maximum shaded WBGT derived from CHIRTS temperature and humidity information (Tuholske et al. 2021). It is a reference dataset, rather than a network of direct WBGT measurements.

The correction is fitted separately at each grid cell before administrative aggregation. Its 1985–2014 calibration period is distinct from IRT’s **1990–2010 reporting baseline**.

#### 5.4.3 WBGT in Sun

Sunlight increases heat load, while wind changes heat exchange with the surroundings. IRT’s outdoor WBGT extends the corrected shaded estimate with a radiation-and-wind adjustment following CarbonPlan’s approach:

$$\mathrm{WBGT}_{\mathrm{sun}}
=\mathrm{WBGT}_{\mathrm{shade,corrected}}
+\Delta_{\mathrm{sun}}$$

The adjustment uses daily surface solar radiation (`rsds`) and wind speed (`sfcWind`). Daily radiation is distributed through the day using solar geometry to estimate peak radiation. The adjustment then varies with radiation and wind, using the relationship developed from comparisons reported by Kong and Huber (2022).

This provides an estimate of daily peak WBGT under sun exposure. It remains an approximation based on daily climate inputs, rather than a complete hourly calculation of the body’s surrounding heat environment. CarbonPlan’s method explains the adjustment and its assumptions (Chegwidden and Freeman 2023).

#### 5.4.4 WBGT Outputs and Interpretation

IRT reports annual means and threshold counts for both shaded and outdoor WBGT, together with the annual maximum for outdoor WBGT. These summaries answer different questions:

| Output | What it helps the reader understand |
|---|---|
| **Annual mean WBGT** | How intense is the heat during the hottest part of a typical day, averaged across the year? Higher values indicate a greater average environmental heat burden. An annual mean can still conceal a particularly stressful season. |
| **Annual maximum outdoor WBGT** | How intense do the most extreme sun-exposed conditions become? This helps identify locations where occasional severe heat may be important even when annual averages are moderate. |
| **Days reaching 28°C, 30°C or 32°C WBGT** | How frequently do high heat-stress conditions occur? These counts distinguish places with occasional high-WBGT days from those where such conditions recur through much of a season. Higher thresholds describe progressively more intense conditions. |

**Why shade and sun estimates matter.** A person resting under cover and someone working in an exposed field can experience different heat loads at the same air temperature. Shaded WBGT describes conditions without direct sunlight under the method’s sheltered assumptions. Outdoor WBGT includes an estimated additional heat load from sunlight, modified by wind. Comparing them helps show why access to shade matters for farm workers, construction workers, street vendors and others who spend time outdoors.

**Why both intensity and frequency matter.** Two districts could have similar annual maximum WBGT, but one might reach high values on a few days while the other does so repeatedly. The maximum describes the most intense conditions; threshold counts describe how often high conditions occur. Together, they help inform planning for shade, cooler rest spaces, work scheduling and heat preparedness.

**WBGT combines temperature, humidity and the assumed exposure conditions, so 32°C WBGT describes different conditions from an air temperature of 32°C.** Higher values indicate greater environmental heat stress. The implications for work or activity also depend on physical effort, clothing, acclimatisation and individual susceptibility.

Annual calculations are completed at each grid cell before area weighting to districts and blocks. A threshold count can therefore be fractional: it represents the area-weighted number of qualifying days across the unit. An outdoor annual maximum is similarly an area-weighted summary of cell maxima, which may occur on different dates.

The WBGT calculations use **16 models** with the required inputs. Annual results require complete 365-day cell-years, with 29 February excluded. Districts and blocks must meet a **95% reference-supported area requirement**. Because the reference dataset has no values over the sea, 31 coastal districts and 138 blocks fall below it (among them Chennai, Surat and Ernakulam, and all of Andaman and Nicobar and Lakshadweep) and have no shaded or outdoor WBGT values; this is expected to change when coastal coverage is fixed. Missing results remain missing rather than being reported as zero.

The WBGT indicators are available as additional diagnostics and are excluded from the Heat Stress composite score.

### 5.5 Riverine Flood Metrics (JRC)

Riverine flood metrics use the CEMS-GloFAS RP-100 raster layers (§2.4), independently of the climate grid. All three metrics are calculated directly from those rasters and aggregated to administrative polygons. They describe static snapshots and have no SSP scenario dimension.

**RP-100 upper-tail flood depth** (`jrc_flood_depth_rp100`). For a block, this is the 95th percentile of positive flooded-cell depths within its boundary. It describes the upper end of the modelled depth distribution. For a district, it is the flooded-area-weighted mean of constituent block p95 values. Depth is reported in metres.

**RP-100 flood extent** (`jrc_flood_extent_rp100`). This is the share of a polygon's total area with positive modelled flood depth. It is stored as a fraction and displayed as a percentage.

**IRT flood severity index** (`jrc_flood_depth_index_rp100`). At block level this is an ordinal class (1–5: Very Low, Low, Moderate, High, Extreme). Each block's depth and extent are independently binned and combined through the fixed 5×5 matrix below. These bins and the matrix are IRT interpretation rules, not severity classes supplied by JRC; no independent calibration or validation of the cut-points is established in this note.

[FIGURE: fig_15_jrc_rp100_severity_lookup_matrix.svg | IRT’s fixed RP-100 block severity matrix combines upper-tail flood depth with the flooded share of the block’s total area. The outlined example, 0.8 m depth and 8% extent, receives class 4 (High). The interval bounds are explicit. Depth and extent are distinct inputs; the lookup is not symmetric. Covered dry units receive class 1, while missing source coverage remains no data. District severity is a flooded-area-weighted summary of block classes: classes 2 and 4 with flooded areas of 10 and 30 km² give 3.5, a district index rather than a new block class.]

Depth classes (metres): 0–0.2 → 1; >0.2–0.5 → 2; >0.5–1.0 → 3; >1.0–2.5 → 4; >2.5 → 5. Upper bounds are inclusive.
Extent classes (flooded fraction of polygon): 0–0.01 → 1; >0.01–0.05 → 2; >0.05–0.15 → 3; >0.15–0.25 → 4; >0.25–1 → 5. Upper bounds are inclusive.

The severity class is read from the matrix (rows = extent class, columns = depth class):

| Extent ↓ \ Depth → | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| **1** | 1 | 2 | 2 | 3 | 4 |
| **2** | 2 | 2 | 3 | 4 | 4 |
| **3** | 2 | 3 | 4 | 4 | 5 |
| **4** | 3 | 4 | 4 | 5 | 5 |
| **5** | 4 | 5 | 5 | 5 | 5 |

For example, a block with depth 0.8 m (depth class 3) and extent 8% (extent class 3) receives severity class 4, High.

District severity is the flooded-area-weighted mean of valid constituent block classes, using only blocks with positive flooded area. It is calculated from the block classes, rather than by applying the matrix to district depth and extent.

The result can be fractional. A value of 3.5 is a summary index, not another ordinal class, physical depth, flood probability or expected loss. Averaging classes treats their numerical spacing as useful for summarisation; it does not establish equal increments of real-world damage.

**Distinguishing dry areas from missing data.** A block with source coverage but no positive flood depth receives depth 0 m, extent 0 and severity class 1. A district with valid child-block severity values but no flooded children receives 1.0.

Missing source coverage stays missing. It is not classified as dry. If every child-block severity value is missing, district severity is also missing. For partially covered units, consult the coverage diagnostics: a finite result does not establish that the whole polygon was covered by the source data or modelled as dry.

---

## Appendix A: Complete Metric Reference

The tables below define individual hazard metrics and their units. Sections A.1–A.5 cover the main hazard families; A.6 records additional source metrics.

Abbreviations: DOY = day-of-year percentile threshold; MAM = March–May; DJF = December–January–February; MoM = Method of Moments.

### A.1 Heat Risk and Heat Stress

| Label | Variable(s) | Definition | Units | Baseline | Domain(s) |
|---|---|---|---|---|---|
| Annual mean temperature | tas | Arithmetic mean of daily mean temperature | °C | Not applicable | Heat Risk |
| Summer (MAM) max temp | tasmax | Mean of daily max temperature in months [3,4,5] | °C | Not applicable | Heat Risk |
| Summer (MAM) mean temp | tas | Mean of daily mean temperature in months [3,4,5] | °C | Not applicable | Heat Risk |
| Annual max daily max temp (TXx) | tasmax | Annual maximum of daily maximum temperature | °C | Not applicable | Heat Risk |
| Warmest night (TNx) | tasmin | Annual maximum of daily minimum temperature | °C | Not applicable | Heat Risk |
| Heatwave amplitude | tasmax | Peak daily max temp within the heatwave spell with highest mean exceedance above DOY 90th-pct threshold; min 5 consecutive exceedance days | °C | 1990–2010 | Heat Risk |
| Hot days (TX ≥ 30°C) | tasmax | Count of days where tasmax ≥ 30°C | days | Not applicable | Heat Risk |
| Extreme heat days (TX ≥ 35°C) | tasmax | Count of days where tasmax ≥ 35°C | days | Not applicable | Heat Risk |
| Very hot days (TX ≥ 40°C) | tasmax | Count of days where tasmax ≥ 40°C | days | Not applicable | Heat Risk |
| 40°C season: days earlier | tasmax | Days by which the first run of ≥ 3 days with tasmax ≥ 40°C starts earlier than the model’s own 1990–2010 average; blank where the run occurs in fewer than 90% of baseline years of all models together | days | 1990–2010 | Heat Risk |
| Start of the 40°C season | tasmax | First day of the year’s first run of ≥ 3 days with tasmax ≥ 40°C, shown as a date; same blanks as above | date | 1990–2010 (blanks) | Heat Risk |
| Tropical nights (TN > 25°C) | tasmin | Count of days where tasmin > 25°C | days | Not applicable | Heat Risk |
| Heatwave spell days | tas | Total days inside spells of ≥ 5 consecutive days where tas > DOY 90th-pct threshold | days | 1990–2010 | Heat Risk |
| Heatwave event count | tasmax | Count of distinct spells of ≥ 5 consecutive days where tasmax > DOY 90th-pct threshold | events | 1990–2010 | Heat Risk |
| Warm spell days (WSDI) | tasmax | Count of days inside warm spells of ≥ 6 consecutive days where tasmax > DOY 90th-pct threshold | days | 1990–2010 | Heat Risk, Heat Stress |
| Hot days % (TX90p) | tasmax | Fraction of days where tasmax > DOY 90th-pct threshold; 5-day window | % | 1990–2010 | Heat Risk |
| Warm nights % (TN90p) | tasmin | Fraction of days where tasmin > DOY 90th-pct threshold; 5-day window | % | 1990–2010 | Heat Risk, Heat Stress |
| Annual mean wet-bulb temp | tas, hurs | Annual mean of daily Twb (Stull 2011) | °C | Not applicable | Heat Stress |
| Summer (MAM) mean wet-bulb | tas, hurs | Mean of daily Twb (Stull 2011) in months [3,4,5] | °C | Not applicable | Heat Stress |
| Annual max daily wet-bulb estimate | tas, hurs | Annual maximum of Twb estimated from daily mean tas and hurs (Stull 2011); not an hourly peak | °C | Not applicable | Heat Stress |
| Wet-bulb days (Twb ≥ 28°C) | tas, hurs | Count of days where Twb (Stull 2011) ≥ 28°C | days | Not applicable | Heat Stress |
| Wet-bulb days (Twb ≥ 30°C) | tas, hurs | Count of days where Twb (Stull 2011) ≥ 30°C | days | Not applicable | Heat Stress |
| Tropical nights (TN > 28°C) | tasmin | Count of days where tasmin > 28°C | days | Not applicable | Heat Stress |

### A.2 Cold Risk

| Label | Variable(s) | Definition | Units | Baseline | Domain(s) |
|---|---|---|---|---|---|
| Winter (DJF) mean temp | tas | Mean of daily mean temperature in months [12,1,2] | °C | Not applicable | Cold Risk |
| Winter (DJF) mean min temp | tasmin | Mean of daily minimum temperature in months [12,1,2] | °C | Not applicable | Cold Risk |
| Coldest night (TNn) | tasmin | Annual minimum of daily minimum temperature | °C | Not applicable | Cold Risk |
| Winter (DJF) min of min temp | tasmin | Minimum of daily minimum temperature in months [12,1,2] | °C | Not applicable | Cold Risk |
| Cold nights (TN ≤ 10°C) | tasmin | Count of days where tasmin ≤ 10°C | days | Not applicable | Cold Risk |
| Severe cold nights (TN ≤ 5°C) | tasmin | Count of days where tasmin ≤ 5°C | days | Not applicable | Cold Risk |
| Cold days (TX ≤ 15°C) | tasmax | Count of days where tasmax ≤ 15°C | days | Not applicable | Cold Risk |
| Cool days % (TX10p) | tasmax | Fraction of days where tasmax < DOY 10th-pct threshold; 5-day window | % | 1990–2010 | Cold Risk |
| Cool nights % (TN10p) | tasmin | Fraction of days where tasmin < DOY 10th-pct threshold; 5-day window | % | 1990–2010 | Cold Risk |
| Cold spell days (CSDI) | tasmin | Count of days inside cold spells of ≥ 6 consecutive days where tasmin < DOY 10th-pct threshold | days | 1990–2010 | Cold Risk |
| Longest cold-night run (TN ≤ 10°C) | tasmin | Maximum consecutive run of days where tasmin ≤ 10°C | days | Not applicable | Cold Risk |

### A.3 Drought Risk

All SPI metrics use a Gamma distribution fitted by MoM over the calibration period 1990–2010. Event/spell metrics apply the SPI < −1 threshold (moderate drought onset). The aridity index is an absolute ratio and does not use a calibration baseline. CDD is catalogued in A.6.

| Label | Scale | Definition | Units | Period rollup | Domain(s) |
|---|---|---|---|---|---|
| Aridity index (P/PET) | Annual | Annual precipitation total divided by annual Hargreaves–Samani reference evapotranspiration total (used as PET), formed per grid cell before aggregation (§5.3.2); lower is drier | dimensionless | Period mean | Drought Risk |
| Longest monsoon dry spell | Daily | Maximum consecutive days with precipitation < 1 mm within 1 June–30 September | days | Period mean | Drought Risk |
| June–September rainfall | Daily | Total precipitation from 1 June to 30 September, all days | mm | Period mean | Drought Risk |
| Annual rainfall | Daily | Total precipitation in the year, all days | mm | Period mean | Drought Risk |
| SPI-3 drought events | 3 months | Mean annual count of contiguous SPI episodes below −1 | events/yr | Period mean | Drought Risk |
| SPI-6 drought events | 6 months | As above at 6-month scale | events/yr | Period mean | Drought Risk |
| SPI-12 drought events | 12 months | As above at 12-month scale | events/yr | Period mean | Drought Risk |
| SPI-3 max drought spell | 3 months | Period maximum of within-year longest SPI episode below −1 | months | Period max | Drought Risk |
| SPI-6 max drought spell | 6 months | As above at 6-month scale | months | Period max | Drought Risk |
| SPI-12 max drought spell | 12 months | As above at 12-month scale | months | Period max | Drought Risk |

### A.4 Extreme Rainfall | Flash Flood Risk

All metrics derived from `pr` (mm day⁻¹). ETCCDI standard: Zhang et al. (2011).

| Label | Definition | Units | Baseline | Domain(s) |
|---|---|---|---|---|
| Max 1-day precipitation (Rx1day) | Annual maximum of daily precipitation total | mm | Not applicable | Extreme Rainfall |
| Max 5-day precipitation (Rx5day) | Annual maximum of consecutive 5-day precipitation total | mm | Not applicable | Extreme Rainfall |
| Very heavy rain days (R20mm) | Count of days where precipitation ≥ 20 mm | days | Not applicable | Extreme Rainfall |
| Very wet day total (R95p) | Annual total precipitation on days exceeding p95 of baseline wet-day distribution (wet day ≥ 1 mm) | mm | 1990–2010 | Extreme Rainfall |
| Very wet day fraction (R95pTOT) | R95p as a fraction of annual wet-day total × 100 | % | 1990–2010 | Extreme Rainfall |
| Consecutive wet days (CWD) | Maximum consecutive days with precipitation ≥ 1 mm | days | Not applicable | Extreme Rainfall |

### A.5 Riverine Flood

Source: CEMS-GloFAS Global River Flood Hazard Maps Version 2.1 (RP-100 layers). Static snapshot; no SSP scenario dimension.

| Label | Definition | Units | Role |
|---|---|---|---|
| Flood severity index | Block: IRT 5×5 depth-by-extent matrix, ordinal class 1–5. District: flooded-area-weighted mean of valid block classes; may be fractional | index (1–5) | Severity screening summary |
| RP-100 flood depth | Block: p95 of positive flooded-cell depths within polygon. District: flooded-area-weighted mean of block p95 values | m | Physical metric |
| RP-100 flood extent | Share of polygon area with positive modelled flood depth | fraction (%) | Physical metric |

### A.6 Additional source metrics

These additional metrics describe dry-spell persistence, extreme-rainfall concentration, drought-month frequency, and rainfall variability. All four are derived from daily precipitation.

| Label | Definition | Units | Baseline | Domain(s) |
|---|---|---|---|---|
| Consecutive dry days (CDD) | Maximum run of consecutive days with precipitation < 1 mm in the year (a dry day is `pr` < 1 mm; Climdex CDD) | days | Not applicable | Drought Risk; Industrial, Investment, Asset (Thermal), Asset (Hydropower), Life & Livelihood |
| Extremely wet-day precipitation (R99p) | Annual total precipitation on days exceeding the 99th percentile of baseline wet-day precipitation (wet day ≥ 1 mm; ETCCDI R99p) | mm | 1990–2010 | Investment |
| SPI-3 moderate-drought months | Annual count of calendar months with 3-month SPI below −1, averaged over the analysis period. A persistence/low-flow proxy, distinct from the SPI-3 *event-count* and *max-spell* metrics in A.3 | months | 1990–2010 (SPI calibration) | Asset (Thermal) |
| R95p inter-annual variability (CV) | Coefficient of variation (σ ⁄ μ) of annual R95p very-wet-day totals across the years within the selected future period; an inflow-predictability proxy. The R95p p95 threshold uses the baseline distribution, but the CV itself is computed across the future-period years, not against the baseline | ratio (dimensionless) | 1990–2010 (R95p threshold) | Asset (Hydropower) |

---

## References

Adams, J. (2021). *climate_indices: An open source Python library providing reference implementations of commonly used climate indices* [Computer software]. https://github.com/monocongo/climate_indices

Allen, R. G., Pereira, L. S., Raes, D., and Smith, M. (1998). *Crop evapotranspiration — Guidelines for computing crop water requirements.* FAO Irrigation and Drainage Paper 56. Food and Agriculture Organization of the United Nations, Rome.

Anandhi, A., Frei, A., Pierson, D. C., Schneiderman, E. M., Zion, M. S., Lounsbury, D., and Matonse, A. H. (2011). Examination of change factor methodologies for climate change impact assessment. *Water Resources Research*, 47, W03501. https://doi.org/10.1029/2010WR009104

Annamalai, H., Boos, W. R., Martin, G., Mapes, B. E., Ming, Y., Mukhopadhyay, P., Koh, T. Y., and Rao, S. A. (2021). Grand Challenges in Asian Summer Monsoon Modeling: Representation of Processes and Sources of Model Error. In *The Multiscale Global Monsoon System*, pp. 367–385. World Scientific. https://doi.org/10.1142/9789811216602_0029

Baugh, C., Colonese, J., D'Angelo, C., Dottori, F., Neal, J., Prudhomme, C., and Salamon, P. (2024). Global river flood hazard maps (Version 2.1) [Dataset]. European Commission, Joint Research Centre (JRC). https://doi.org/10.2905/JRC.VD32YWG

Boos, W. R., and Hurley, J. V. (2013). Thermodynamic Bias in the Multimodel Mean Boreal Summer Monsoon. *Journal of Climate*, 26, 2279–2287. https://doi.org/10.1175/JCLI-D-12-00493.1

Chegwidden, O., and Freeman, J. (2023). *Modeling extreme heat in a changing climate.* CarbonPlan, 5 September 2023. https://carbonplan.org/research/extreme-heat-explainer

Department of Science and Technology (DST) (2021). *Climate Vulnerability Assessment for Adaptation Planning in India Using a Common Framework.* DST, Government of India — IIT Mandi, IIT Guwahati and IISc Bengaluru.

Dubash, N. K., and Jogesh, A. (2014). *From Margins to Mainstream? State Climate Change Planning in India.* Centre for Policy Research, New Delhi.

Gasparrini, A., Guo, Y., Hashizume, M., Lavigne, E., Zanobetti, A., Schwartz, J., et al. (2015). Mortality risk attributable to high and low ambient temperature: a multicountry observational study. *The Lancet*, 386(9991), 369–375. https://doi.org/10.1016/S0140-6736(14)62114-0

Government of India (2008). *National Action Plan on Climate Change.* Prime Minister's Council on Climate Change, New Delhi.

Government of India, Ministry of Finance (2018). *Economic Survey 2017–18, Volume I*, Chapter 6: "Climate, Climate Change, and Agriculture: Coping with Climate Change." Department of Economic Affairs, New Delhi.

Hargreaves, G. H., and Samani, Z. A. (1985). Reference crop evapotranspiration from temperature. *Applied Engineering in Agriculture*, 1(2), 96–99. https://doi.org/10.13031/2013.26773

Hawkins, E., and Sutton, R. (2012). Time of emergence of climate signals. *Geophysical Research Letters*, 39, L01702. https://doi.org/10.1029/2011GL050087

Hrudya, P. H., Varikoden, H., and Vishnu, R. (2021). A review on the Indian summer monsoon rainfall, variability and its association with ENSO and IOD. *Meteorology and Atmospheric Physics*, 133, 1–14. https://doi.org/10.1007/s00703-020-00734-5

IPCC (2022). *Summary for Policymakers.* In *Climate Change 2022: Impacts, Adaptation and Vulnerability* (Working Group II contribution to the Sixth Assessment Report). Cambridge University Press.

India Meteorological Department (IMD) (n.d.). *FAQ on Heat Wave*, pp. 1–2: criteria for declaring heat waves in India. Ministry of Earth Sciences. https://internal.imd.gov.in/section/nhac/dynamic/FAQ_heat_wave.pdf

Jain, S., Salunke, P., Mishra, S. K., Sahany, S., and Choudhary, N. (2019). Advantage of NEX-GDDP over CMIP5 and CORDEX data: Indian Summer Monsoon. *Atmospheric Research*, 228, 152–160. https://doi.org/10.1016/j.atmosres.2019.05.026

Konda, G., and Vissa, N. K. (2023). Evaluation of CMIP6 models for simulations of surplus/deficit summer monsoon conditions over India. *Climate Dynamics*, 60, 1023–1042. https://doi.org/10.1007/s00382-022-06367-1

Kong, Q., and Huber, M. (2022). Explicit Calculations of Wet-Bulb Globe Temperature Compared With Approximations and Why It Matters for Labor Productivity. *Earth’s Future*, 10, e2021EF002334. https://doi.org/10.1029/2021EF002334

Lalande, M., Ménégoz, M., Krinner, G., Naegeli, K., and Wunderle, S. (2021). Climate change in the High Mountain Asia in CMIP6. *Earth System Dynamics*, 12, 1061–1098. https://doi.org/10.5194/esd-12-1061-2021

Maurer, E. P., Hidalgo, H. G., Das, T., Dettinger, M. D., and Cayan, D. R. (2010). The utility of daily large-scale climate data in the assessment of climate change impacts on daily streamflow in California. *Hydrology and Earth System Sciences*, 14(6), 1125–1138. https://doi.org/10.5194/hess-14-1125-2010

McKee, T. B., Doesken, N. J., and Kleist, J. (1993). The relationship of drought frequency and duration to time scales. *Proceedings of the 8th Conference on Applied Climatology*, 17–22 January, Anaheim, California. American Meteorological Society, 179–184.

Middleton, N., and Thomas, D. S. G. (eds.) (1992). *World Atlas of Desertification.* United Nations Environment Programme / Edward Arnold, London.

Milly, P. C. D., and Dunne, K. A. (2016). Potential evapotranspiration and continental drying. *Nature Climate Change*, 6, 946–949. https://doi.org/10.1038/nclimate3046

Molnar, P., Boos, W. R., and Battisti, D. S. (2010). Orographic Controls on Climate and Paleoclimate of Asia: Thermal and Mechanical Roles for the Tibetan Plateau. *Annual Review of Earth and Planetary Sciences*, 38, 77–102. https://doi.org/10.1146/annurev-earth-040809-152456

NASA (2024). *NASA Earth Exchange Global Daily Downscaled Projections (NEX-GDDP-CMIP6): Technical Note*, updated 1 February 2024, §4.2. https://www.nccs.nasa.gov/wp-content/uploads/2024/03/NEX-GDDP-CMIP6-Tech_Note_4.pdf

Nicolas, Q., and Boos, W. R. (2025). Sensitivity of tropical orographic precipitation to wind speed with implications for future projections. *Weather and Climate Dynamics*, 6, 231–244. https://doi.org/10.5194/wcd-6-231-2025

OECD and European Commission, Joint Research Centre (2008). *Handbook on Constructing Composite Indicators: Methodology and User Guide.* OECD Publishing, Paris. https://doi.org/10.1787/9789264043466-en

Rajendran, K., Surendran, S., Varghese, S. J., and Sathyanath, A. (2022). Simulation of Indian summer monsoon rainfall, interannual variability and teleconnections: evaluation of CMIP6 models. *Climate Dynamics*, 58, 2693–2723. https://doi.org/10.1007/s00382-021-06027-w

Raymond, C., Matthews, T., and Horton, R. M. (2020). The emergence of heat and humidity too severe for human tolerance. *Science Advances*, 6(19), eaaw1838. https://doi.org/10.1126/sciadv.aaw1838

Reserve Bank of India (RBI) (2023). *Report on Currency and Finance 2022–23: Towards a Greener Cleaner India.* RBI, Mumbai.

Roderick, M. L., Greve, P., and Farquhar, G. D. (2015). On the assessment of aridity with changes in atmospheric CO₂. *Water Resources Research*, 51(7), 5450–5463.

Roulo, D., Pichuka, S., and Menon, R. P. (2026). From Global to Basin-Scale: Identifying Best-Performing CMIP6 Models Across Indian River Basins Through Downscaled Precipitation Products. *International Journal of Climatology*, 46(7), e70367. https://doi.org/10.1002/joc.70367

Santer, B. D., Mears, C., Doutriaux, C., Caldwell, P., Gleckler, P. J., Wigley, T. M. L., Solomon, S., Gillett, N. P., Ivanova, D., Karl, T. R., Lanzante, J. R., Meehl, G. A., Stott, P. A., Taylor, K. E., Thorne, P. W., McCarthy, M. P., and Wehner, M. F. (2011). Separating signal and noise in atmospheric temperature changes: The importance of timescale. *Journal of Geophysical Research: Atmospheres*, 116, D22105. https://doi.org/10.1029/2011JD016263

Sheffield, J., Goteti, G., and Wood, E. F. (2006). Development of a 50-year high-resolution global dataset of meteorological forcings for land surface modeling. *Journal of Climate*, 19(13), 3088–3111.

Sherwood, S. C., and Huber, M. (2010). An adaptability limit to climate change due to heat stress. *Proceedings of the National Academy of Sciences*, 107(21), 9552–9555. https://doi.org/10.1073/pnas.0913352107

Singh, C., Deshpande, T., and Basu, R. (2017). How do we assess vulnerability to climate change in India? A systematic review of literature. *Regional Environmental Change*, 17(2), 527–538. https://doi.org/10.1007/s10113-016-1043-y

Singh, J., Singh, N., Ojha, N., Sharma, A., Pozzer, A., Kumar, N. K., Rajeev, K., Gunthe, S. S., and Kotamarthi, V. R. (2021). Effects of spatial resolution on WRF v3.8.1 simulated meteorology over the central Himalaya. *Geoscientific Model Development*, 14, 1427–1443. https://doi.org/10.5194/gmd-14-1427-2021

Stull, R. (2011). Wet-bulb temperature from relative humidity and air temperature. *Journal of Applied Meteorology and Climatology*, 50(11), 2267–2269. https://doi.org/10.1175/JAMC-D-11-0143.1

Tebaldi, C., and Knutti, R. (2007). The use of the multi-model ensemble in probabilistic climate projections. *Philosophical Transactions of the Royal Society A*, 365, 2053–2075. https://doi.org/10.1098/rsta.2007.2076

Thrasher, B., Wang, W., Michaelis, A., Melton, F., Lee, T., and Nemani, R. (2022). NASA Global Daily Downscaled Projections, CMIP6. *Scientific Data*, 9, 262. https://doi.org/10.1038/s41597-022-01393-4

Tuholske, C., Caylor, K., Funk, C., Verdin, A., Sweeney, S., Grace, K., Peterson, P., and Evans, T. (2021). Global urban population exposure to extreme heat. *Proceedings of the National Academy of Sciences*, 118(41), e2024792118. https://doi.org/10.1073/pnas.2024792118

Varghese, S. J., Pentakota, S., Thadivalasa, P., Podapati, G., and Ashok, K. (2025). Changes in physical characteristics of extreme rainfall events during the Indian summer monsoon based on downscaled and bias-corrected CMIP6 models. *Scientific Reports*, 15, 3679. https://doi.org/10.1038/s41598-025-87949-x

Vecellio, D. J., Wolf, S. T., Cottle, R. M., and Kenney, W. L. (2022). Evaluating the 35°C wet-bulb temperature adaptability threshold for young, healthy subjects (PSU HEAT Project). *Journal of Applied Physiology*, 132(2), 340–345. https://doi.org/10.1152/japplphysiol.00738.2021

Wang, B., Biasutti, M., Byrne, M. P., Castro, C., Chang, C.-P., Cook, K., et al. (2021). Monsoons Climate Change Assessment. *Bulletin of the American Meteorological Society*, 102, E1–E19. https://doi.org/10.1175/BAMS-D-19-0335.1

Wood, A. W., Maurer, E. P., Kumar, A., and Lettenmaier, D. P. (2002). Long-range experimental hydrologic forecasting for the eastern United States. *Journal of Geophysical Research: Atmospheres*, 107(D20), 4429. https://doi.org/10.1029/2001JD000659

Zhang, X., Alexander, L., Hegerl, G. C., Jones, P., Klein Tank, A., Peterson, T. C., Trewin, B., and Zwiers, F. W. (2011). Indices for monitoring changes in extremes based on daily temperature and precipitation data. *WIREs Climate Change*, 2(6), 851–870. https://doi.org/10.1002/wcc.147

---

*Document last updated: 2026-10-24*
*Maintained by: Abu Bakar Siddiqui Thakur*
