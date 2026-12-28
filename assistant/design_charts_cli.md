# Ask IRT charts in the CLI (BL-0046): design

**Status:** design, 2026-12-28 (CHG-1276). Phase 1 built in CHG-1277 (`change_over_time` and `compare_places`); phase 2
in CHG-1278 (`rank_places`, `screen_places` with two cutoffs, `place_profile`). A screen with three or four cutoffs
gets no chart (one scatter cannot show them); a profile draws each hazard on its own scale, since its hazards have
different units. CHG-1281 (persona run 8): a comparison without the 1990-2010 reference (one column per place, plus
paired model differences for two places) draws the places as bars for the one period shown, never the paired-difference
columns; a panel of zeros draws no bars; image place names wrap and leave room above the notes. CHG-1282: several
charts per reply (D6).
Backlog item: [BL-0046](../docs/BACKLOG.md).

## 1. Goal

When a chart helps, Ask IRT shows one that fits the question and is enough to answer it, and no more. Scope: the CLI
only, for now *(user)*. The vendor web app and the retired Chainlit page are out of scope.

## 2. Decisions

| # | Decision | Source |
|---|---|---|
| D1 | Code picks the chart from the tool the model chose; the model writes no chart and passes no chart numbers | user, 2026-12-28 |
| D2 | The CLI shows inline text charts and, optionally, image files | user, 2026-12-28 |
| D3 | Text charts are bars only, trends included (a four-period text line is coarse and cannot show the model spread); image files draw real lines for trends | build session, shown to the user 2026-12-28 |
| D4 | Image files are drawn with seaborn on matplotlib, as high-DPI PNG (300 dpi, default) or PDF (vector); SVG also offered | user, 2026-12-28 |
| D5 | Seaborn draws only values from the tool result and computes nothing: line plots take `estimator=None` and `errorbar=None`; bar plots cannot take `estimator=None` (seaborn 0.13 raises) and silently draw the mean of two rows for one bar (checked 2026-12-28), so their frame has exactly one row per bar (checked in code) and `errorbar=None`; a spread is drawn only from the models' range the tool read | build session (honesty, AE-02/AE-14; AE-43) |
| D6 | Charts sit beside the tables, not instead of them. Superseded in part by CHG-1282 (user, 2026-12-28, after persona run 8: 47 of 83 charts came from turns with several results and showed only the last): one chart per charted result in the order they ran, comparisons of the same measures for more places and trends or comparisons under another scenario merged into one chart, exact repeats drawn once, at most three charts, then a line saying how many were not drawn | BL-0046, CHG-1282 |

Why code picks (D1): the model already chose the tool from the kind of question, so the tool is the question type.
This needs no new tool-schema characters (the 7,500 budget is nearly used), and no check that reads meaning (AE-13).
If evaluation shows the defaults misfire, a later phase may let the model choose or suppress a chart.

## 3. Charts

| Tool (question) | Text chart (inline) | Image chart |
|---|---|---|
| `change_over_time` ("how will it change", "when will it double") | One bar per period, grouped by scenario | Line per scenario over 1990-2010 and the three future periods; model range shaded where published; the user's threshold as a line |
| `compare_places` ("A vs B") | Bars per place: 1990-2010 and the future value | Paired bars per place; the change labelled |
| `rank_places` ("which are worst") | Sorted bars, top 10-15, the asked place marked | Sorted horizontal bars with model minimum-maximum whiskers; the asked place highlighted |
| `screen_places` (cutoffs on two measures) | The matching places as bars on the first measure | The two measures against each other, cutoff lines, matches highlighted |
| `place_profile` ("how is X") | Change since 1990-2010 per headline hazard | Change per hazard as a dot-and-line chart, hazards as rows |

No chart for `find_places`, `list_measures`, `explain_term`, `read_guidance` or `write_up`.

## 4. Rules code enforces

**Appropriate and sufficient.**
- No chart for one value, one period, or a result with errors or no values.
- At most 15 bars: the top ones by the ranking's order, with "top 15 of N" in the title.
- A snapshot measure (river flood) is never drawn over periods; sea level is drawn from its own 1995-2014 reference.
- If a chart is refused, the reply is unchanged and the reason is logged.

**Honest.** Every chart carries, written by code from the result:
- the measure name and units;
- scenarios in words ("intermediate emissions (SSP2-4.5)") and periods as years;
- the statistic used (median or mean of the models, CHG-1275);
- "Model estimates, not observations";
- the direction where a lower value means more hazard (aridity, winter cold);
- the source line for non-model measures (JRC flood, IPCC sea level).

**Faithful.** Every plotted value equals a value in the tool result (tested). Seaborn computes nothing (D5).

## 5. Structure

- `india_resilience_tool/assistant/charts.py` (new): `ChartSpec`, a plain description built from a `ToolOutcome`
  payload: kind, title, series (label, x, y, optional low/high), units, disclosures, source. It also holds the rules
  of §4. No plotting imports.
- `india_resilience_tool/assistant/chart_text.py` (new): `ChartSpec` to a `rich` renderable (block bars, eighth-block
  precision), placed in the "Ask IRT" panel under the table.
- `india_resilience_tool/assistant/chart_image.py` (new): `ChartSpec` to a seaborn figure, saved as PNG (300 dpi),
  PDF or SVG. Imported only when an image is asked for, so the CLI starts as fast as now.
- `ToolAgent._answer` sets `Answer.chart` from the main result of the turn; the conversation log keeps its summary
  (title and point count, as it does now).
- CLI options: `--charts text|image|both|off` (default `text`), `--chart-format png|pdf|svg` (default `png`),
  `--chart-dir` (default `logs/ask_irt/charts/`, already ignored by git), `--open-charts` (opens the file with the
  system viewer).

Data to add: `change_over_time` publishes each period's value but not its model range; phase 1 adds the
per-period minimum and maximum across models where the yearly model values describe the published value (not the
SPI longest-spell measures, CHG-1253).

Chart labels are English and code-written in phase 1; Hindi or Hinglish titles in image charts would need a
Devanagari font, decided later.

## 6. Dependencies

Installed 2026-12-28 with the user's approval: `seaborn-base` 0.13.2 from conda-forge (seaborn without the
statsmodels extras, which the full `seaborn` package pulls in; 223 KB). The solver also aligned `typing_extensions`
4.16.0 with the environment's `typing-extensions` 4.15.0 metapackage. Listed in `environment.yml`;
`requirements.txt` is only a pointer to conda.

## 7. Testing and evaluation

- **Code tests:** a spec per tool with values equal to the tool values; each refusal rule; the disclosures present;
  the text renderer's bar lengths ordered like the values; an image written to a temporary folder in each format; a
  guard that seaborn is called with its estimators off.
- **Sample page:** every chart kind on real published values, for the user to review the look.
- **Persona round:** the simulators read the CLI output, so they see the text charts; the judges get an item
  "chart appropriate and sufficient".
- AGENTIC_ENGINEERING: a new rule for charts (code draws, from tool values only) and its enforcement row.

## 8. Phases

1. `change_over_time` and `compare_places`: specs, rules, text renderer, image renderer, CLI options, per-period
   model range, tests. One CHG.
2. `rank_places`, `screen_places`, `place_profile`.
3. Evaluation: sample page, persona round with the chart judge item.
4. Later, if wanted: maps as images; the model choosing or suppressing a chart.
