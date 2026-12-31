# Manual dashboard smoke test

Run this checklist after dashboard changes, data refreshes, or repository
cleanup. Use one published State/UT and the same individual climate metric at
district and block levels.

## 1. Check the data root and launch

Activate the `irt` Conda environment from the repository root. Check which
data directory and optimized bundle the app will see.

```bash
python -c "from india_resilience_tool.config.paths import get_paths_config; p = get_paths_config(); print(p.data_dir); print(p.optimized_output_root, p.optimized_output_root.is_dir())"
streamlit run main.py
```

Open the local URL printed by Streamlit. Confirm **Dashboard** opens without
an exception and that **Read the Docs** loads the Technical Guidance Note.
Return to **Dashboard**. Choose a State/UT and an individual metric with
published district and block values. For scenario comparison and trends,
choose a metric with two published future scenarios, a baseline, and yearly
values. Record the State/UT, metric, and scenario-period used.

## 2. Check district exploration

1. Select **District** and **Single district focus**. Choose the domain,
   metric, scenario, period, and statistic. In **Map view**, select
   **Absolute value**. Confirm the map draws coloured districts and hover
   shows the district name and value.
2. Click a district. Confirm the details panel names that district and shows
   its selected value. Check the trend and scenario comparison when the
   selected metric has the required data.
3. For a future selection with a baseline, switch to the change-from-baseline
   map mode. Confirm the legend and values switch to change, then return to
   **Absolute value**.
4. Open **Rankings table**. Confirm it uses the same State/UT, metric and
   scenario-period. Check that the ranking order changes when you change the
   sort. Return to **Map view** and confirm the selected district and details
   are still in sync.
5. Collapse and expand the right panel. Confirm the selected district and
   metric remain selected and both views still respond.
6. Open **Case study export (single district, multi-index)**. Generate a report
   for the selected district. Open the downloaded PDF and PDF-plus-CSV ZIP and
   check that the selected district and metric appear in the contents.

## 3. Check block exploration

1. Select **Block** and choose a State/UT before opening the map or rankings.
   Confirm **Single block focus** is available.
2. Select a published block metric. Choose a district and block in the sidebar
   and check the block name, parent district, and value in the details panel.
   Check that **Rankings table** lists block rows for the same metric selection.
3. Check that export controls either produce a readable result for the selected
   block or clearly indicate when an export is unavailable.

## 4. Check portfolios

1. In **Multi-district portfolio**, add one district from the map and another
   with **+ Add** in the rankings. Confirm both appear in the portfolio.
   Test **Add by Location** with a known coordinate in the selected State/UT
   and confirm the resolved unit.
2. Open the comparison. In **Select domains to compare**, choose a domain and
   confirm its individual metrics appear. Use **Advanced metrics** to change
   the selection. Check **Single scenario** and **Compare scenarios** with a
   metric that supports both. Open the CSV download and confirm that it
   contains the selected units and metrics.
3. In **Multi-block portfolio**, add two blocks and confirm the comparison
   lists the selected blocks with their parent districts. Remove one block and
   confirm the comparison updates.

## 5. Record the result

Record the commit, data root, State/UT, geography level, metric,
scenario-period, and the result of each section. Use **PASS**, **FAIL**, or
**BLOCKED**. For a failure, capture the first failing action and the visible
error or first traceback. For a blocked check, identify the missing data or
feature needed to exercise it.
