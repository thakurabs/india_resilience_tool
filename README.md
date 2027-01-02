# India Resilience Tool (IRT)

The India Resilience Tool is a Streamlit dashboard for exploring climate-risk metrics across admin geographies:

- **Admin**: district and block

IRT combines processed climate-model outputs, boundary layers, rankings, trends, and details views into a single exploration workflow. The current dashboard supports admin map/rankings/details flows, while retaining hydrology context and related basin/sub-basin highlighting for district/block units.

![Python](https://img.shields.io/badge/python-3.10+-blue.svg)
![Streamlit](https://img.shields.io/badge/streamlit-1.51.0-red.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)

## Current capabilities

### Core dashboard
- Opens directly into the individual-metric map/rankings/details workflow. Composite scores and their former build machinery are retired.
- A top-level `Read the Docs` view renders the individual-metric Technical Guidance Note.
- Level selector: `District` / `Block`
- Ribbon-driven metric selection:
  - domain
  - metric
  - scenario
  - period
  - statistic
  - map mode
- Top-level taxonomy:
  - a single `Climate Hazards` pillar collects all UI-navigable domains, including the JRC `Riverine Flood` flood-depth domain
  - exposure and groundwater domains (population, rural facilities, built-up, agricultural LULC, groundwater assessment) are retained in the registry so their data-prep pipelines keep resolving, but are hidden from UI pillar navigation
- Retained offline groundwater preparation (excluded from dashboard selection):
  - district-only metrics from the 2024-2025 GEC workbook
  - Stage of Ground Water Extraction
  - Net Annual Ground Water Availability for Future Use
  - Annual Extractable Ground Water Resource
  - Ground Water Extraction for All Uses
  - fixed snapshot semantics: `snapshot`, `2024-2025`
- Population exposure preparation and reference overlay (metric domain hidden from navigation):
  - Total Population on district and block units
  - Population Density on district and block units
  - fixed snapshot semantics: `snapshot`, `2025`
  - optional `Reference overlays` sidebar section in admin district/block views can display a binned `Population exposure (2025)` raster overlay
  - the dashboard runtime reads only exported population overlay PNG/metadata artifacts, not the raw population TIFF
- Rural facilities preparation and reference overlay (metric domain hidden from navigation):
  - Total, agro, education, health, and service rural facility counts on district and block units
  - matching per-100k people rates using the 2025 population denominator masters
  - fixed snapshot semantics: `snapshot`, `2019-2021`
  - optional `Reference overlays` sidebar section in admin district/block views can display category-selectable rural facilities density artifacts
- Built-up area preparation and reference overlay (metric domain hidden from navigation):
  - Built-up Area and Built-up Area Share on district and block units
  - fixed snapshot semantics: `snapshot`, `Current`
  - source raster contract: `IRT_DATA_DIR/built_up_area/Cleaned_India_Built_Surface_WGS84.tif`
  - optional `Reference overlays` sidebar section in admin district/block views can display the display-only built-up area raster overlay
  - the dashboard runtime reads only exported built-up overlay PNG/metadata artifacts, not the raw TIFF
- Agricultural LULC preparation and reference overlay (metric domain hidden from navigation):
  - Agricultural LULC Area and Agricultural LULC Share on district and block units
  - fixed snapshot semantics: `snapshot`, `Current`
  - source raster contract: `IRT_DATA_DIR/lulc/LULC_2_Agri.tif`
  - optional `Reference overlays` sidebar section in admin district/block views can display the display-only agricultural LULC raster overlay
  - the dashboard runtime reads only exported LULC overlay PNG/metadata artifacts, not the raw TIFF
- JRC flood-depth onboarding:
  - state-scoped district and block metrics under `Climate Hazards -> Riverine Flood` for any state whose JRC masters have been built and published
  - RP-100 can be rebuilt from a strict `source_manifest.json` that points to aligned 3-arc-second `RP100_depth.vrt` and `RP100_tile_coverage.vrt` sources; strict mode keeps missing source coverage as no-data while treating covered `-9999`/zero/non-positive depth as dry support
  - selectable dashboard metrics: `RP-100 Flood Depth` and `RP-100 Flood Extent`
  - derived `RP-100 Flood Extent` persisted from the RP-100 depth layer as the share of total polygon area covered by positive depth
  - retained offline builder outputs include RP-10/50/500 depth and `Flood Severity Index (RP-100)`; these metrics are excluded from dashboard selection and routine optimized publication
  - fixed snapshot semantics: `snapshot`, `Current`
  - block depth values use flooded-cell `p95` depth; district depth values use flooded-area-weighted means of child block flooded-cell `p95` depths
  - extent is stored as a `0-1` fraction, displayed as a percent, and uses total-polygon-area semantics at both block and district levels
  - optional `Reference overlays` sidebar section in admin district/block views can display the RP-100 flood-depth raster as a display-only overlay
  - the dashboard runtime reads only exported overlay artifacts, not the raw `RP100_depth.tif`
- The Aqueduct Water Risk Atlas is available as an [offline workflow](docs/aqueduct_onboarding_methodology.md#command-reference)
  for basin/sub-basin and district/block processing. Its metrics are outside dashboard
  selection and the dashboard build (CHG-0881).
- Map view and rankings table for district and block levels
- Fine-grain performance guards:
  - `Admin -> Block` requires a selected state before rendering map or rankings
  - nationwide overview remains available at `District`
- Right-side details panel with:
  - risk or metric summary
  - trend over time (when yearly source files exist)
  - scenario comparison (when the metric supports it)
  - case-study export for admin single-unit flows

### Portfolio support
- Implemented for **district** and **block**

### Hydro context support

The navigable Hydro spatial family (basin/sub-basin map, rankings, details, and portfolio views) has been removed; the dashboard is now **admin-only** (district and block). Hydrology is retained purely as *context* for admin district/block units — a Hydrological Context card, a dominant-basin outline overlay, an optional river overlay, and polygon crosswalk context. The offline basin/sub-basin climate compute pipeline and its `master_metrics_by_basin.csv` / `master_metrics_by_sub_basin.csv` hydro masters have likewise been retired.

- Canonical hydro boundaries (drive the admin basin-outline overlay and crosswalk context):
  - `basins.geojson`
  - `subbasins.geojson`
- Optional river overlay:
  - uses `river_network_display.geojson`
  - available in admin district/block views when a district is selected and the river artifact carries district attribution
  - exposed through the shared `Reference overlays` sidebar section and off by default
- Offline river topology artifacts:
  - `river_reaches.parquet`
  - `river_nodes.parquet`
  - `river_adjacency.parquet`
  - `river_topology_qa.csv`
  - `river_missing_assignments.csv`
  - `river_missing_assignments.geojson`
  - hydro details can use `river_reaches.parquet` for a compact river summary when present

### Crosswalk support
- Canonical crosswalk artifacts:
  - `district_subbasin_crosswalk.csv`
  - `block_subbasin_crosswalk.csv`
  - `district_basin_crosswalk.csv`
  - `block_basin_crosswalk.csv`
- Current dashboard use:
  - district and block details show **Basin context** and **Hydrology context**
  - related-unit highlight overlay on the map
  - hydro admin-context drill-down defaults to districts, with blocks available as an optional drill-down

### Explicitly not implemented yet
- Weighted admin ↔ hydro metric transfer
- River-network crosswalks or topology-aware routing

Long-lived deferred work and shelved follow-ups are tracked in `docs/BACKLOG.md`.

## Standalone early warning pilot

The [consolidated EWS discussion note](early_warning/DISCUSSION_NOTES_20261112.md)
records the three-site demo priority, forecast experiment findings, daily
download estimates and deferred ingestion/retention decisions (CHG-0843).
The demo page (CHG-0844–0849) opens on a Today tab that ranks all 36 active
Re Sustainability units on one current forecast and shows community maps for the
top five; the 2024 replay keeps its three sites. Build steps are in the
[pilot README](early_warning/README.md#dashboard-current-forecast-and-emails).

The separate [rainfall early warning pilot](early_warning/README.md) registers
all six active sites from `IWM_Site_ID.xlsx` (CHG-0832). Its saved historical data
currently cover three sites; the page explicitly marks the remaining forecasts
as unavailable. It runs in its own WSL environment and does not import the IRT
dashboard. The [provider access review](early_warning/PROVIDER_ACCESS.md) records
ECMWF service terms and subset options for rainfall observations and forecasts.
The [qualification results](early_warning/QUALIFICATION_RESULTS.md) record
30 matching NCAR CMORPH point checks, a prepared TIGGE extraction awaiting ECDS
setup, and a separate six-site GFS guidance snapshot (CHG-0833–0835).
Current Forecast reports peak 24-hour rainfall over an explicitly bounded
seven-day display period (CHG-0838). The [combined-alert method review](early_warning/ALERT_METHOD_REVIEW.md)
records 2024 archive checks and proposed probability-based alerts; a combined
alert rule has not been adopted (CHG-0839).
The [executed combined-forecast pilot](early_warning/COMBINED_REPLAY_RESULTS.md)
compares deterministic IFS/GFS, 51-member IFS and coarse 31-member daily GEFS
over 67 common 2024 cycles at the original three sites (CHG-0841). The logistic
combination did not improve on raw ensemble probabilities; its offline report
shows probability accuracy, warning tradeoffs and six held-out cases. This is
an isolated experiment, not a replacement operational rule.

## Ask IRT

The [assistant product scope and architecture](assistant/ARCHITECTURE.md) describes
place assessment, location screening, and future comparison for planning users
(CHG-0817). Its "Direction" section records the rulings of 2026-11-24 that the
current assistant follows.

### Non-negotiable: every proposed Ask IRT change is checked for generalisation

User decision, 2026-12-19. No Ask IRT change is proposed for building until its proposal shows the check
below. A change that fixes only the labelled items that prompted it is not built, whatever its score.

1. **Mechanism.** State in one sentence what the change does. Then say which kind it is:
   - **Code reads a fact.** Examples: a published name or value, a number the user wrote, the plan's own
     structure, the data. Allowed.
   - **Code infers meaning.** Examples: what a word, name or number is *for* (scope, comparison, threshold,
     duration), or what the user intends. Not allowed: understanding wording is the model's job. Move it to
     the model, and have code check the result against facts.
2. **Counter-examples.** Write at least three realistic questions where the change could do the wrong thing.
   Cover:
   - the same surface with a different intent ("hotter than Nagpur", "apart from Pune");
   - paraphrases;
   - second-language or misspelt English;
   - names that are also ordinary words or personal names.

   Say what the change does on each.
3. **Origin and test.** Say which development or evaluation items prompted the change. Say how it will be
   measured on questions it was not built from: the paraphrase or messy-language probes, a few cases written
   by a separate session, or the sealed held-out sets graded by a separate session. A single run of the
   development set is not evidence: waves 2 and 3 move by several items between runs.
4. **Both models.** Use what is known of GPT-OSS 20B (low reasoning) and Qwen 3.8 27B (thinking off). Say
   whether the change fixes behaviour or masks one model's inconsistency.
5. **Verdict.** Build, change, or drop. When the check fails, propose the generalising alternative or nothing.

### Engineering practice and the pre-push gate (CHG-1240..1247)

The rules every Ask IRT change follows, with how each is enforced, are in
[assistant/AGENTIC_ENGINEERING.md](assistant/AGENTIC_ENGINEERING.md) (adopted 2026-12-24 from a review against
published agent-engineering practice; sources in [assistant/ARCHITECTURE.md](assistant/ARCHITECTURE.md#references)).
The evaluation harness is versioned in `tools/diagnostics/ask_irt_eval/` (persona runs, judging, counts, records,
sealed totals, the guardrail replay, the judge check, the phase 0 set and the messy probe; see
[tools/README.md](tools/README.md)). Run outputs stay outside the repository. Persona runs are judged by two local
judges, inkling-2-mini (thinking low) first and then Qwen, with disagreements read by hand; 6.3-Astra stays the judge of
record (judge check: `assistant/evaluations/scores/judge_check_20261224/`, CHG-1247). Showing the judge each turn's
tool calls (`judge --tool-calls`, CHG-1254) was measured and not adopted
(`assistant/evaluations/scores/judge_check_tools_20261224/`). A separate measure check (`judge --measure-check`,
CHG-1268: did each reply use the measure asked about, with IRT's measure list) is used to count wrong measures; it
barely sees left-out measures, which are checked by hand (`assistant/evaluations/scores/measure_check_20261227/`).
Since CHG-1279 persona replies carry the CLI's text chart, the turn records keep the chart's data, and the judge rubric
(v2) counts a chart that disagrees with its reply as a contradicted claim and grades the charts (`chart`);
`judge_check build-charts`/`score-charts` check both judges on planted chart faults before their chart verdicts count.

Install the pre-push gate in every working copy that pushes. It runs when a push touches Ask IRT: the focused tests,
the guardrail replay (329 recorded replies and drafts keep their check verdicts; about three minutes) and ruff.

```bash
cp tools/git_hooks/pre-push .git/hooks/pre-push
# local settings, not committed: candidate interpreters (first that exists is used) and the bundle for the replay
printf '%s\n' /mnt/c/Users/<user>/AppData/Local/miniconda3/envs/irt/python.exe \
    C:/Users/<user>/AppData/Local/miniconda3/envs/irt/python.exe > .git/irt-test-python
printf '%s\n' 'C:\irt_data\processed_optimised' > .git/irt-bundle
```

When a change is meant to alter check verdicts, review `python -m tools.diagnostics.ask_irt_eval.replay check
--fixture tests/fixtures/ask_irt_replay_dev.json --snapshot tests/fixtures/ask_irt_replay_dev_snapshot.json`, then
rerun it with `--update` and commit the snapshot with the reason ([practice note §4](assistant/AGENTIC_ENGINEERING.md#4-evaluation-harness-quick-reference)).

The record of how this was applied, starting with the review of the proposed CHG-1169, is in
[docs/HANDOFF.md](docs/HANDOFF.md) (Ask IRT section) and
[assistant/design_sendback_simplification.md](assistant/design_sendback_simplification.md) §8h.

Ask IRT runs as its own Chainlit chat page (below). The dashboard's **Ask IRT** tab
links to it (CHG-1101); the earlier Streamlit chat was retired. The chat server needs
access to the published `processed_optimised` bundle and a running Ollama instance with
`gpt-oss:20b`. It connects to
`127.0.0.1:11434` by default (not `localhost`, which costs about 2 s per request on Windows) and respects `IRT_ASSISTANT_OLLAMA_URL`.
On start-up the assistant loads the model in the background and asks Ollama to keep it
loaded for 30 minutes after each request (CHG-1066). In the `--agent --chat` CLI it also sends the fixed start of every
request (system prompt and tools) while the user types, so the first question reads it in about 0.5 s instead of 3 s;
scripts leave this off (CHG-1355). The metric catalogue opens no files:
published scenario, period and statistic combinations come from a fixed mapping in
`catalogue.py`, checked against each master when it is first read, and district names come
from the published geometry (CHG-1064, CHG-1065).

Named blocks work as places for profiles, comparisons and changes over time ("the hazard profile of Hingna
block"); a block name used in more than one district gets a clarifying question, and a name that is also a district
(Nagpur) is read as the block only when the question says "block". Block rankings cover one state or one named district ("Which blocks in Nagpur district …"); for blocks of one
district the finding says when the top blocks are closer than the climate models disagree about a single block,
so their order is uncertain.

Answers lead with the finding; a short **Based on** list follows with the measure and why
it was chosen, other measures the reader can ask for, and the selections with their origin
(CHG-1082 phase 1). Code-written text names scenarios and periods in words (for example
"2040-2060 under SSP5-8.5 (very high emissions)") and never shows scenario codes, data column
names or field names; the model's explanation is sent back once if it does, or if it gives a
change in a count as "percentage points". When a question cannot be planned, the reader gets
a plain message and the planner's reasons stay in the trace.

When a message states a goal rather than a question ("we are preparing our district's heat plan"), Ask IRT asks
one short question at a time, at most three, with options it can answer and "just show me something" once it knows
the place, then answers with a restatement of what it understood. A question with more than one plausible reading
is answered on the most likely one, followed by two or three other readings to tap. Declines (event attribution,
policy views, general science, observed weather, advice, overall risk) say what Ask IRT can show instead. Questions
about IRT terms (the scenarios, periods, the 1990-2010 baseline, the median of models) are answered from the
Technical Guidance Note with its sections cited; anything the note does not cover gets an honest "no reviewed
explanation yet" (wave 2, CHG-1144 to CHG-1146).

Wave 3 (CHG-1153) adds places, sites and several hazards. Give sites as a name with latitude and longitude ("Plot A
at 22.958, 72.333"): each is placed in its published block, the answer lists where each fell and says that values are
for the whole block, sites in one block share values, and a point outside every block is refused (never moved to the
nearest one). Two to five places compared with no single hazard named get the hazard fingerprint (ruling R-3): one
column per hazard, the value and unit in every cell and the place's band among Indian blocks or districts in
1990-2010, with no overall ranking and a line on what IRT cannot tell. Block rankings and screens run across a whole
state, with how often each listed block stays on the list model by model. Follow-ups can write the result up as a
site comparison memo, a shortlist note or, for a member of the public, a one-page citizen card.

### District briefings (CHG-1111)

Ask for a briefing about one district ("Make a heat briefing for Nagpur district I can attach to our plan").
Ask IRT writes a self-contained HTML page and a CSV of every value shown into
`outputs/briefings/<date>_<district>_<focus>/` (ignored by git; set `IRT_ASSISTANT_BRIEFING_DIR` to use another
folder); the Chainlit page also offers both as downloads. A named hazard gives a focused briefing (any heat
hazard gives the four heat measures); with no hazard named, Ask IRT suggests the headline hazards and asks first.
The briefing holds only values Ask IRT computes: the hazard profile with 2020-2040 and the range across models,
every block of the district for the focus measures (for all hazards, the three that change most), a trend chart
with model agreement, and a "Not yet included" section while official guidance and observations are missing. Print
it to PDF from the browser. Template: [docs/briefing_templates.md](docs/briefing_templates.md).

### Chainlit chat (CHG-1100)

A separate chat page shows each step live as the assistant works (reading the question,
choosing indicators, checks sent back, computing, writing), clarification options as
buttons, the results table, the model chart and the method notes. Run it from the
repository root in the Windows `irt` environment, where Ollama is reachable:

```bash
python -m chainlit run india_resilience_tool/app/chainlit_app.py
```

Start it through `python -m` so the repository root is on the import path: the package is
not installed in the environment, and a bare `chainlit run` fails with
`ModuleNotFoundError: No module named 'india_resilience_tool'`.

It opens at `http://localhost:8000` (`--port` changes this; `--headless` skips opening a
browser). Settings live in `.chainlit/config.toml` and the welcome text in `chainlit.md`.
Use **New Chat** to clear the conversation.

Chainlit listens only on this computer by default. To let others on the network use it,
add `--host 0.0.0.0` and allow Python through Windows Firewall on private networks; they
then open `http://<this-computer's-IP>:8000`. There is no login, so anyone who can reach
the address can ask questions.

The dashboard's **Ask IRT** tab sends visitors to the same host they used for the
dashboard on port 8000, so someone who opened `http://10.0.0.5:8501` is sent to
`http://10.0.0.5:8000`. Set `IRT_ASK_IRT_PORT` when Chainlit runs on another port, or
`IRT_ASK_IRT_URL` for a different address altogether.

One assistant serves every browser tab and answers one question at a time, so it is a
development interface, not a multi-user service. Feedback buttons and saved history need a Chainlit data layer and are
not set up yet. Chainlit is installed with pip; its tracing dependency needs OpenTelemetry
1.38 (see `environment.yml`).

**Conversation log (CHG-1161, CHG-1172).** Every conversation is logged, whoever asks: `Assistant.ask`
records each turn, so the CLI (`cli`), the tuning scorer (`tuning`) and scripts (`python`) are logged as
well as the Chainlit page (`chainlit`, which records its own turns with button labels). Each CLI run or
scoring run is one session. Held-out runs (`heldout`) log to `ask_irt_log/` next to their detail file,
outside the repository, so the sealed questions never reach `logs/`. Tests switch the log off
(`tests/conftest.py`). Each turn is appended as one JSON line to
`logs/ask_irt/<UTC date>.jsonl` under the working folder (gitignored): the user's words or the button they clicked, the
plan carried in from an earlier turn, every step with its attempt, time, model output and
send-back reasons, and what the user was shown. Prompts are not stored; the line records the
model, reasoning setting and git commit instead. `IRT_ASSISTANT_LOG_DIR` changes the folder and
`IRT_ASSISTANT_LOG=off` turns it off; a failed write only logs a warning. Read it back with:

```bash
python -m tools.diagnostics.ask_irt_log_show --last        # latest turn, step by step
python -m tools.diagnostics.ask_irt_log_show --sessions    # one line per conversation
python -m tools.diagnostics.ask_irt_log_show --session <id prefix> --full
```

The log holds what users type, including site coordinates and organisation names. It is a
development record only: production needs a notice to users, a retention period, restricted
access and probably a database. No IP address is recorded.

To use the CLI:

```bash
python -m india_resilience_tool.assistant.cli "Which five districts in Maharashtra will see the most extreme-heat days by mid-century?"
python -m india_resilience_tool.assistant.cli --chat --think medium
python -m india_resilience_tool.assistant.cli --json --trace "Profile Nagpur"
```

The CLI shows what happens behind the scenes on stderr while it works (CHG-1173): the model's reasoning
and output stream as they are generated (one model call at a time; a call running alongside is shown whole
when the first ends), and each step is printed in full when it finishes: what was checked, why a step was
sent back, the model server's timings and token counts. `--steps names` gives one line a step,
`--no-stream` stops the streaming and `--quiet` shows the answer only. `--think false` now reaches Ollama as
a real false: before CHG-1173 the CLI sent the text `"false"` and Qwen kept thinking (one profile took 96 s;
13.6 s with thinking off). The scorers were not affected.

In a terminal the CLI is drawn in colour with `rich` (CHG-1174; in `environment.yml`, install into an
existing environment with `conda install -n irt -c conda-forge rich`): each finished step gets a mark (✓
passed, ↻ sent back, ✗ gave up), send-back reasons are yellow, timings dim, streamed reasoning dim, and the
answer is drawn as Markdown with a table. Each model call shows how full its context window was, as a
meter (green below 60 %, yellow below 85 %, red above) with tokens read and written; after the answer one
line gives the fullest call and the totals. Every call starts from a fresh prompt (a follow-up carries the
previous plan, not the chat), so the window does not fill up over a conversation. `--color never` or
`NO_COLOR` gives plain text; piped output and `--json` are always plain.

Since CHG-1195/1196 the chat is the main thing on screen, in the IRT logo's colours. `--chat` opens with the
"Ask IRT" picture (white "Ask" beside the logo, drawn in terminal half-blocks above the chat; `--no-splash` skips
it; colour terminals only, needs Pillow). Since CHG-1201 it is not animated. Your turn carries a yellow **You** tag; the answer
sits in a sky-blue **Ask IRT** box in bright text, with its tables and grey "Based on" lines; everything behind
the scenes (steps, timings, context meters, notes) is grey. The model's stream shows on one grey line that is
cleared when the call ends, so a reply is not printed twice; captured or piped stderr keeps the full labelled
stream.

Since CHG-1284 the chat greets you: Ask IRT says what it is (built in-house by FRA), what it can do and what it
does not do, and asks what you would like to do. The greeting is written by code from the reviewed About IRT
records and is not part of the model's history. Type `new` (or `/new`) to start a new conversation without leaving
the CLI: the history, earlier results and allowed numbers are forgotten, the conversation log starts a new session,
and the greeting is shown again. `exit`, `quit` or an empty line end the chat.

Since CHG-1285 the live steps (`--steps full`, the default) show every intermediate step in full: each tool call the
model asked for with its arguments, the whole result each tool sent to the model (indented JSON), and everything the
model wrote at each call, including drafts the checks sent back. Nothing is cut or merged; in a colour terminal the
collapsed stream line is cleared, so each step repeats the model's output. These extras are shown live only; the
trace, the conversation log and the persona records keep their form.

Since CHG-1286, when a place name is not published as written (a nickname such as Vizag, an old name such as
Bombay, a misspelling, or a name several places share), Ask IRT finds what it can and code writes numbered options
under the reply: the published districts and blocks the name may mean (a reviewed list of common city names in
`india_resilience_tool/assistant/place_aliases.py`, then the spelling matches), and a closing line for another
district or block or a latitude and longitude. Ask IRT waits for the choice; replying with the number uses that
place, and the word you wrote ("Vizag") then names it in the reply. A reply may not say a published place is not in
IRT.

Since CHG-1303 a comparison result also says, per compared place, which of the nine headline hazards have no
published value (`headline_gaps`, computed by code), and a place's "no value is published" notes stay in the
history when earlier results are shortened; the prompt says a value missing for one place says nothing about
another. Before this, Qwen extended Visakhapatanam's missing outdoor heat stress to Kolkata ("not published for
either district"). Because Qwen still wrote such sentences with the gaps in view, a reply clause saying a hazard
(outdoor heat stress, sea level, humid heat, river flooding) is missing for "either", "both" or "neither" place is
checked against the published values of the places in play, and the reply is sent back when one of them publishes it.

**Ask IRT in its own terminal profile (CHG-1198, Windows Terminal).** To keep the hologram in the background, add
an "Ask IRT" profile whose background picture is the splash, shown faint, with the chat scrolling over it (nothing
is drawn at start-up in this profile). The installer writes one fragment file and leaves your `settings.json` alone:

```powershell
powershell -ExecutionPolicy Bypass -File tools/runs/install_ask_irt_terminal.ps1 -DryRun   # show, write nothing
powershell -ExecutionPolicy Bypass -File tools/runs/install_ask_irt_terminal.ps1           # install or update
wt -p "Ask IRT"                                                                             # in a new window
powershell -ExecutionPolicy Bypass -File tools/runs/install_ask_irt_terminal.ps1 -Remove   # take it away
```

`-Opacity 0.15` makes the picture fainter. Other terminals have no background pictures; there the picture is printed once
above the chat instead.

**From a phone (CHG-1178).** `tools\runs\ask_irt_cli.ps1 -Phone` answers questions posted to one
private [ntfy](https://ntfy.sh) topic instead of this window (`india_resilience_tool.assistant.ntfy_bridge`). The
machine connects out to ntfy.sh and listens, so nothing is opened to the outside. On the phone, install the
ntfy app, subscribe to the topic printed at start-up (kept in `~/.irt_ask_ntfy_topic`; `--new-topic` makes a new
one) and type a question there; the bridge posts "Working..." and the answer, in numbered parts when longer than
ntfy's 4 KB limit. Replies and follow-ups keep the conversation; `new` starts afresh, `help` lists commands.
Anyone who knows the topic name can read and ask, so treat it like a password; questions and answers pass
through ntfy.sh (check with IT before sensitive use). The free ntfy.sh plan allows about 250 messages a day per
sender, so about 80 questions. `IRT_NTFY_SERVER` and `IRT_NTFY_TOKEN` point it at a self-hosted server. Turns are
logged with the caller `ntfy`. Ollama and the machine must stay on.

From Windows PowerShell, the launcher sets the data folder (default `C:\irt_data\processed_optimised`),
finds the `irt` python and starts a chat with the default model, `qwen3.8:27b` with thinking off (CHG-1183, chosen
2026-12-20 after the wave 3 exit); `-GptOss` switches to `gpt-oss:20b` with low thinking, and any
other arguments go to the CLI:

```powershell
powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1
powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1 -GptOss
powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1 --json --trace "Profile Nagpur"
powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1 --agent --chat
```

**Tool-using agent, N2 phase 0 (CHG-1188, `--agent`).** The direction approved on 2026-12-20
(`assistant/design_n2_tool_agent.md`): the model holds the conversation and calls IRT tools
(`find_places`, `place_profile`, `rank_places`, and since CHG-1214 `compare_places`: 2-10 named districts or blocks (five until CHG-1335)
side by side on 1-4 chosen measures, missing values named, with the models' paired comparison for two places;
since CHG-1215 `change_over_time`: one measure for one district or block across every published period under both
scenarios, with the change from 1990-2010, how many models show an increase, and, for a threshold the user stated,
the per-model crossing years; since CHG-1216 `list_measures`: the measure cards for a hazard family or for
measure ids, so the model can find the measure that fits loose wording; a line under the reply says the descriptions
are draft wording awaiting scientific review; since CHG-1221 `find_places` also places sites the user gave as
latitude and longitude in the published block containing them, and for a town that is not a published unit asks the
user for its district, block or coordinates instead of choosing one; since CHG-1222 `explain_term`: the reviewed About
IRT text and method facts approved on 2026-12-23, each citing IRT's Technical Guidance Note; since CHG-1223 `screen_places`: districts or blocks (in a state or, since CHG-1313, one district) meeting two to
four cutoffs the user stated on different measures, and `rank_places` with `models_agree` for whether the models
agree on which districts change most; each ranking carries a shortlist written by code; since CHG-1224 `write_up`: a board note, memo or citizen card
written by code from the published values, in the formats approved on 2026-12-23, shown below the model's lead-in; since CHG-1225 replies lead with two or
three sentences before any table or list, scenarios are written words first ("intermediate emissions (SSP2-4.5)"),
and the notes fold to one line when the user asks for a short answer; CHG-1226 keeps honest "not a risk score"
caveats and SSP explanations and sends back a reply that answers for another period than the one asked; CHG-1227 keeps the tool definitions
short (the measure list once, in the system prompt), so the fixed prompt takes about 4,500 of the 32,768 tokens;
since CHG-1229 `compare_places` with `with_reference` also gives each place's 1990-2010 value and the change; since
CHG-1230 `rank_places` with `areas` ranks several states or districts together in one ranking ordered by code;
CHG-1231 shows sea level as the rise from its own 1995-2014 average, never against 1990-2010; CHG-1232 adds an
`explain_term` "advice" record with the reviewed decline sentence (no pointers to other plans), and prompt rule 4
forbids weighing the user's options after a decline; CHG-1233 passes a measure's reviewed limit (the drought card's monsoon dry breaks) on
with every tool that uses the measure; CHG-1234 has a write-up say when it uses a level no earlier result used, and
when a district shares its name with one of its blocks; CHG-1329: a state's name is the state also when a place
elsewhere has it (Bihar, a block in Uttar Pradesh), with a line naming that place, and a state of one district
(Chandigarh, Lakshadweep) is that district to every tool; CHG-1235: 406 of the 784 districts share a name with one of
their blocks, so a bare shared name is read as the district with a line saying so on a first question, and is asked
about, with both ids, once the conversation has block results; "X block", "X district" and ids are never asked about; CHG-1236 asks for
a write-up's lead-in sentence without a position, after a live "the memo above" for a note shown below; since CHG-1240 a
write-up's title passes the reply checks or gives way to the standard title; CHG-1241 never shows a reply cut off at
the generation limit and traces a context warning at 95% of the window; CHG-1242 keeps the conversation when a turn
fails (an unexpected tool error goes back to the model; the model client retries once before any output); CHG-1243
logs every turn with the commit, uncommitted-change flag, prompt hash and model digest; CHG-1253 gives no per-model
figures (model range, model counts, paired differences, model agreement) for the three SPI longest-spell measures,
whose published value is the longest spell in each period: a mean of their yearly model values is another quantity,
so rankings use the published value and a reviewed note says why no model range is given; CHG-1257:
when a `find_places` call gives a state and other published places share the name, the result lists them
(`also_named`) and tells the model to ask unless the user's words say which, and a result for a place whose name the
user wrote, but which other places of the same level share, says which one was used, unless the user's words point
only to its state (for a block, its district), the place was offered as one of several in an earlier turn, or the
line was already given; phase 0 P0-03.1 had Aurangabad, Maharashtra answered with no word of Aurangabad, Bihar; CHG-1260: `rank_places`
refuses `models_agree` for a measure without per-model values (the SPI longest-spell measures since CHG-1253), and
`plan_from_spec` applies the planner's rule that per-model tasks need them: the live check of 2026-12-26 found model
shortlist counts still given for those measures beside the note that no model count is given; CHG-1261: a
`rank_places` area may be a published district id, as `find_places` gives them; before, "uttar pradesh|banda" was refused
as not a published state or district, and a block id now gets an error naming its district and state; CHG-1262: `find_places` refuses a state that is not
published, naming the state of a district given in its place ("Banda" is a district in Uttar Pradesh), where it had
searched every state instead; CHG-1263: a write-up's ordering sentence names every place tied at the value shown, and
leaves a district out of it when its own blocks are also listed ("Among the five blocks, ..."), where it had named the
first maximum and ordered the district against its blocks; CHG-1264: `write_up` refuses a place listed twice, and a
one-place board note says how to cover one district and its blocks (a memo with `ranking`, or the district and
its blocks by id); refused before with only the place limit, the model had listed the district twice; CHG-1265
(user, 2026-12-27, an exception to CHG-1211's no-Hindi-script rule for this check): the risk check reads Hindi-script
declines ("न कोई overall risk score", "overall risk score नहीं देता"), so the reviewed not-published sentence in Hindi no
longer ends a first turn in "Sorry"; "risk नहीं बढ़ेगा" and "risk कम नहीं है" remain claims; CHG-1266: the write-up instruction's example lead-in names
the format written ("Here is the memo you asked for."), after a memo was introduced as "the board note you asked
for"; CHG-1327 (review B5, B10, B39 and B41; formats approved by the user on 2026-12-30): `write_up` takes `scenario`
"both" and writes one note with a part for each scenario; when a call gives no scenario although another than IRT's
standard one is in play (the user's words name it, or an earlier result was computed for it alone), it goes back to the
model once a turn, and otherwise the reply says that the standard choice was used; a scenario read from everyday wording
("worst case") is said to be the assistant's reading, and one IRT does not publish ("SSP3-7.0") is named as such; the
direction of a measure, the monsoon limit of the longest dry spell and same-name notes are passed on, the first two
inside the note as well, because it is pasted elsewhere; places the user did not name share one line; `ranking` (before:
`rank_blocks`) lists the places of a board note, or the blocks of a memo's district, in rank order, ordered by code; and
a note written again in the same reply for the same places, measures and period replaces the first when it covers its
scenario; CHG-1267: `change_over_time` gives each period's % change and multiple of the 1990-2010 value for amounts and
counts (days, events, months, mm; not °C or ratios, not where the reference is zero), and the number check takes a %
change only written with "%" and a multiple only followed by a multiplier ("times", "guna"); asked whether heatwave
days double, the model had computed "228" itself and the reply was refused; CHG-1333: `place_profile` and `compare_places`
give the model the same % change and multiple, and a comparison also gives how far each place is below the highest
(`differences`: the difference, and for amounts and counts the multiple; nothing is divided by a value under 0.5); the
tables users see keep their columns, and a reply may name the year that a year and a number of years in the user's words
add up to ("thirty years from 2028": 2058); CHG-1344: a measure published as a ratio (aridity) is shown, ranked and
checked with two decimals, every other measure with one; CHG-1347: `rank_places` orders places by the published value,
each place's model range from its own models, the count of models agreeing with a list only when at least 10 models
cover every place, and with level district `areas` ranks the listed districts themselves; CHG-1269: data results carry
`related_measures` for the model only, from the metric cards' related pairs, other hazard families first, with two
new card links (heavy-rain measures to the river-flood snapshot, days at or above 35 °C to heatwave days): the item 12
measure check found the flood snapshot unmentioned in 4 of 5 PD-11 runs); CHG-1270: the measure cards for the
percentile measures (TX90p, TN90p, WSDI, the heatwave measures, R95p, R99p, R95pTOT and R95p variability) state the
published 1990-2010 reference instead of 1981-2010 and no longer say a move to 1990-2010 is planned (baseline audit
2026-12-10, row 9), and the SPI cards say 1990-2010 like the SPI record and the Technical Guidance Note (user,
2026-12-27: the assistant states 1990-2010 everywhere); two recorded PD-07 replies that quoted "calibrated on
1981-2010" now fail the number check (replay snapshot updated); CHG-1271: `read_guidance` returns one section of the live
Technical Guidance Note as written, with its citation, for how a measure is calculated or why a method was chosen;
the text is a snapshot of the live page (`india_resilience_tool/assistant/technical_guidance_note_live.md`, written by
`tools/docs/snapshot_guidance_note.py`, which adds the live sea-level sections §2.5, §5.6 and A.7 that the repo copy
lacks), and `list_measures` names each measure's sections (`note_sections`, the subsection for drought, humid heat, WBGT and
sea level), and a method record from `explain_term` names the sections to read for more (`more_detail`); the tool-schema budget is 7,500
characters (was 7,000); CHG-1272: `explain_term` also holds a few climate science basics (what climate change is,
its causes, warming so far, the 1.5 °C and 2 °C goals, weather and climate, how likely the scenarios are, India's
warming), each citing its IPCC, Paris Agreement or Ministry of Earth Sciences source; any other general science
question gets the `outside_basics` text instead of an answer from memory (wording approved by the user 2026-12-27);
CHG-1273: what a measure's values mean for people, work or crops comes only from the cards or the measure's note
section (the prompt and the `list_measures` instruction say so; Qwen had explained wet-bulb health limits from memory
and declined questions §5.4.1 answers), and the world-warming record's key is `world_warming` (was `warming_so_far`,
given for "how much has India warmed"); CHG-1274: `read_guidance` adds a fixed note to §4.3, which describes the
web app's ensemble mean: IRT publishes both the mean and the median, and Ask IRT shows the median by default (user,
2026-12-27, keeping the 2026-11-28 ruling); persona run 6 had PD-07 told the medians were means; CHG-1275: the
data tools (`place_profile`, `compare_places`, `change_over_time`, `rank_places`, `screen_places`) take an optional
`statistic` (mean or median) that the model passes only when the user asks; code labels it the user's choice when
their own words name it, otherwise the assistant's reading, and rankings then use the published mean column; the
prompt, the `models` and `standard_choices` records and the §4.3 note say the web dashboard defaults to the mean and
Ask IRT to the median (user, 2026-12-27); CHG-1277 (BL-0046 phase 1, design `assistant/design_charts_cli.md`): with
`--agent`, a `change_over_time` or `compare_places` answer carries one chart picked by code from that tool and drawn
only from its result; the CLI shows it as block bars under the table (`--charts text`, the default) and can save it
with seaborn as a 300-dpi PNG, a PDF or an SVG (`--charts image|both`, `--chart-format`, `--chart-dir`, default
`logs/ask_irt/charts`, `--open-charts`); trend images shade the range across climate models, which the model never
sees and may not quote; CHG-1278 (phase 2): `rank_places` (sorted bars, model min-max whiskers, an asked place at the
ranked level marked), `screen_places` with two cutoffs (an image scatter of every place with the user's cutoffs, and
in text the matching places as bars, furthest past the first cutoff first) and `place_profile` (one small panel per hazard on its own scale; hazards
without a 1990-2010 and future pair listed as not drawn) also carry a chart; CHG-1281 (persona run 8 fixes): a
comparison without the 1990-2010 reference draws one bar per place for the period shown (its paired model differences
are not drawn), and a panel of zeros draws no bars; CHG-1282: a reply with several charted results gets a chart for each
in the order they ran (comparisons of the same measures for more places, and a trend or comparison under a second
scenario, merged into one chart; repeats drawn once), at most three, then a line saying how many were not drawn; image
mode writes one file per chart; CHG-1314: a ranking by how many models agree (`models_agree`) has a table and no chart,
and when an answer cannot be drawn, it is shown without charts, at worst as plain text, and the chat goes on.
Five measures run the other way (a lower value means more hazard: the aridity ratio and four winter-cold measures).
The prompt's measure list marks them, and any result containing one says so under the reply (CHG-1217). Code validates each call, runs the existing computations
and returns the result with its code-written finding and disclosures. The model writes the reply, and code
checks every number in it against the tool results and the user's own words: each number must be the value of
the place and measure its paragraph names, and a number written with a published unit ("10.0 months") must be a
tool value whatever its size (CHG-1193). A reply that fails is sent back once; when no tool returned a result in
that turn, the send-back lets the model call tools for the numbers (CHG-1194). If it fails again, only what failed is
left out and the rest is checked again in full (CHG-1324): a sentence or a list item goes alone, a table or numbered
list goes whole, and a heading goes when nothing under it is left. When the opening goes, which holds the answer, the
code-written findings take its place; when all values of a result go, its finding is added; when more than half of the
words go, only the findings are shown. The reader is told that part of the reply was left out. A reply that begins with
a title or a table is sent back once for that, but never lost over it. The disclosures are always shown under the reply.
At most six tool calls per turn. Without `--agent` the current assistant answers, unchanged.
The agent's context window is 32,768 tokens (CHG-1205). Before each turn, earlier profile and ranking
results in the history keep only their finding, selection and rows (as one text table); their notes and method
text are dropped. When the history is estimated above 75 % of the window, the oldest of them keep only the finding.
No tool result longer than 16,000 characters is sent to the model; the tool answers what to ask for instead (CHG-1313).
A screen of more than 75 places sends the places that meet every cutoff and the closest miss for each cutoff; when more
than 75 meet them, every name by state (by district, for blocks) and values for the 15 furthest past the first cutoff.
The user's table and chart keep every place. Before, a screen of all India sent 784 rows and the model server refused it.
In every screen the places that meet every cutoff come first, furthest past the first cutoff first, so the user's table,
the model's table and the chart start with the same places (CHG-1349, review B36; before, a screen of 75 places or fewer
started in the order of state names).
A place name is used only when it matches a published name (case, spacing and known alternative names aside,
or a name that starts with it, such as "Bengaluru" for Bengaluru Urban). A misspelling is never used by
itself (CHG-1206): the tools return options (names that contain the word, then similar spellings, each with its
district and state) for the model to put to the user. When the place used is not one the user named, for example
a district the model chose for a town, a line under the reply says it is the assistant's reading.
A name given with a state is looked for in that state first, as a district and then as a block, and only then in other
states (CHG-1315): "Krishna" in Telangana is the block there, not Krishna district in Andhra Pradesh, which is listed as
another place of that name. When the name only starts a longer one in that state, the user chooses.
The six-call limit also holds within one reply: calls past it are not run, and the model is told so
(CHG-1208). Once the limit (or the turn's 300 s) is reached, an automatic message asks the model to reply with the
results it has and to say what is missing; text written beside a tool call is not taken as the reply (CHG-1316). The
tool list is sent with every call, also when only a rewrite is wanted: without it the server reads the whole
conversation again. A time period or scenario left out of a tool call is described as left out of the call ("No time
period was chosen for this result"), not as missing from the question; the model can pass the user's own time
words (`time_words`, checked against the user's messages), which the disclosure then names, with a note when they
reach past IRT's latest period (CHG-1209).
A number in code-written text (notes, "Based on" lines, profile sentences) that equals a row value of the same
result counts as that row's value, not as a free number, and free numbers (counts, years, thresholds in notes) pass
only as written, without the rounding tolerance kept for tool values (CHG-1212).
A number written with a unit must belong to a measure published in that unit ("84 days" is not a value in mm),
and a number written next to a period ("43.8 days in 1990-2010", "1990-2010 (reference): 43.8", or a list under a
heading that is only a period) must be a value for that period (CHG-1219, phase 1 C1).
Since CHG-1320 the check no longer refuses these correct numbers (review B6; 68% of 244 recorded refusals held nothing
else). A pasted copy of a write-up is removed before the check, because code shows its own; the model's own words around
it stay, and lines repeated from a write-up of an earlier turn are not checked again. A word used to look a place up, or
the user's name for a site, counts as a name of that place and of the district around a block ("Kochi" for Ernakulam), so
its numbers are tied to it like those of a published name. A published °C cutoff passes in any language ("35 °C ya upar ke
din") when the text names no measure with values or a cutoff in °C. In "3.9 % vs 13.4 %" the second number may be the
other place's value. Numbers the user wrote in words, the cutoffs of a screen that could not run, the tools' own limits
("2-5 places"), running numbers of rows and lists (also a rank with words after it, "4 (tie)", when the first
column is a ranking, CHG-1353), both ends of "3.1 se 3.8 guna", centimetres for a value in millimetres,
the reference years in a profile's notes and sections of the Technical Guidance Note ("§5.1") are read as what they are.
"8.5 °C" passes only when the user wrote 8.5 apart from the scenario's name. Numbers the model calculates or rounds
loosely ("over 260 days") are still refused, and a number written with a decimal no longer passes as a rounded whole
number (97.0 for 96.5). A published period is never read as a value: in "121.2 days in 1990-2010 → 128.8 days" the years are
not days (CHG-1350, review B40). A range whose ends are the lowest and highest value of the places one result listed ("between
22.5 and 44.5 days") and a value shared by listed places written just after their count ("15 blocks tie at 1.7") pass as pairs;
a ranking says how many listed places share a value (CHG-1357).

### How it answers (CHG-1015)

The model interprets every question; code checks and computes. Planning takes two
short model steps (`india_resilience_tool/assistant/planner.py`):

1. **Task.** The model classifies the request: place profile, ranking, place or
   period comparison, threshold crossing, model agreement, screen on several
   conditions, daily calculation, method question, advice, or unsupported. It also
   extracts the places, state and any scenario, period or statistic the user stated.
2. **Metrics.** Code passes the model a shortlist of the plain-language
   [metric cards](india_resilience_tool/assistant/metric_cards.py). The model picks the
   metric(s) and gives a one-line reason, which the answer shows. When readings would
   differ materially, it asks one clarifying question instead.

Code checks each step against the published data and the user's words. A failed check
goes back to the model with its reason, at most twice; code never substitutes its own
metric or task. Cutoffs and thresholds must come from the user: a proposed number the
user did not state is sent back, so the assistant asks for it. A place name that
matches several districts always becomes a question. A chain of clarifying questions keeps every earlier reply (CHG-1175): the model sees the original question, then each question asked and the reply, in order, with the later reply winning where they differ (at most six earlier replies). Before, only the original question and the latest reply were passed on, so an earlier answer such as "top 5" was lost and the same questions came back in a loop. The calculations, coverage, ties,
model spread and the opening finding are written by code. For rankings, comparisons,
crossings and model agreement, the model then explains the result, and numbers it
quotes are checked against the result.

A place profile uses a fixed headline set, one metric per hazard (daytime heat,
night-time heat, humid heat, outdoor heat stress, extreme rainfall, drought, cold,
river flooding, sea level), defined in `catalogue.py`. Humid heat uses the wet-bulb
annual maximum and drought the longest dry spell (user review 2026-11-28, CHG-1039).
The JRC flood layers are present-day snapshots without scenarios. Blocks are ranked
within one named state. A ranking for which the measure step chose several measures ("warm nights and peak
humid heat") gives one ranking per measure, one after another with a table each (CHG-1177); the measures are
never combined into one score. Before, only the first was ranked and the rest were dropped silently.

A value the assistant read from the user's wording (for example SSP5-8.5 for "if emissions keep
rising") is called its interpretation, never a default, even when it equals the default, so the
user can check it (user ruling 2026-11-29, CHG-1067). The task prompt carries today's date and
a field list generated from its JSON schema; a span such as "the next 30 years" maps to the
published period containing its end year. Code reads time values (spans, years, decades) and adds
the user-ruled disclosures: a horizon under ten years shows 2020-2040 with a note that projections
are 20-year averages, a time after 2080 shows 2060-2080 as the latest published period, and a
Paris-targets request is answered with SSP2-4.5 as the closest available scenario. Everyday
scenario, time and statistic wording ("if nothing changes", "coming years", "the typical model")
is read by the model from a ruling table in its prompt and shown as its interpretation (CHG-1079,
CHG-1080). A question about one named hazard in one place is answered as a period comparison with
defaults; a decline or a threshold question caused only by a missing selection is sent back to the
model (CHG-1078). In a follow-up the metric step keeps the previous metric unless the new message
names another hazard (CHG-1081). Profiles add a caveat under the drought row (yearly measures cannot show dry breaks
during the monsoon) and say "not coastal" for sea level inland (CHG-1039).

When the user names no statistic, answers use the ensemble median (CHG-1038); the
two metrics published with a mean only (the JRC flood snapshots) use that value and
say so. Unstated scenario and period
default to SSP2-4.5 and 2040–2060; these, the median and the 1990–2010 comparison are
reviewed defaults (scenario and period approved 2026-12-08), shown to the reader as "IRT's
standard choice". Reference wording ("baseline", "reference period",
"historical", "1990–2010") means the comparison when a later time or scenario is also
named, and the historical runs otherwise; every value the user named is labelled as
theirs in the answer's selection line (CHG-1036). Threshold crossings and daily onsets are dated per model on a centred 20-year average labelled
by its middle year, and reported as the median model year, the 10–90% range and the number of
models that reach the threshold, as IPCC AR6 dates warming levels; no single-year crossing is
reported and crossings after the 2081–2100 window cannot be dated (CHG-1047); relative change
is given for counts (days, events, months) and amounts in mm when the reference is
at least 1; results from fewer than 10 models are marked indicative (CHG-1040).

Questions about what to do about heat-related illness or deaths are declined (D3
option A, CHG-1009). For one named district, the answer attaches its headline hazard
profile and points to the NCDC national action plan and state or district heat action
plans without summarising them. Guidance quoted from curated official documents is
the long-term goal (BL-0039).

**Low reasoning (CHG-1024).** The planner is tuned so `--think low` (the CLI and
Streamlit default) plans as well as `medium`: metric ids are restricted to the shortlisted
cards, method questions state their subject explicitly, both prompts carry ordered
decision rules and worked examples, error messages show the expected field, and a plan
that still fails at low is retried once at medium. On the 46-question tuning set
(`assistant/evaluations/tuning_set.json`, draft labels) low reasoning passed 43 questions,
up from 24, with no needless clarifications, median 10.4 s and 90th percentile 13.7 s;
medium passed 42 with median 16.5 s. These scores are on the questions used for tuning,
so they overstate performance on new questions until the held-out set is scored. Re-score
with `python -m tools.diagnostics.assistant_tuning_score --think low --out <file>`.

**Response statistics (CHG-1023).** Model calls stream, so each answer records the time
to the first token, the time to the first answer token, how long the model reasoned and
how much, Ollama's prompt and generation timings and token counts, and the time spent in
planning, code checks, explanation, data reads and calculations. `--trace` prints the
stages and `--json` includes the full record. To keep a log, set
`IRT_ASSISTANT_STATS_LOG` to a file outside the data bundle; each answer appends one JSON
line. Question text is stored only with `IRT_ASSISTANT_STATS_QUESTIONS=1`. Summarise a
log with `python -m tools.diagnostics.assistant_stats_summary --log <path>`.

### Published metrics and models

Ask IRT uses only the 60 metrics published in the web tool, taken from the vendor
delivery `shared_data_20261029` (CHG-1013). Exposure and context metrics in the
local bundle are excluded. When a metric is added to the tool, add it to
`india_resilience_tool/assistant/permitted_metrics.py`, give it a metric card, and
confirm the list with `python -m tools.optimized.assistant_permitted_metrics`.

Ask IRT leaves CMCC-CM2-SR5 and TaiESM1 out of every metric that needs daily
temperature, following the 2026-10-19 ruling on their defective temperature
files (CHG-1001). The list and the rule are the pipeline's own
(`config/model_policy.py`, CHG-1331), so new pipeline runs leave them out too, and
aridity counts as temperature-dependent. Both local bundles were republished without them on 2026-12-31
(CHG-1333), so the assistant reads the values as published. The vendor's web tool still includes both until
it loads a new delivery, so its values for temperature metrics can differ. With an older bundle the
assistant recomputes period means, medians and model counts from the remaining models.
A whole state is the average of these district values, weighted by area, not the
published state value, which includes both models in older bundles (CHG-1328). When a user asks
for the mean of a temperature measure, a line under the reply gives this reason
(`model_policy.DASHBOARD_MEAN_NOTE`, CHG-1329). Remove it, and the same sentence in
`about.py`, once the web tool has loaded data without the two models (WR-02).
With an older bundle the first question about a metric and state takes a few seconds longer while
the values are recomputed; a first block ranking can take about 45 s.

**Hidden metrics.** Eight published metrics are left out of the dashboard's metric menus
(`MENU_HIDDEN_METRICS` in `config/metrics_registry.py`, CHG-1343). They are still computed and published.

**New heat and rainfall metrics (CHG-1345, CHG-1346).** Six metrics published to both local bundles on 2027-01-01: days at or
above 40 °C, the start of the 40 °C season and how many days earlier it starts than in 1990-2010 (Heat Risk), and the longest
June-September dry spell with annual and June-September rainfall (Drought Risk). The website does not have them until the next
vendor delivery, and Ask IRT does not use them until the website does (`permitted_metrics.py`). The season start is stored as a
day of the year (`DAY_OF_YEAR_UNITS`, 110 = 20 April) and shown as a date in tables, tooltips, the legend and the charts; it has
no change view, because the shift is its own metric. A place where 40 °C is not regular has `exclusion_reason`
`heat_season_not_regular` (`BLANK_UNIT_REASONS`), so the dashboard explains a blank selection instead of reporting an error,
and `build_processed_optimised` gives a state with no value anywhere the same value columns as the other states
(`fill_blank_state_master_columns`). Where the season is regular is judged once on all models together before
the compute tasks start (`build_regular_season_mask`). Rebuild with `compute_indices_multiprocess --metrics <slug>`, then
`build_master_metrics --metrics <slug>`, `build_processed_optimised --metric <slug>` and `build_state_values --metric <slug>`.

**Rebuilding temperature metrics.** `processed/` still holds the two models' files and masters built with
them. `build_processed_optimised` refuses such masters (CHG-1333); rebuild them with
`build_master_metrics`, which leaves the models out, before republishing.

### Daily climate pilot

The optional daily dataset lets Ask IRT calculate custom threshold counts, longest
spells, seasonal totals and means, trends, changes in variability, and the onset of
an annual count for a named pilot district. A dry-spell request without a stated threshold uses the 1 mm dry-day convention of the published Consecutive Dry Days indicator and says so (CHG-1083). Set `IRT_ASSISTANT_DAILY_DIR` to the
published pilot directory before starting Streamlit or the CLI; the runtime also
looks in `daily_series/` inside the optimized bundle. All data locations are resolved once in
`india_resilience_tool/assistant/sources.py` (CHG-1046): the published bundle and the daily
folder, nothing else. `--trace` and `--chat` print which bundle (path and schema version) and
daily folder are in use and whether daily series are installed; Streamlit logs the same
report, and every answer's statistics record it. States come from the published geometry,
so a stray state file is reported and ignored. The pilot covers Nagpur, Pune
and Cuttack. The CHG-0988 bundle has daily Tmax from historical simulations
(1951–2014) and SSP2-4.5 and SSP5-8.5 projections (2015–2100); other variables keep
the original three-model SSP2-4.5 coverage. Ask IRT does not answer from observed
data (CHG-1112, 2026-12-09): the live web tool has none, so observed-record questions are
declined. The observed IMD files were removed from the pilot bundles, and CHG-1007
(observed series) is dropped; the daily reader's observed support is unused. A threshold that no published metric uses, such
as days above 40°C, is calculated on the daily series.
[Build and verification commands](tools/README.md#expand-daily-tmax-chg-0988)

Try “How many days above 40°C do the models project for Pune in 2081–2100 under
SSP5-8.5?” Ask IRT shows annual evidence as a chart; CLI `--json` includes the same
chart data. Thresholds apply to the **district area-average series** for each model
and year.

The [representative question set](assistant/REPRESENTATIVE_QUESTIONS.md) is a
working draft (CHG-0822): 43 questions and two conversation sequences, each
question marked for whether the hazard-only data delivery can answer it, plus a
ten-probe list for documenting how the CRAVIS assistant works. Analytical methods
remain open; the probe list is not an executable CRAVIS campaign and does not
authorize live submissions.

The separate [CRAVIS evaluation harness](assistant/evaluations/cravis/README.md)
can capture user-visible processing disclosures, result panels, SQL, paginated
tables, maps, and exports (CHG-0818). It can also run ten unscored reference
probes, each producing an observation sheet and the page's own API responses
(CHG-0826 to CHG-0831). Local fixtures validate capture; the draft signed-in
live selectors still require verification. It is not assistant runtime code.

The [IRT versus CRAVIS assessment](assistant/evaluations/irt_vs_cravis_assessment.md)
scores both saved IRT rounds on R01–R10 against the same CRAVIS responses
(CHG-0863 and round-2 review CHG-0881) and records code and architecture
recommendations. The [metric-first proposal](assistant/evaluations/irt_vs_cravis_assessment.md#11-metric-first-heat-analysis-and-pipeline-proposal)
recommends using published indicators and reviewed operations for specific planning
questions (CHG-0958). As a first step, district rankings and comparisons validate the
exact scenario, period and statistic against the published columns for the requested
states (CHG-0961). The earlier composite proposal provides the research context for
that decision.

## Quick start

The offline HydroMT–SFINCS coastal inundation pilot has a separate pinned
environment and independently runnable validation, preparation, solver and
post-processing stages. See [coastal pilot instructions](docs/coastal/README.md)
for a synthetic real-solver smoke test, the blocked Paradip SSP5-8.5/2050/median/RP100
template, raster/admin output contracts and the real-pilot validation procedure.
Functional testing does not establish observational validation (CHG-0785).
The [Paradip map/extent study](docs/coastal/paradip-map-pilot.md) records staged
real inputs, the Climate Central reference and the remaining run blockers (CHG-0792).
The [bounded Paradip source qualification](docs/coastal/paradip-source-qualification.md)
records real regional extracts, AR6 adapter checks and remaining provider/reference gaps (CHG-0794).
The [input-reconciliation continuation](docs/coastal/paradip-input-reconciliation.md)
adds a retrieved open terrain alternative and channel/baseline diagnostics; hydrograph access remains unresolved (CHG-0795).
The [hydrograph alternatives assessment](docs/coastal/paradip-hydrograph-alternatives.md)
records an actual GTSM return-level download, tests alternative time-series routes,
and explains why incomplete gauge means do not block all reference-reconciliation work (CHG-0796).
The [CDS retrieval preparation](docs/coastal/paradip-cds-retrieval.md) records
validated October-1999 request combinations, isolated client setup and transfer limits;
authenticated retrieval awaits local CDS configuration (CHG-0797).
The [CDS retrieval results](docs/coastal/paradip-cds-retrieval-results.md) record
verified hourly/ten-minute water levels, a complete candidate event window and
annual mean fields; RP100 qualification and absolute-reference adoption remain outstanding (CHG-0798).
The [real-data sensitivity pilot](docs/coastal/paradip-experiment.md) now builds,
runs and exports ten actual Paradip cases, with COGs, administrative tables and
a qualitative Climate Central comparison (CHG-0799). The finest tested output
remains exploratory: the grid-refinement check failed and datum/channel assumptions
remain flagged. Functional execution does not establish scientific readiness.
The [controlled grid assessment](docs/coastal/paradip-grid-diagnostics.md)
separates changes in land support from flooding on shared land, and tests a
100 m solver grid with the original 200 m input surfaces held fixed (CHG-0800).
The [scientific validation execution record](docs/coastal/paradip-scientific-validation.md)
qualifies historical observation access and documents the remaining gates
(CHG-0801). Scientific validation remains incomplete; tested scoring functions
do not substitute for independent observations or a historical hindcast.
The [consolidated progress report](docs/coastal/progress-report-20261104.md)
summarizes the completed work, measured results and remaining scientific gates
through CHG-0801; a [printable HTML version](docs/coastal/progress-report-20261104.html)
includes the comparison figure (CHG-0802).
The [matched reference experiment](docs/coastal/paradip-reference-cases.md)
adds no-added-SLR RP100, tide-only and RP1 cases on identical baseline geometry
(CHG-0803). No-added-SLR refers to 1995–2014 MSL, not present-day conditions;
scientific validation and the original failed native-grid gate remain open.
The [forcing, terrain and assumed-bed follow-up](docs/coastal/paradip-priority-followup.md)
executes a bounded water-level ladder, a withheld interpolation test, an official
DeltaDTM tile comparison and isolated channel-bed cases (CHG-0804–0806).
All results remain conditional sensitivities; no replacement RP100 is adopted.
The [domain-expansion diagnostic](docs/coastal/paradip-domain-diagnostics.md)
tests 24/32/40 km envelopes under stronger forcing and DeltaDTM terrain while
freezing the original inner surfaces and reporting square (CHG-0807).

**Change of direction (CHG-0811, 6 November 2026).** The national coastal product
will use a published static method (connected flooding with a fixed inland drop
in water level) on DeltaDTM terrain, with two bounding water levels: COAST-RP
RP100 (lower) and an INCOIS-2025-anchored upper estimate, each plus AR6 sea-level
rise. The SFINCS runs above become its calibration benchmark. See the
[national method](docs/coastal/national-bathtub-method.md).
The [Odisha pilot](docs/coastal/national-odisha-pilot.md) runs it for the whole
Odisha coast for 7 scenarios × 2 estimates in about 12 minutes (CHG-0812).
A [Kerala test](docs/coastal/national-kerala-test.md) checks it on the west coast (CHG-0813a).

### Prerequisites
- Python 3.10+
- Conda
- Boundary files and processed climate outputs in `IRT_DATA_DIR`

### Installation

```bash
git clone https://github.com/thakurabs/india_resilience_tool.git
cd india_resilience_tool
conda env create -f environment.yml
conda activate irt
```

`pip` / `venv` installs are not supported for this repo; the geospatial stack is expected to come from `conda-forge`.
Keep Arrow/Parquet packages (`pyarrow`, `pyarrow-core`, `libarrow*`) installed by conda, not pip. Mixing pip `pyarrow` with conda GDAL/Arrow DLLs can break Streamlit components and Parquet reads on Windows.

Recommended post-install smoke check:

```bash
python -c "from pyproj import CRS; print(CRS('EPSG:4326'))"
python -c "import pyarrow as pa; import altair, jsonschema; print('pyarrow', pa.__version__, 'altair', altair.__version__)"
python -c "from climate_indices import compute, indices; print('climate-indices OK')"
```

### Geospatial environment troubleshooting

Use this check for `proj.db` errors, an invalid `EPSG:4326` projection,
or GDAL/PROJ library errors. Activate the affected Conda environment and
inspect the installed packages before changing it.

```bash
conda list --show-channel-urls
python -m pip list --format=columns
python -c "import os; print('PROJ_LIB:', os.getenv('PROJ_LIB')); print('PROJ_DATA:', os.getenv('PROJ_DATA')); import pyproj; from pathlib import Path; data = Path(pyproj.datadir.get_data_dir()); print('pyproj:', pyproj.__version__, pyproj.__file__); print('PROJ:', pyproj.proj_version_str); print('Data directory:', data); print('proj.db present:', (data / 'proj.db').is_file()); print(pyproj.CRS('EPSG:4326'))"
```

1. If `PROJ_LIB` or `PROJ_DATA` is set, find the setting in the shell profile,
   Conda activation scripts, or Windows user/system environment. Clear the
   override and retry the projection check in a fresh shell.
2. Confirm the package sources using the Conda channel records and the
   imported module path. Seeing a package in both listings is insufficient to
   identify its installer. If there is a bundled data directory such as
   `site-packages/pyproj/proj_dir` or `gdal_data`, verify its ownership before
   removing any confirmed leftovers.
3. If diagnostics confirm a pip replacement, remove the confirmed pip
   installation and repair the affected packages from conda-forge. If the
   Conda records show a PROJ version mismatch, repair the related packages
   together from conda-forge. For the `pyproj` stack, the repair command is
   `conda install -c conda-forge --force-reinstall pyproj proj proj-data`.
4. Repeat the diagnostic block. Confirm the expected module path and data
   directory, the presence of `proj.db`, and successful `EPSG:4326` lookup.

Use the diagnosed environment repair for this class of failure. Keep
`environment.yml` pins for project requirements.

### Run the dashboard

```bash
streamlit run main.py
```

Alternative entrypoint:

```bash
streamlit run india_resilience_tool/app/main.py
```

Open: `http://localhost:8501`

Use the [manual dashboard smoke test](docs/manual_smoke_test.md) to verify
district and block exploration, portfolios, and exports after a change.

The map uses standard OpenStreetMap tiles (no API key required), with labels
embedded in the basemap beneath the risk polygons. Loading the basemap requires
internet access and follows the [OpenStreetMap tile usage policy](https://operations.osmfoundation.org/policies/tiles/).

R95p interannual variability builder (Asset Risk (Hydropower Plants)):

```bash
python -m tools.pipeline.build_r95p_interannual_variability --help
```

This offline builder writes `r95p_interannual_variability` masters for admin `district` and `block` units under `IRT_DATA_DIR/processed/r95p_interannual_variability/<state>/`: the per-period coefficient of variation of annual R95p (`r95p_very_wet_precip`), computed for each climate model from its own yearly series and published as the ensemble mean and median (CHG-1041; previously the CV of the ensemble-mean series, which averaging made about four times too small), plus one historical baseline column on the epoch shared by the Rx5day and CDD masters. `prepare_dashboard dashboard-package` runs it after the climate masters.

Composite indices are retired: Thematic and Sector-wise domains list their individual metrics (Sector-wise lists live in `DOMAINS` in `config/metrics_registry.py`), and no composite, proposal-bundle or frozen-ruler code remains (CHG-0775/0779).

Heat Risk v2 spatial-weight cache builder:

```bash
python -m tools.pipeline.build_spatial_weights --help
```

This optional offline builder writes private grid-first area-overlap caches under `IRT_DATA_DIR/processed/_internal/spatial_weights/`. The climate compute pipeline can build missing caches on demand; dashboard runtime does not import `exactextract`. The builder now resolves default sample NetCDF and boundary inputs from the effective `--data-dir`, skips valid existing caches, and requires `--overwrite` before replacing a stale cache.

Heat Risk v2 compute also persists private annual per-cell metric fields under `IRT_DATA_DIR/processed/_internal/heat_risk/grid_metrics/<metric>/<model>/<scenario>/<year>.nc` with JSON sidecars. District/block use grid-first cellwise compute for `tas_annual_mean`, `tasmax_summer_mean`, `tas_summer_mean`, `txge30_hot_days`, and `tasmin_tropical_nights_gt25` in addition to the earlier percentile/heatwave slugs. These files are inspection and cache artifacts only; public dashboard CSV paths, slugs, units, and columns remain unchanged.

Heat Stress offers individual wet-bulb/threshold metrics (`twb_annual_mean`, `twb_summer_mean`, `twb_annual_max`, `twb_days_ge_28`, `twb_days_ge_30`, and `tasmin_tropical_nights_gt28`), plus TN90p, WSDI, four CarbonPlan-aligned shaded WBGT diagnostics and five Route B outdoor WBGT diagnostics. TN90p and WSDI reuse the Heat Risk v2 grid-first percentile path. Heat Stress-only pipeline metrics use grid-first admin district/block computation and private caches under `IRT_DATA_DIR/processed/_internal/heat_stress/grid_metrics/<metric>/<model>/<grid_id>/<scenario>/<year>.nc`; the five published `twb_*` metrics use the separately supplied QDM-corrected outputs described below. WBD and empirical sWBGT remain legacy diagnostics outside the Heat Stress domain. Composite scoring and the former frozen-CDF headline are retired.

Drought Risk v2 uses `climate-indices==2.2.0` SPI on monthly precipitation totals computed from daily `pr` grids, then derives grid-first admin district/block metrics before polygon aggregation. The active Drought bundle still uses the six event-count and max-spell metrics; `spi3_count_months_lt_minus1` is now also grid-first for admin district/block levels and uses explicit `period_mean` / coverage floors in the registry. Private Drought caches live under `IRT_DATA_DIR/processed/_internal/drought_risk/`; the public processed CSV and optimized bundle contracts remain unchanged.

Extreme Rainfall | Flash Flood Risk v2 computes the active six-metric admin bundle on climate grid cells first for district/block outputs, then applies area-weighted polygon aggregation with retained-cell coverage guards. The additional offline `r99p_extreme_wet_precip` slug reuses the same admin grid-first percentile infrastructure with a locked `1990-2010` baseline, `linear` quantile method, and strict `>` exceedance. Private annual grids and percentile-threshold caches live under `IRT_DATA_DIR/processed/_internal/extreme_rainfall/`; the grid-first computation retains public slugs, CSV paths and metric columns. Composite weights were removed with composite scoring.

CHG-0038 does not change `jrc_flood_depth_index_rp100` or `r95p_interannual_variability`; both remain out of scope and on their existing behavior.

Launch behavior:
- the app opens directly into the ribbon/sidebar metric workflow
- Glance and the Back to Glance action are retired

Performance note:
- the dashboard now reads the compact `processed_optimised/` runtime bundle by default
- runtime tables in that bundle are Parquet-only
- the legacy `processed/` tree is kept as a migration/source workspace and is not modified by the optimized-bundle build

Optimized runtime bundle:

```bash
python -m tools.optimized.build_processed_optimised
```

This builds `IRT_DATA_DIR/processed_optimised/` from the existing legacy `IRT_DATA_DIR/processed/` tree and current canonical geometry/context files. The optimized bundle retains:
- yearly time-series
- per-model yearly overlays
- case-study export inputs
- compact ADM1 state polygons at `processed_optimised/geometry/admin/adm1.geojson` for ADM1-first dashboard boot
- simplified runtime geometry shards plus a compact selector index for block dropdowns
- reference overlay context files, including river display artifacts and exposure/hazard overlay PNG/metadata when present

Glance is removed: the view-model builder, Glance exports and the landing (Overview) code were deleted (CHG-0771..0773), the optimized builder has no Glance stage, and `bundle_manifest.json` no longer carries a `glance_view_model` section.

Composites retired from `processed_optimised` (CHG-0755..0758, 2026-10-28): the dashboard
no longer reads composite scores (domains are listed from their member metrics, and the
ranking-table risk class comes from each metric's own percentile). The 15
`metrics/composite_*` trees, `context/glance/` and `colour_scale.json` were moved to
`IRT_DATA_DIR/_archive_composites_glance_20261028/`. The composite, proposal-bundle,
frozen-ruler builders and definitions were subsequently removed from the repo
(CHG-0775/0779/0780). These archived composite outputs are historical artifacts.

The RRCI case study, frozen CDF ruler pilot evidence, and banding explorer were
archived and removed from the checkout (CHG-0882). See the
[recovery record](docs/diagnostics/heat_risk_pilot/ARCHIVED_PROTOTYPES.md#rrci-and-frozen-cdf-ruler-archive-chg-0882).

JRC RP-100 reference overlay artifacts:
- the existing JRC build command also exports `IRT_DATA_DIR/jrc_flood_depth/overlay/rp100_depth_overlay.png`
- metadata is written to `IRT_DATA_DIR/jrc_flood_depth/overlay/rp100_depth_overlay_meta.json`
- the overlay is a visualization reference only; metrics, rankings, legends, and details continue to use the persisted master tables
- dashboard runtime never reads `RP100_depth.tif`

Population exposure reference overlay artifacts:
- the population build command also exports `IRT_DATA_DIR/population/overlay/population_exposure_2025_overlay.png`
- metadata is written to `IRT_DATA_DIR/population/overlay/population_exposure_2025_overlay_meta.json`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/population/overlay/`
- the overlay is a display-only binned people-per-source-cell reference; population metrics, rankings, legends, and details continue to use the persisted master tables
- dashboard runtime never reads `ind_pop_2025_CN_1km_R2025A_UA_v1.tif`

Rural facilities density reference overlay artifacts:
- the rural facilities build command exports five category PNG/metadata pairs under `IRT_DATA_DIR/rural_facilities/overlay/`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/rural_facilities/overlay/`
- the overlay is a display-only density reference in facilities per 1,000 km2; rural facilities metrics, rankings, legends, and details continue to use persisted master tables

Built-up area reference overlay artifacts:
- place the canonical TIFF at `IRT_DATA_DIR/built_up_area/Cleaned_India_Built_Surface_WGS84.tif`, or pass a timestamped Drive download path with `--raster` / `--built-up-raster`
- the built-up build command exports `IRT_DATA_DIR/built_up_area/overlay/built_up_area_current_overlay.png`
- metadata is written to `IRT_DATA_DIR/built_up_area/overlay/built_up_area_current_overlay_meta.json`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/built_up_area/overlay/`
- the overlay is a display-only binned `m2/source cell` reference; built-up metrics, rankings, legends, and details continue to use persisted master tables
- dashboard runtime never reads `Cleaned_India_Built_Surface_WGS84.tif`

Built-up area operator sequence:

```bash
python -m tools.geodata.build_built_up_area_admin_masters --help
python -m tools.runs.prepare_dashboard built-up-area --built-up-raster "<path-to-Cleaned_India_Built_Surface_WGS84.tif>" --plan-only
```

Agricultural LULC reference overlay artifacts:
- place the canonical TIFF at `IRT_DATA_DIR/lulc/LULC_2_Agri.tif`, or pass a source path with `--raster` / `--lulc-raster`
- the LULC build command exports `IRT_DATA_DIR/lulc/overlay/lulc_agri_current_overlay.png`
- metadata is written to `IRT_DATA_DIR/lulc/overlay/lulc_agri_current_overlay_meta.json`
- optimized runtime copies live under `IRT_DATA_DIR/processed_optimised/context/lulc/overlay/`
- the overlay is a display-only binary-class reference; LULC metrics, rankings, legends, and details continue to use persisted master tables
- dashboard runtime never reads `LULC_2_Agri.tif`

Agricultural LULC operator sequence:

```bash
python -m tools.geodata.build_lulc_admin_masters --help
python -m tools.runs.prepare_dashboard lulc --lulc-raster "<path-to-LULC_2_Agri.tif>" --plan-only
```

By default, the builder now parallelizes yearly-model and yearly-ensemble stages using roughly `80%` of available logical CPUs. Use `--workers 1` to force serial execution, or pass an explicit worker count when you want tighter control.

Block yearly model-member recovery:
- climate compute markers use schema version 5; ensemble markers use schema version 4
- yearly-cleanup-policy default keeps legacy behavior: block per-model yearly CSVs are deleted after ensemble generation, while district yearly CSVs are preserved
- yearly-cleanup-policy preserve keeps block per-model yearly CSVs so optimized yearly_models/admin/block can be rebuilt for model-member trend traces
- yearly-cleanup-policy delete_after_ensemble is accepted only with level block
- preserving block yearly CSVs can require substantial disk space; run a one-metric pilot before a full state recovery

Telangana block recovery pilot:
python -m tools.pipeline.compute_indices_multiprocess --state Telangana --level block --overwrite --yearly-cleanup-policy preserve --metrics tas_annual_mean
python -m tools.optimized.build_processed_optimised --state Telangana --level block --overwrite --prune-scope --skip-geometry --skip-context --metric tas_annual_mean

For a full Telangana block recovery, list optimized yearly metrics and pass the emitted flags to compute and optimized rebuild commands:
python -m tools.diagnostics.list_optimized_yearly_metrics --state Telangana --level block --format args
python -m tools.optimized.audit_processed_optimised_parity --state Telangana --level block --require-block-yearly-models --strict --report-path D:/projects/irt_data/processed_optimised/parity_report_telangana_block_yearly_models.json

The optimized builder also supports level-filtered refreshes and state-scoped admin refreshes:

```bash
python -m tools.optimized.build_processed_optimised --overwrite --prune-scope --level block --metric tas_annual_mean
python -m tools.optimized.build_processed_optimised --level district --metric tas_annual_mean
python -m tools.optimized.build_processed_optimised --metric tas_annual_mean --workers 4 --skip-geometry --skip-context --skip-audit
python -m tools.optimized.build_processed_optimised --metric txx_annual_max --level district --state Telangana --overwrite --prune-scope
```

Flag semantics:
- default runs rewrite planned outputs in place and preserve unrelated bundle contents
- `--overwrite` forces rewrite of the selected targets only
- `--overwrite --prune-scope` deletes only the exact selected output files before rewriting; unrelated files in the same directories are preserved
- `--full-rebuild` is the destructive whole-bundle reset
- `--dry-run` prints the resolved write/delete plan without mutating `processed_optimised/`
- `--state <name>` scopes admin district/block work to the resolved legacy state roots while preserving the discovered root names in output paths
- state-scoped runs leave shared-global admin artifacts such as `adm1.geojson`, `admin_block_index.parquet`, `bundle_manifest.json`, and the global `parity_report.json` untouched by default
- `--include-shared-admin-artifacts` opt-in rebuilds shared-global admin artifacts during a scoped run
- state-scoped audit output is written only when `--report-path <path>` is supplied

while dropping duplicate runtime fields such as:
- `std`
- `p05`
- `p95`
- `n_models`
- `values_per_model`

When run in an interactive terminal, the builder now performs an exact pre-scan and shows nested `tqdm` progress bars for:
- total tasks across the full run
- the current active stage

Use `--no-progress` to suppress the progress bars.

The dashboard prefers optimized runtime assets when they are present:
- Parquet masters and yearly facts from `processed_optimised/metrics/...`
- simplified state-scoped geometry from `processed_optimised/geometry/...`
- compact selector metadata from `processed_optimised/context/admin_block_index.parquet`

Optimized geometry outputs also persist `area_m2`, which the summary views reuse instead of recomputing geodesic area weights on every render.

Parity audit:

```bash
python -m tools.optimized.audit_processed_optimised_parity
```

This validates that every dashboard-visible optimized artifact expected from the legacy `processed/` tree is present under `processed_optimised/` and writes `parity_report.json` into the optimized bundle root for unscoped runs.

The parity audit also supports level-filtered checks:

```bash
python -m tools.optimized.audit_processed_optimised_parity --level block --metric tas_annual_mean
python -m tools.optimized.audit_processed_optimised_parity --level district --state Telangana --report-path IRT_DATA_DIR/processed_optimised/parity_report__admin__Telangana.json
```

## Data setup

IRT reads from `DATA_DIR` in `paths.py`, or from `IRT_DATA_DIR` if the environment variable is set.

### Boundary and crosswalk inputs

Place these in `IRT_DATA_DIR`:

- `districts_4326.geojson`
- `blocks_4326.geojson`
- `basins.geojson`
- `subbasins.geojson`
- `district_subbasin_crosswalk.csv` (optional but required for district/sub-basin context/actions)
- `block_subbasin_crosswalk.csv` (optional but required for block/sub-basin context/actions)
- `district_basin_crosswalk.csv` (optional but required for district/basin context/actions)
- `block_basin_crosswalk.csv` (optional but required for block/basin context/actions)
- `river_network.parquet` (optional canonical cleaned river artifact; not yet used by the dashboard runtime)
- `river_network_display.geojson` (optional derived display artifact for inspection)
- `river_network_qa.csv` (optional QA artifact from river cleaning)
- `river_reaches.parquet` (optional topology-ready reach artifact)
- `river_nodes.parquet` (optional topology-ready node artifact)
- `river_adjacency.parquet` (optional topology-ready reach adjacency artifact)
- `river_topology_qa.csv` (optional topology QA artifact)
- `river_missing_assignments.csv` (optional focused diagnostics for unresolved river hydro assignments)
- `river_missing_assignments.geojson` (optional visual-debug layer for unresolved river hydro assignments)
- `population-*/population/ind_pop_2025_CN_1km_R2025A_UA_v1.tif` (optional source raster for population exposure onboarding)
- `population/overlay/population_exposure_2025_overlay.png` (optional display-only population exposure overlay)
- `population/overlay/population_exposure_2025_overlay_meta.json` (optional population overlay metadata)
- `population/population_district_master_qa.csv` (optional QA for district population masters)
- `population/population_block_master_qa.csv` (optional QA for block population masters)
- `population/population_district_vs_blocks_qa.csv` (optional district vs sum(blocks) consistency QA)
- `population/population_national_summary.csv` (optional national raster-vs-admin population summary)
- `CentralReport1773820094787.xlsx` (optional source workbook for groundwater district onboarding)
- `groundwater/groundwater_summary.csv` (optional QA summary for groundwater onboarding)
- `groundwater/groundwater_source_extract.csv` (optional normalized groundwater source extract)
- `groundwater/groundwater_district_crosswalk.csv` (optional groundwater source-to-canonical district mapping)
- `groundwater/groundwater_unmatched_districts.csv` (optional QA for unmatched groundwater districts)
- `groundwater/groundwater_district_alias_template.csv` (optional template for manual groundwater district alias curation)

All boundary GeoJSONs are expected in `EPSG:4326`.

### Processed outputs layout

Legacy processed outputs live under:

```text
IRT_DATA_DIR/
└── processed/
    └── {metric_slug}/
```

#### Legacy admin layout

```text
processed/{metric_slug}/{state}/
├── master_metrics_by_district.csv
├── master_metrics_by_block.csv
├── state_model_averages_district.csv
├── state_ensemble_stats_district.csv
├── state_yearly_model_averages_district.csv
├── state_yearly_ensemble_stats_district.csv
├── state_model_averages_block.csv
├── state_ensemble_stats_block.csv
├── state_yearly_model_averages_block.csv
├── state_yearly_ensemble_stats_block.csv
├── districts/
└── blocks/
```

#### Legacy hydro climate layout (retired)

The basin/sub-basin climate compute pipeline is retired. The offline Aqueduct Water Risk Atlas workflow still writes scenario-period basin and sub-basin masters under `processed/{metric_slug}/hydro/`. The historical climate layout also held yearly series:

```text
processed/{metric_slug}/hydro/
├── master_metrics_by_basin.csv
├── master_metrics_by_sub_basin.csv
├── basins/
│   ├── {basin}/{model}/{scenario}/{basin}_yearly.csv
│   └── ensembles/{basin}/{scenario}/{basin}_yearly_ensemble.csv
└── sub_basins/
    ├── {basin}/{sub_basin}/{model}/{scenario}/{sub_basin}_yearly.csv
    └── ensembles/{basin}/{sub_basin}/{scenario}/{sub_basin}_yearly_ensemble.csv
```

Population exposure metrics currently support direct admin masters under:

```text
processed/population_total/{state}/master_metrics_by_district.csv
processed/population_total/{state}/master_metrics_by_block.csv
processed/population_density/{state}/master_metrics_by_district.csv
processed/population_density/{state}/master_metrics_by_block.csv
```

Groundwater status metrics currently support direct district masters under:

```text
processed/gw_stage_extraction_pct/{state}/master_metrics_by_district.csv
processed/gw_future_availability_ham/{state}/master_metrics_by_district.csv
processed/gw_extractable_resource_ham/{state}/master_metrics_by_district.csv
processed/gw_total_extraction_ham/{state}/master_metrics_by_district.csv
```

Water Risk (per-capita water scarcity) is a district-only thematic snapshot bundle.
It is retired from the dashboard (CHG-0763..0766); the builder below still works but
its outputs are not offered in the UI.
The retained runner plans district source masters, an optimized refresh, state
values and a parity audit; it has no composite stage. Its excluded metrics remain
outside routine dashboard publication. Preview its current plan before running:

```bash
python -m tools.runs.prepare_dashboard water-availability --state Telangana --overwrite --plan-only
```

Masters land under:

```text
processed/water_scarcity_percapita/{state}/master_metrics_by_district.csv
processed/water_scarcity_percapita_2050/{state}/master_metrics_by_district.csv
processed/water_scarcity_deterioration_2050/{state}/master_metrics_by_district.csv
```

Sea Level Rise (`relative_sea_level_change_mm`) is IPCC AR6 relative sea-level change
(medium confidence, q50, mm relative to 1995-2014) for coastal districts and blocks under
SSP2-4.5 and SSP5-8.5. It was processed outside this repo and published directly as
optimized masters; there is no `processed/` source and no in-repo rebuild:

```text
processed_optimised/metrics/relative_sea_level_change_mm/masters/admin/{district,block}/state={STATE}.parquet
```

Period labels carry single AR6 years (2020-2040 = 2030, 2040-2060 = 2050, 2060-2080 = 2070).
Inland units are blank. `mean`/`median` are spatial summaries over coastline sample points,
not ensemble statistics. A `build_processed_optimised --full-rebuild` deletes this tree and
cannot recreate it; keep a copy of the supplied files before any full rebuild.

## Common commands

The canonical operational runner is now:

```bash
python -m tools.runs.prepare_dashboard --help
```

For a single command reference, see [`docs/command_catalog.md`](docs/command_catalog.md).

The Technical Guidance Note is also a standalone, offline HTML document: open
`india_resilience_tool/app/assets/read_the_docs.html` directly in a browser;
Streamlit is not required. It includes navigation, search, mathematics, and expandable figures with visible numbered captions. On mobile, open **Contents and search** to navigate; the panel closes after selecting a link. **Back** returns to the previous section and reading position, including a previous search view.

Regenerate the committed Technical Guidance Note HTML after editing
`docs/technical_guidance_note.md` or its approved figures:

```bash
python -m tools.docs.build_technical_note_html
```

For prose edits, follow the agreed checklist and scientific safeguards in
[`humanizer.md`](humanizer.md). Its completion record tracks editorial passes.

The note summarises published evaluations over India. The earlier exploratory Telangana plots and notebooks remain in the repository, but their figures are no longer included in the HTML. To rebuild those archived figure presentations, first validate the source images, then write the SVGs. This preserves the original plotted results and does not rerun climate-data analysis:

```bash
python -m tools.docs.build_validation_presentations --dry-run
python -m tools.docs.build_validation_presentations
```

### Prepare climate hazards for the dashboard

```bash
python -m tools.runs.prepare_dashboard climate-hazards
```

Default behavior:
- `--level all` is implied
- resolves the live climate metric set per requested level
- computes only missing runnable climate outputs by default using validated completion markers
- builds only missing admin (district/block) masters
- refreshes only the requested `processed_optimised` levels and metrics
- reruns readiness verification after execution and returns non-zero if the requested bundle is still incomplete
- preserves current outputs unless `--overwrite` is supplied

> **Warning — wet-bulb (`twb_*`) metrics.** Since 27 October 2026 the five published `twb_*`
> metrics in `processed_optimised` are bias-corrected, but `processed/twb_*` still holds the
> uncorrected values. Any run that rebuilds `twb_*` in `processed_optimised` from `processed`
> silently puts the uncorrected values back. Until the correction is part of the pipeline, pass an
> explicit `--metrics` list without `twb_*`. See
> [Wet-bulb metrics: QDM-corrected, published outside the pipeline](#wet-bulb-twb-metrics-qdm-corrected-published-outside-the-pipeline).

The supported `--level` values are `all` (implied), `admin`, `district`, and `block`.

Block-only:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --level block
```

One metric:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --metrics tas_annual_mean
```

One metric, one model, one scenario:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --metrics r95ptot_contribution_pct --models CanESM5 --scenarios historical
```

Plan-only:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --level district --plan-only
```

Audit-only:

```bash
python -m tools.runs.prepare_dashboard climate-hazards --level district --audit-only
```

### Prepare the dashboard package with the canonical runner

The older single-process climate compute CLI and two standalone profilers are
retired (CHG-0231). Use the canonical runner below or
`python -m tools.pipeline.compute_indices_multiprocess`; see
[restoration details](docs/ARCHIVED_TOOLS.md).

```bash
python -m tools.runs.prepare_dashboard dashboard-package
```

The runner contains climate-hazard, exposure and groundwater preparation flows, optional JRC flood-depth preparation,
and optimized refresh/audit stages. Inspect `--plan-only` for the actual scope of a run. Run the
[offline Atlas commands](docs/aqueduct_onboarding_methodology.md#command-reference) separately for Aqueduct Water Risk.
When block-level products are part of the run, the runner now refreshes the canonical
`IRT_DATA_DIR/blocks_4326.geojson` first.

Preview first:

```bash
python -m tools.runs.prepare_dashboard dashboard-package --plan-only
```

Optional JRC flood-depth prep:

```bash
python -m tools.runs.prepare_dashboard jrc-flood-depth --source-manifest D:/projects/irt_data/jrc_raw_new/source_manifest.json --rp100-only --overwrite
python -m tools.runs.prepare_dashboard dashboard-package --include-jrc-flood-depth --jrc-source-manifest D:/projects/irt_data/jrc_raw_new/source_manifest.json --jrc-rp100-only --overwrite
```

For JRC flood-depth prep, runner `--overwrite` refreshes the selected state's JRC masters and QA outputs but does not wipe unrelated
`processed_optimised` metric artifacts.

For the full dashboard-ready Riverine Flood bundle for one state, publishing district and block RP-100 depth and extent:

```powershell
powershell -ExecutionPolicy Bypass -File tools/runs/refresh_dashboard_riverine_flood_bundle.ps1 -State Maharashtra
```

### Build population exposure masters

```bash
python -m tools.runs.prepare_dashboard population-exposure --overwrite
python -m tools.geodata.build_population_admin_masters --overwrite

# Age structure (65+ / under-5) district and block masters
python -m tools.geodata.build_worldpop_agesex_admin_masters --overwrite

# Cropland extent from LGRIP30 (irrigated/rainfed split is built but not published)
python -m tools.geodata.build_lgrip_admin_masters --overwrite

# Inland surface water from JRC GSW (marine water removed by a connectivity mask)
python -m tools.geodata.build_gsw_admin_masters --overwrite
```

This aggregates the 2025 1 km population raster onto canonical district and block polygons and writes:
- `processed/population_total/{state}/master_metrics_by_district.csv`
- `processed/population_total/{state}/master_metrics_by_block.csv`
- `processed/population_density/{state}/master_metrics_by_district.csv`
- `processed/population_density/{state}/master_metrics_by_block.csv`
- `population/overlay/population_exposure_2025_overlay.png`
- `population/overlay/population_exposure_2025_overlay_meta.json`

The overlay is a display-only India raster reference using binned people-per-source-cell colors. Runtime maps use the exported PNG/metadata pair, including the optimized copies under `processed_optimised/context/population/overlay/`, and never read the raw TIFF.

### Build rural facilities exposure masters

```bash
python -m tools.runs.prepare_dashboard rural-facilities --overwrite
python -m tools.runs.prepare_dashboard dashboard-package --include-rural-facilities --overwrite
```

Optional inputs:
- `--rural-facilities-source-dir /path/to/Ruralfacilties_4files`
- `--rural-facilities-qa-dir /path/to/qa`
- `--rural-facilities-overlay-dir /path/to/overlay`

Outputs include `processed/rural_facilities_*/*/master_metrics_by_{district,block}.{csv,parquet}` plus `rural_facilities/overlay/rural_facilities_density_<category>_overlay.{png,json}` for `total`, `agro`, `education`, `health`, and `service`.

### Build groundwater district masters

```bash
python -m tools.runs.prepare_dashboard groundwater --overwrite
python -m tools.geodata.build_groundwater_district_masters --overwrite
```

This parses the 2024-2025 GEC workbook, resolves source districts onto the canonical
district GeoJSON through an explicit alias workflow, and writes:
- `processed/gw_stage_extraction_pct/{state}/master_metrics_by_district.csv`
- `processed/gw_future_availability_ham/{state}/master_metrics_by_district.csv`
- `processed/gw_extractable_resource_ham/{state}/master_metrics_by_district.csv`
- `processed/gw_total_extraction_ham/{state}/master_metrics_by_district.csv`

### Build JRC flood-depth masters for one state

Bootstrap the official JRC RP-100 source files into an empty raw-data folder
before preparing the strict manifest. This manual PowerShell command downloads
the official root metadata, `tile_extents.geojson`, and every non-reclass
`RP100_depth.tif` tile from the official JRC flood-hazard directory. The
download remains a manual operator step; the source finalizer below validates
the downloaded files and writes the strict manifest/VRT contract.

```powershell
$Out="D:\projects\irt_data\jrc_raw_new"; $Base="https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/CEMS-GLOFAS/flood_hazard"; New-Item -ItemType Directory -Force "$Out\RP100" | Out-Null; curl.exe -L --fail -o "$Out\README.txt" "$Base/README.txt"; curl.exe -L --fail -o "$Out\CHANGELOG.txt" "$Base/CHANGELOG.txt"; curl.exe -L --fail -o "$Out\tile_extents.geojson" "$Base/tile_extents.geojson"; $page=(Invoke-WebRequest -UseBasicParsing "$Base/RP100/").Content; $files=[regex]::Matches($page,'href="([^"]+_RP100_depth\.tif)"') | ForEach-Object {$_.Groups[1].Value} | Where-Object {$_ -notmatch '_reclass'} | Sort-Object -Unique; foreach ($f in $files) { curl.exe -L --fail --continue-at - -o "$Out\RP100\$f" "$Base/RP100/$f" }
```

Prepare a planned strict RP-100 source inventory/manifest scaffold without downloading rasters:

```bash
python -m tools.data_acquisition.prepare_jrc_rp100_source --boundary-path /path/to/districts_4326.geojson --tile-extents-path /path/to/tile_extents.geojson --output-dir /path/to/jrc_rp100_v2_1_2 --dry-run
```

After the official `RP100/*.tif` files have been downloaded into the same source folder,
finalize the strict source. This validates filename coverage against `source_inventory.json`,
checks each selected raster's CRS, 3-arc-second resolution, `-9999` nodata, bounds, and full
blockwise readability, then writes `RP100_depth.vrt`, `RP100_tile_coverage.vrt`, and a validated
`source_manifest.json`:

```bash
python -m tools.data_acquisition.prepare_jrc_rp100_source --output-dir /path/to/jrc_rp100_v2_1_2 --finalize --overwrite
```

```bash
python -m tools.runs.prepare_dashboard jrc-flood-depth --state Telangana --source-manifest /path/to/jrc_rp100_v2_1_2/source_manifest.json --rp100-only --overwrite
python -m tools.geodata.build_jrc_flood_depth_admin_masters --state Telangana --source-manifest /path/to/jrc_rp100_v2_1_2/source_manifest.json --rp100-only --overwrite
```

This builds district and block snapshot masters for the selected state. For example, `--state Telangana` writes:
- `processed/jrc_flood_depth_index_rp100/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_index_rp100/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_extent_rp100/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_extent_rp100/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp10/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp10/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp50/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp50/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp100/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp100/Telangana/master_metrics_by_block.csv`
- `processed/jrc_flood_depth_rp500/Telangana/master_metrics_by_district.csv`
- `processed/jrc_flood_depth_rp500/Telangana/master_metrics_by_block.csv`

JRC coverage is interpreted from raster extent overlap for this dataset family: positive values contribute flood depth,
and zero values inside raster extent are treated as dry cells.
The same workflow also writes the derived `jrc_flood_depth_index_rp100` severity-class masters and
`jrc_flood_extent_rp100` extent masters. Flood extent is stored as a fraction, displayed as a percent,
and uses total-polygon-area semantics, with raster-supported area retained in QA outputs. The RP-100 severity
index now combines RP-100 depth and RP-100 extent through the fixed 5x5 severity matrix, and the `run_summary.csv`
records that provenance with a `derived_severity_matrix` row. Rebuild the JRC masters and optimized outputs after
pulling this change because older persisted `jrc_flood_depth_index_rp100` outputs are methodologically incompatible.

### Refresh the full Riverine Flood bundle for one state

```powershell
powershell -ExecutionPolicy Bypass -File tools/runs/refresh_dashboard_riverine_flood_bundle.ps1 -State Maharashtra
```

This script runs the full admin Riverine Flood workflow for the selected state:
1. `prepare_dashboard jrc-flood-depth` to build state-scoped JRC masters
2. `build_processed_optimised` scoped to the selected state and the Riverine Flood metrics (`jrc_flood_extent_rp100`, `jrc_flood_depth_rp100`)
3. `audit_processed_optimised_parity` scoped to the selected state and the same metrics

Use `-PlanOnly` to print the exact commands without running them.

### Rebuild the canonical block boundaries

```bash
python -m tools.geodata.build_blocks_geojson --overwrite
```

This refreshes `IRT_DATA_DIR/blocks_4326.geojson` from the source block shapefile,
repairs canonical block identity columns, and emits QA CSVs for suspicious labels.

### Hydro boundary preparation

```bash
python -m tools.subbasin_shp_explore --help
```

This utility inspects the canonical `waterbasin_goi.shp`, can repair invalid hydro geometries, and exports:
- `basins.geojson`
- `subbasins.geojson`

### Build the district ↔ sub-basin crosswalk

```bash
python -m tools.geodata.build_district_subbasin_crosswalk --overwrite
```

### Build the remaining polygon crosswalks

```bash
python -m tools.geodata.build_block_subbasin_crosswalk --overwrite
python -m tools.geodata.build_district_basin_crosswalk --overwrite
python -m tools.geodata.build_block_basin_crosswalk --overwrite
```

### Clean the Survey of India river network

```bash
python -m tools.geodata.clean_river_network --src /path/to/river_network_goi.shp --overwrite
```

This creates the first canonical river artifacts under `IRT_DATA_DIR`:
- `river_network.parquet`
- `river_network_display.geojson`
- `river_network_qa.csv`

The former `build_river_basin_reconciliation` and `build_river_subbasin_diagnostics` builders drove the retired navigable hydro (basin/sub-basin) river overlay and have been removed along with it; their `river_basin_name_reconciliation.csv` / `river_subbasin_diagnostics.csv` outputs are no longer built or consumed.

### Build river topology and missing-assignment diagnostics

```bash
python -m tools.geodata.build_river_topology --overwrite
```

This writes:
- `river_reaches.parquet`
- `river_nodes.parquet`
- `river_adjacency.parquet`
- `river_topology_qa.csv`
- `river_missing_assignments.csv`
- `river_missing_assignments.geojson`

The admin district/block river overlay is driven directly by the district-sliced river display artifact. Topology-ready river artifacts are supported offline, but upstream/downstream routing and river-based metric computation are still deferred.

## Usage notes

### Admin-only spatial family
- The dashboard operates on governance/action units only: **district** and **block**
- Watershed/process units (basin, sub-basin) are no longer navigable; hydrology is surfaced only as context on admin units

### Current crosswalk behavior
When the polygon crosswalk CSVs are present:
- district and block details expose related basins and sub-basins as **context**
- you can highlight related basin/sub-basin units on the admin map as a reference overlay

### Current limitations
- Crosswalks are **read-optimized and explanatory**, not analytical transfer engines
- Basin/sub-basin metrics are no longer computed or served by the tool

## Development

### Diagnostic outputs and retention

For new diagnostics, keep temporary run outputs under `scratch/<study>/<run>/`
and local shareable reports under `exports/<study>/<run>/`. Retain reviewed
findings and the evidence needed for scientific validation with provenance in
their documented study directories. See the [output and retention policy](tools/README.md#diagnostic-outputs-and-retention-chg-0879)
for locations, promotion and cleanup review. Existing tracked evidence, fixtures
and runtime assets keep their current contracts.

### Tests

Start with a focused test file for the changed feature. This command runs the
configuration tests.

```bash
python -m pytest -q tests/test_config.py
```

For Ask IRT, run its focused tests (about a minute; the pre-push gate runs them, CHG-1245). The guardrail replay
inside them runs only with the bundle and `IRT_GUARDRAIL_REPLAY=1` (about three more minutes).

```bash
python -m pytest -q tests/test_assistant_*.py tests/test_daily*.py tests/test_ask_irt_eval.py
```

Run the full suite when the scope calls for it. Allow time for the full run.

```bash
python -m pytest -q
```

For suite coverage when the coverage plugin is installed, use
`python -m pytest --cov=india_resilience_tool`.

### Formatting and checks

```bash
black india_resilience_tool/
ruff check india_resilience_tool/
mypy india_resilience_tool/
```

### Adding a metric
1. Add the metric to `india_resilience_tool/config/metrics_registry.py`
2. Place the slug in the appropriate domain(s) and pillar
3. Ensure processed artifacts exist for the metric
4. Rebuild or refresh masters as needed

For a detailed repo map and module responsibilities, see [MANIFEST.md](MANIFEST.md).

## License

MIT License — see [LICENSE](LICENSE) for details.

## Contact

**Author:** Abu Bakar Siddiqui Thakur  
**Email:** absthakur@resilience.org.in

WBGT dashboard availability (CHG-0705): among the WBGT diagnostics, the four empirical outdoor sWBGT metrics are excluded from dashboard metric selection, comparison, portfolio, and export options. CarbonPlan-aligned shaded WBGT and Route B outdoor WBGT remain available as diagnostics. Offline registry definitions and data are retained. Heat Stress uses individual metrics; composite scoring is retired.

### Wet-bulb (twb) metrics: QDM-corrected, published outside the pipeline

On 27 October 2026 the five wet-bulb metrics (`twb_annual_max`, `twb_annual_mean`,
`twb_days_ge_28`, `twb_days_ge_30`, `twb_summer_mean`) in `processed_optimised` were replaced
with values bias-corrected against ERA5 (QDM, release `qdm_v1`, 19 models). They were computed
and staged from the `release/qdm_v1` branch and copied into `processed_optimised` by hand. The
routine pipeline on this branch cannot yet produce them.

**What is not corrected.** `IRT_DATA_DIR/processed/twb_*` still holds the uncorrected values. Any
command that rebuilds `twb_*` in `processed_optimised` from `processed` puts the uncorrected values
back without an error. Avoid these commands until the correction is part of the pipeline:

- `python -m tools.optimized.build_processed_optimised` without `--metric`, or with any `twb_*` slug;
- `build_processed_optimised --full-rebuild`;
- `python -m tools.runs.prepare_dashboard climate-hazards` or `dashboard-package` without an
  explicit `--metrics` list that leaves out `twb_*`;
- recomputing `twb_*` in `processed` (`compute_indices_multiprocess`, `build_master_metrics`) and
  then republishing it, because the routine compute reads the uncorrected NEX inputs.

Rebuilding other metrics is safe when the run names them explicitly with `--metric`/`--metrics`.

**Rollback and recovery.** The uncorrected `processed_optimised/metrics/twb_*` directories and the
previous `bundle_manifest.json` are kept in `IRT_DATA_DIR/_backup_twb_pre_qdm_20261027/`. While
staging is kept, the corrected directories can be copied back from
`C:/irt_qdm_s1/processed_optimised/metrics/twb_*`. After copying either way, run
`python -m tools.optimized.build_processed_optimised --manifest-only`.

Closing this gap so one set of commands refreshes everything correctly is backlog item BL-0031
in [docs/BACKLOG.md](docs/BACKLOG.md).

### Shade WBGT: CarbonPlan-aligned method

The CarbonPlan-aligned shade WBGT release was published on 11 October 2026,
replacing the original method based on daily-mean temperature and humidity. It reads CarbonPlan shade WBGT
(`tas`, `tasmax`, `huss`, elevation pressure; per-cell QDM against UHE-Daily, 1985–2014)
straight from the signed Route B QDM cache for the same 18 models (16 since CHG-1333 removed CMCC-CM2-SR5 and TaiESM1), keeping the four slugs and
value columns. Counts are area-weighted cell exceedance days, so values can be fractional.
Units whose area coverage falls below the 0.95 gate show no value, with the reason given.
The unpublished `shade-peak-v1` stage is superseded and kept as evidence.

The dashboard shows shade data only with a verified identity: CarbonPlan-signed, or legacy files
whose exact hashes are recorded in the bundle's identity sidecar. Unknown or mixed files are not
shown. The metric description follows whichever method is actually deployed. Until the release's
rollback window closes, routine optimised builds and routine `build_state_values` runs skip the
four shade slugs. The holdout gate flagged worsened ≥32 °C counts in some states; the owner ruled
to proceed, and the regressions are disclosed. Status, evidence and the ordered operator commands
(staging, gates, cutover, rollback) are in
[docs/diagnostics/wbgt_shade_carbonplan_release/RUNBOOK.md](docs/diagnostics/wbgt_shade_carbonplan_release/RUNBOOK.md).

Outdoor WBGT Route B is an approved **diagnostic programme**, using CarbonPlan's
shade/QDM/sun method. Grid-first ACCESS-CM2 results power the working pilot;
regional-first results remain diagnostic comparisons. UHE-Daily is a provisional
reference; calibration remains 1985–2014 and
IRT reporting remains 1990–2010. The UHE-Daily reference has no values over the sea, so with the
95% land-coverage rule 31 coastal districts and 138 blocks have no shaded or outdoor WBGT values
(the dashboard tooltip gives the reason; a coverage fix is planned). Preview reference acquisition without network
access or writes with `python -m tools.data_acquisition.uhe_daily --sample --dry-run`.
See [the programme and ordered acquisition/QC steps](docs/wbgt_outdoor_route_b.md).
The local completion coordinator (`python -m tools.diagnostics.wbgt_route_b_finish`,
plan by default) waits for complete inputs, verifies them, runs bounded pilot
compute and produces diagnostic comparisons; it does not download or publish.
The full 1985–2014 UHE reference is acquired and integrity-verified. A solar
input-precision fix (CHG-0651) retains the radiation conservation gate; see the
programme for the audited recovery of completed QDM calculations.
The working pilot now uses **ACCESS-CM2 grid-first results**; further CMCC
calculations were stopped by user choice (CHG-0654). Open
[`working_pilot/index.html`](docs/diagnostics/wbgt_outdoor_route_b_pilot/working_pilot/index.html)
in a browser to explore district/block annual values and download CSVs. It works
offline. Rebuild from verified completed evidence with
`python -m tools.diagnostics.wbgt_route_b_pilot --build`; no climate recomputation.
The viewer, its `pilot_yearly.csv` and the `ACCESS-CM2/yearly_metrics.csv` it is
built from are **local-only** (git-ignored for size); a fresh clone carries the
builder, the committed evidence JSONs and their hashes, but not the artifacts.
The pilot did not change production outdoor methods. Composite scoring was subsequently retired (CHG-0775/0779).

CarbonPlan's shade-WBGT method has a held-out validation against UHE-Daily: train 1985–1999, test 2000–2014, in Kerala, Rajasthan and Himachal Pradesh. It reproduces CarbonPlan's published series. It improves the seasonal cycle and ≥28/30 °C counts, but worsens Rajasthan ≥32 °C; its verdict is *proceed conditionally* to a national SPEC. See [the validation report](docs/diagnostics/wbgt_shade_carbonplan_validation/README.md). The current method and interpretation are documented in §5.4 of [the Technical Guidance Note](docs/technical_guidance_note.md).
