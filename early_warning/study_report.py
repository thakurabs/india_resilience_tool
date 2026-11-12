"""Render an offline, auditable comparison report for the rainfall replay study."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd


def render_report(directory: Path) -> Path:
    """Write a self-contained result viewer without touching the demo dashboard."""
    coverage = json.loads((directory/"coverage.json").read_text())
    results = json.loads((directory/"results.json").read_text())
    alerts = pd.read_csv(directory/"alert_scores.csv")
    cases = pd.read_csv(directory/"case_scores.csv")
    scores = pd.read_csv(directory/"probability_scores.csv")
    data = {"coverage": coverage, "limits": results["limits"],
            "latency": results["gefs_latency_scenario_hours"],
            "scores": json.loads(scores.to_json(orient="records")),
            "alerts": json.loads(alerts.to_json(orient="records")),
            "cases": json.loads(cases.to_json(orient="records"))}
    payload = json.dumps(data, separators=(",", ":")).replace("<", "\\u003c")
    html = r'''<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Rainfall forecast pilot comparison</title>
<style>body{font:15px/1.5 system-ui,sans-serif;background:#f1f5f4;color:#162927;margin:0}main{max-width:1400px;margin:auto;padding:28px}h1{line-height:1.15}h2{font-size:21px;margin-top:30px}p{max-width:95ch}.note{border-left:4px solid #ac501f;padding:12px;background:#fff4e9}.card{background:white;border:1px solid #d4e0dc;border-radius:8px;padding:18px;margin:18px 0}.filters{display:flex;gap:14px;flex-wrap:wrap}label{display:grid;gap:4px;font-size:13px}select{font:inherit;padding:7px;border:1px solid #a9bdb7;border-radius:5px}table{border-collapse:collapse;width:100%;font-size:13px}th,td{text-align:left;padding:8px;border-bottom:1px solid #e0e9e6}th{background:#e5f3ee}.table{overflow:auto}a{color:#096858}.small{font-size:12px;color:#4b625f}code{background:#e5f3ee;padding:2px 4px}button,select:focus-visible{outline:2px solid #096858}footer{margin-top:24px;font-size:12px}</style>
<main><h1>Rainfall forecast pilot comparison</h1>
<p id="scope"></p><p class="note">Exploratory retrospective validation. The one-degree, daily GEFS product is coarser than the quarter-degree IFS/GFS inputs. These results do not certify calibrated industrial alerts. No operational rule was changed and no messages were sent.</p>
<div class="card"><h2>What the model predicts</h2><p>Each ensemble supplies the fraction of its members predicting at least <strong>65 mm in one 24-hour window</strong>. A logistic model combines those fractions, forecast lead time and, in the full model, deterministic IFS/GFS rainfall. Regularisation penalises large fitted weights. It estimates a threshold probability, not a rainfall amount.</p>
<p>Whole weather periods are withheld at all sites, with an eight-day exclusion margin for training. Training can use other dates later in the season: this is retrospective cross-validation, not a model that was trained and operated in 2024.</p></div>
<h2>Out-of-fold probability accuracy</h2><p>Lower Brier score is better. A fitted logistic model is a candidate calibration; it must outperform useful benchmarks and show reliability on held-out periods. Deterministic rows encode threshold decisions as 0/1 solely for scoring; the underlying forecast does not imply certain weather.</p><div class="table" id="probability"></div>
<h2>Warning outcomes</h2><p id="timing" class="note"></p><div class="filters"><label>Training reference<select id="training"></select></label><label>Verification reference<select id="verification"></select></label><label>Outlook probability threshold<select id="cutoff"></select></label><label>Case<select id="case"></select></label></div>
<p class="small">Thresholds are declared sensitivity tests, not approved business action thresholds. Preparation uses the threshold shown in the results. Notice time is measured before the observed 24-hour threshold was first reached, not before rain began. Broad warning intervals can inflate event-overlap hits; warning duration is shown alongside them.</p>
<div class="card table" id="warnings"></div><h2>Selected case, by site</h2><div class="card table" id="case-results"></div>
<details class="card"><summary>Limits and full audit files</summary><ul id="limits"></ul><p><a href="probability_scores.csv">Probability scores</a> · <a href="alert_scores.csv">Alert scores</a> · <a href="case_scores.csv">Case scores</a> · <a href="results.json">Folds, fitted transforms and coefficients</a> · <a href="original_ifs_screening.csv">Original twice-daily IFS baseline (different cadence)</a></p></details>
<footer>Sites: Gummidipoondi, Jajpur and Haldia. Rainfall units: mm per 24 hours. All displayed timestamps are UTC. Forecast run dates end 15 December; the last supported forecast windows extend into 23 December.</footer></main>
<script id="data" type="application/json">/*DATA*/</script><script>
const D=JSON.parse(document.getElementById('data').textContent),$=id=>document.getElementById(id);
const labels={ifs_deterministic:'IFS deterministic',gfs_deterministic:'GFS deterministic',ifs_ensemble:'IFS ensemble fraction',gefs_ensemble:'GEFS daily ensemble fraction',equal_ensemble_pool:'Equal model-weight mixture',logistic_ifs:'Logistic: IFS ensemble',logistic_ifs_with_deterministic:'Logistic: IFS ensemble + deterministic',logistic_ifs_and_gfs_deterministic:'Logistic: IFS ensemble + both deterministic',logistic_both_ensembles:'Logistic: both ensembles',logistic_all_four_products:'Logistic: all four products',training_climatology:'Training-only climatology'};
const sites={GUM:'Gummidipoondi',JAJ:'Jajpur',HAL:'Haldia'};
function text(tag,value){const n=document.createElement(tag);n.textContent=value;return n}
function table(host,heads,rows){host.replaceChildren();const t=document.createElement('table'),h=document.createElement('tr');heads.forEach(x=>h.append(text('th',x)));t.append(h);rows.forEach(row=>{const tr=document.createElement('tr');row.forEach(x=>tr.append(text('td',x??'—')));t.append(tr)});host.append(t)}
function options(id,values){values.forEach(value=>{const o=text('option',value);o.value=value;$(id).append(o)})}
const models=[...new Set(D.scores.map(x=>x.model))];
$('scope').textContent=`${D.coverage.paired_runs} common forecast cycles · ${D.coverage.paired_window_rows} paired site/window targets · ${D.coverage.daily?'daily 00 UTC runs':'00 and 12 UTC runs'} · IFS 51 members${D.coverage.gefs_members_required?' + GEFS 31 members':''}. Each row is a forecast target, not an independent weather event.`;
if(D.coverage.excluded_gefs_run_dates?.length)$('scope').textContent+=` ${D.coverage.excluded_gefs_run_dates.length} missing GEFS run dates were excluded from every candidate; the update sequence is incomplete. All study target days remain covered by other runs.`;
$('timing').textContent=D.latency===null?'Warning replay uses the archived source availability times.':`GEFS subset publication times are unknown. This warning-time scenario assumes availability ${D.latency} hours after initialisation, or later if IFS/GFS arrived later. These are potential warning outcomes, not validated operational notice times.`;
table($('probability'),['Model','IMERG Brier','CMORPH Brier','Targets per reference'],models.map(model=>{const a=D.scores.find(x=>x.model===model&&x.training_reference==='imerg'),b=D.scores.find(x=>x.model===model&&x.training_reference==='cmorph');return[labels[model]||model,a?.brier?.toFixed(5),b?.brier?.toFixed(5),`${a?.rows??'—'} / ${b?.rows??'—'}`]}));
options('training',[...new Set(D.alerts.map(x=>x.training_reference))]);options('verification',['imerg','cmorph','imd','gsod']);options('cutoff',[...new Set(D.alerts.map(x=>x.probability_cutoff))].sort((a,b)=>a-b));options('case',[...new Set(D.cases.map(x=>x.case))]);
if([...$('cutoff').options].some(x=>x.value==='0.2'))$('cutoff').value='0.2';if([...$('case').options].some(x=>x.value==='Fengal'))$('case').value='Fengal';
function render(){const train=$('training').value,verification=$('verification').value,cutoff=+$('cutoff').value;
const rows=D.alerts.filter(x=>x.training_reference===train&&x.verification_source===verification&&x.stage==='preparation'&&(x.probability_cutoff===cutoff||['ifs_deterministic','gfs_deterministic'].includes(x.model)));
table($('warnings'),['Model','Preparation cutoff','Hits','Late','Misses','False alarms','Median notice (h)','Site-days under warning','Longest interval (h)'],rows.map(x=>[labels[x.model]||x.model,x.preparation_probability_cutoff,x.hits,x.late,x.misses,x.false_alarms,x.median_notice_hours?.toFixed(1),x.warning_site_days?.toFixed(1),x.max_notice_interval_hours?.toFixed(0)]));
const cases=D.cases.filter(x=>x.training_reference===train&&x.verification_source===verification&&x.case===$('case').value&&(x.probability_cutoff===cutoff||['ifs_deterministic','gfs_deterministic'].includes(x.model)));
table($('case-results'),['Site','Model','Observed spells','Hits','Late','Misses','False alarms','First preparation (UTC)'],cases.map(x=>[sites[x.site]||x.site,labels[x.model]||x.model,x.observed_spells,x.hits,x.late,x.misses,x.false_alarms,x.first_preparation]));}
['training','verification','cutoff','case'].forEach(id=>$(id).addEventListener('change',render));D.limits.forEach(x=>$('limits').append(text('li',x)));render();
</script></html>'''
    path = directory/"report.html"
    path.write_text(html.replace("/*DATA*/", payload), encoding="utf-8")
    return path
