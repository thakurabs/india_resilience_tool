"""Build the data centre fact review: every candidate fact in one page, with keep / drop buttons.

A working document for choosing what goes in the case study; internal, not for publication.
Climate numbers come from ``climate_by_block.json`` (published block means, 2026-12-30). Standard library only.
Usage: python case_study/data_centres/review/build_review.py
"""

from __future__ import annotations

import json
from html import escape
from pathlib import Path

HERE = Path(__file__).resolve().parent
B = {r["block"]: r for r in json.loads((HERE / "climate_by_block.json").read_text(encoding="utf-8"))}


def v(block: str, key: str) -> str:
    """A block value as readable text."""
    x = B[block][key]
    return "0" if x < 0.05 else f"{x:.1f}" if x < 1 else str(round(x))


def pct(block: str) -> str:
    """River-flood share as a percentage."""
    return f"{round(100 * B[block]['ext'])}%"


MUM, PUN, CHE, HYD, BLR, KOL, VIZ = "Mumbai Suburban", "Pune City", "Chennai", "Shaikpet", "Bengaluru South", "Township Area", "Visakhapatnam (Urban)"
warm = [r["tm_m45"] - r["tm_b"] for r in B.values()]
OURS, READ, REPORT = "Our data, 30 Dec 2026", "Read at source", "From the July report, not checked"
CW = "Cushman & Wakefield, H1 2026"
# (group, [(text, source, check, in the draft?, suggestion)])
GROUPS: list[tuple[str, list[tuple[str, str, str, bool, str]]]] = [
    ("Why data centres matter", [
        ("Data centres run around the clock and depend on power, cooling, water, drainage, roads and network cables, not only on their servers.", "July blog", "General knowledge", True, "Keep, short"),
        ("India generates nearly one-fifth of the world's data but holds only about 1.2% of data centre capacity.", "CEEW study, 2026 (citing Savills and Cargoson)", READ, False, "Keep: a strong reason for the growth"),
        ("India had about 271 data centres in January 2026, covering about 23 million square metres.", "CEEW study, 2026", READ, False, "Drop: counts differ between sources"),
        ("The Union Budget 2026–27 proposed a tax holiday to 2047 for eligible foreign cloud companies using data centres in India.", "Press Information Bureau, 14 Feb 2026", "From the July blog; the page blocks automated reading", False, "Maybe: explains the rush of proposals"),
        ("In a 2022–23 Reserve Bank of India survey, about 95% of financial institutions said they lacked enough data to assess climate risk.", "Reserve Bank of India report", "From the July blog; could not open the report", False, "Maybe: suits an investor version"),
    ]),
    ("Where data centres are today", [
        ("Capacity grew from about 375 MW in 2020 to around 1,500 MW by 2025.", "Government reply in Parliament, 13 Mar 2026", READ, False, "Keep: shows the pace"),
        ("Capacity in operation is 1,789 MW (mid-2026).", CW, READ, True, "Keep"),
        ("By city: Mumbai 890 MW (50%), Chennai 214 (12%), Delhi NCR 183 (10%), Bengaluru 162 (9%), Hyderabad 151 (8%), Pune 133 (7%), Kolkata 22 (1%).", CW, READ, True, "Keep: in the map and chart"),
        ("About 675 of Mumbai's 890 MW is in one corridor, along Thane–Belapur Road.", CW, READ, False, "Keep: shows how concentrated it is"),
        ("In Delhi NCR, 156 of 183 MW is in Noida.", CW, READ, False, "Maybe: links to the flood finding"),
        ("About 72% of today's capacity is in Mumbai, Chennai and Delhi NCR, the three large hubs with more humid heat. About 25% is in Hyderabad, Pune and Bengaluru.", "Worked out from " + CW, "Our sum", False, "Keep: strong, and still true with new figures"),
        ("75% of India's data centres are in five States: Maharashtra, Tamil Nadu, Karnataka, Telangana and Uttar Pradesh.", "World Resources Institute India", READ, False, "Drop: repeats the point"),
    ]),
    ("Where new ones may go", [
        ("509 MW is under construction and 3,351 MW planned by 2030. About 45% of that is in Mumbai and 18% in Hyderabad.", CW, READ, True, "Keep"),
        ("An open list shows about 8,400 MW proposed. About 4,430 MW (53%) is around Visakhapatnam.", "Global DC Wiki, 22 Dec 2026", "Largest entries checked against their sources", True, "Keep"),
        ("Most Visakhapatnam proposals are agreements, announcements or State approvals. The list shows none being built.", "Our project check", "Checked", True, "Keep: essential for honesty"),
        ("The list leaves out at least 2,700 MW more around Visakhapatnam that has been announced.", "Our project check", "Checked", True, "Keep, without the number"),
        ("Hyderabad has about 1,130 MW of listed proposals. A large cloud region also opened there in August 2026.", "Global DC Wiki; company release", READ, False, "Maybe"),
        ("Demand could reach 26.3 GW by 2031–32. In March 2026 the official estimate was 13.56 GW.", "tele.net, 24 Dec 2026; government reply, 13 Mar 2026", "News report read; earlier figure read at source", True, "Keep; add that the estimate nearly doubled in 2026"),
    ]),
    ("Humid heat, city by city (days a year with wet-bulb 28°C or more)", [
        (f"Mumbai: {v(MUM,'t28_b')} in 1990–2010, {v(MUM,'t28_m45')} by 2040–2060, and {v(MUM,'t28_l85')} by 2060–2080 in the pessimistic case.", "Mumbai Suburban (the draft uses 8, the middle value for the whole region)", OURS, True, "Keep"),
        (f"Chennai: {v(CHE,'t28_b')} → {v(CHE,'t28_m45')} → {v(CHE,'t28_l85')}.", "Chennai", OURS, True, "Keep"),
        (f"Delhi NCR: {v('New Delhi','t28_b')} → {v('New Delhi','t28_m45')} → {v('New Delhi','t28_l85')}.", "New Delhi", OURS, True, "Keep"),
        (f"Visakhapatnam city: {v(VIZ,'t28_b')} → {v(VIZ,'t28_m45')} → {v(VIZ,'t28_l85')}.", "Visakhapatnam (Urban)", OURS, True, "Keep"),
        (f"Kolkata: {v(KOL,'t28_b')} → {v(KOL,'t28_m45')} → {v(KOL,'t28_l85')}, the highest of all.", "New Town area, Kolkata", OURS, True, "Keep"),
        (f"Bhubaneswar: {v('Bhubaneswar','t28_b')} → {v('Bhubaneswar','t28_m45')} → {v('Bhubaneswar','t28_l85')}. Higher than Visakhapatnam.", "Bhubaneswar", OURS, False, "Maybe: shows the whole east coast is humid"),
        (f"Hyderabad, Pune, Nashik and Bengaluru: 0 or almost 0 by 2040–2060. Hyderabad reaches about {v(HYD,'t28_l85')} by 2060–2080 in the pessimistic case.", "Several areas", OURS, True, "Keep"),
        (f"Gandhinagar reaches {v('Gandhinagar','t28_m45')} and Jaipur {v('Sanganer','t28_m45')} by 2040–2060.", "Two areas", OURS, False, "Drop: small markets"),
        ("Weighted by capacity, today's data centres would face about 12 humid-heat days a year by 2040–2060. The listed proposals would face about 19.", "Our calculation", OURS, True, "Keep: the main finding"),
        ("Visakhapatnam could have more than four times as many humid-heat days as Mumbai by 2040–2060.", "Region values, 37 and 8", OURS, True, "Keep"),
    ]),
    ("Differences within a region", [
        (f"Mumbai and Pune are about 150 km apart. By 2040–2060 Mumbai could have {v(MUM,'t28_m45')} humid-heat days a year and Pune none. In the late-century pessimistic case it is {v(MUM,'t28_l85')} against {v(PUN,'t28_l85')}.", "July blog's opening, with new numbers", OURS, False, "Keep: the best short contrast in the old blog"),
        (f"The hills between them also split the rain: about {v('Thane','rx_m45')} mm on the wettest day in Thane, against {v(PUN,'rx_m45')} mm in Pune.", "July blog, new numbers", OURS, False, "Keep with the item above"),
        (f"Mulshi, near Pune, has almost no humid heat but more rain than Pune City ({v('Mulshi','rx_m45')} mm against {v(PUN,'rx_m45')} mm).", "July blog, new numbers", OURS, False, "Drop: too detailed for general readers"),
        (f"Delhi NCR gets more humid from west to east: Gurugram {v('Gurgaon','t28_m45')}, New Delhi {v('New Delhi','t28_m45')}, south-east Delhi {v('South East','t28_m45')}, Greater Noida {v('Dankaur','t28_m45')} days a year.", "July blog, new numbers", OURS, False, "Maybe: true, but the gap is now only about 7 days"),
        (f"Around Visakhapatnam, moving inland helps: {v(VIZ,'t28_m45')} days in the city, {v('Rambilli','t28_m45')} in coastal Rambilli and {v('Makavarapalem','t28_m45')} in inland Makavarapalem.", "New this week", OURS, True, "Keep: the most useful finding for planning"),
    ]),
    ("Stronger humid heat, and ordinary heat", [
        (f"Days at the harsher 30°C wet-bulb level stay rare by 2040–2060: Delhi NCR about {v('New Delhi','t30_m45')}, Kolkata {v(KOL,'t30_m45')}, Visakhapatnam {v(VIZ,'t30_m45')}, Mumbai {v(MUM,'t30_m45')}. In the late-century pessimistic case: {v('New Delhi','t30_l85')}, {v(KOL,'t30_l85')}, {v(VIZ,'t30_l85')} and {v(MUM,'t30_l85')}.", "Several areas", OURS, False, "Maybe: one line for technical readers"),
        (f"Delhi NCR has a low average wet-bulb ({B['New Delhi']['tm_b']:.0f}°C, against {B[CHE]['tm_b']:.0f}°C in Chennai) but a similar yearly peak ({B['New Delhi']['tx_b']:.0f}°C each). So Delhi's humid heat is packed into part of the year, while Chennai's air is humid for most of it.", "July finding, new numbers", OURS, False, "Maybe: explains two different cooling problems"),
        (f"Average wet-bulb temperature rises by about {min(warm):.1f} to {max(warm):.1f}°C everywhere by 2040–2060. Differences between cities come mostly from today's climate, not from different rates of warming.", "July finding, new numbers", OURS, False, "Maybe: good for technical readers"),
        (f"Ordinary hot days (35°C or more) rise everywhere: Hyderabad {v(HYD,'t35_b')} → {v(HYD,'t35_m45')}, Chennai {v(CHE,'t35_b')} → {v(CHE,'t35_m45')}, Mumbai {v(MUM,'t35_b')} → {v(MUM,'t35_m45')}, Bengaluru {v(BLR,'t35_b')} → {v(BLR,'t35_m45')}.", "Several areas", OURS, False, "Keep: stops readers thinking the plateau is safe from heat"),
        (f"Warm nights (above 25°C) also rise: Mumbai {v(MUM,'trop_b')} → {v(MUM,'trop_m45')}, Visakhapatnam {v(VIZ,'trop_b')} → {v(VIZ,'trop_m45')}, Hyderabad {v(HYD,'trop_b')} → {v(HYD,'trop_m45')}.", "Several areas", OURS, False, "Maybe: cooling gets less relief at night"),
    ]),
    ("Rain", [
        (f"Rain on the wettest day of the year, 2040–2060: Thane {v('Thane','rx_m45')} mm, Mumbai {v(MUM,'rx_m45')}, Gandhinagar {v('Gandhinagar','rx_m45')}, Chennai {v(CHE,'rx_m45')}, Delhi {v('New Delhi','rx_m45')}, Kolkata {v(KOL,'rx_m45')}, Hyderabad {v(HYD,'rx_m45')}, Bengaluru {v(BLR,'rx_m45')}, Pune {v(PUN,'rx_m45')}, Visakhapatnam {v(VIZ,'rx_m45')}.", "Area averages", OURS, True, "Keep: in the chart"),
        (f"Mumbai has about {v(MUM,'r20_m45')} days a year with 20 mm of rain or more by 2040–2060. Kolkata has {v(KOL,'r20_m45')}, Chennai {v(CHE,'r20_m45')} and Visakhapatnam {v(VIZ,'r20_m45')}.", "Days with 20 mm or more", OURS, False, "Maybe"),
        (f"Mumbai's longest run of wet days is about {v(MUM,'cwd_m45')}. Kolkata's is {v(KOL,'cwd_m45')}.", "2040–2060", OURS, False, "Drop"),
        (f"The longest dry spell is about {v('Gandhinagar','cdd_m45')} days in Gandhinagar, {v('Sanganer','cdd_m45')} in Jaipur, {v(MUM,'cdd_m45')} in Mumbai and {v(VIZ,'cdd_m45')} in Visakhapatnam. It hardly changes in future.", "2040–2060", OURS, False, "Maybe: useful beside a water section"),
        ("These rain figures are averages over an area. A single place can get several times more in one storm.", "Method note", "Known limit", True, "Keep if any rain number stays"),
    ]),
    ("River floods (land a severe flood could cover today)", [
        (f"Kolkata has the most, 68% (the middle value across its listed sites). Then come Noida {pct('Bisrakh')}, Greater Noida {pct('Dankaur')}, Chennai {pct(CHE)}, Thane {pct('Thane')}, Mumbai {pct(MUM)}.", "Joint Research Centre flood maps", OURS, True, "Keep: in the chart"),
        (f"Eastern Delhi NCR has both more humid heat and far more flood-prone land than the west: {pct('Bisrakh')} in Noida's area against {pct('Gurgaon')} in Gurugram and {pct('New Delhi')} in New Delhi. Most NCR capacity is in Noida.", "July finding, still holds", OURS, False, "Keep: strong, and it is about today's sites"),
        (f"Chennai's flood risk is about rivers more than rain: {pct(CHE)} flood-prone land, but ordinary rainfall for this group of cities.", "July blog", OURS, False, "Maybe: say clearly that drains and storm surges are not included"),
        (f"Hyderabad is mixed: {pct('Shaikpet')} in two areas but {pct('Gandipet')} in Gandipet.", "July blog", OURS, False, "Drop"),
        (f"Around Visakhapatnam it depends on the site: Rambilli {pct('Rambilli')}, Anakapalle {pct('Anakapalle')}, Bheemunipatnam {pct('Bheemunipatnam')}, Makavarapalem {pct('Makavarapalem')} and the city {pct(VIZ)}.", "New this week", OURS, False, "Keep: some proposed coastal sites are flood-prone"),
    ]),
    ("Water and electricity", [
        ("Cooling a 100 MW data centre can take about 2 million litres of water a day.", "CEEW study, 2026", READ, False, "Keep: the most vivid number we have"),
        ("Data centres used about 150 billion litres of water in India in 2024, and this could more than double by 2030.", "CEEW study, citing Mordor Intelligence", "Read at source; the figure is a market estimate", False, "Maybe: weak original source"),
        ("Data centres used about 0.5% of India's electricity in 2024.", "CEEW study, citing Cornell", READ, False, "Maybe"),
        ("More than half of India's data centres are in water-stressed areas.", "World Resources Institute India", "Headline read; method not seen", False, "Keep: links cooling to water"),
        ("Small sites mostly use city water supply for cooling.", "CEEW study, 2026", READ, False, "Maybe: matters to people nearby"),
        ("Some coastal sites use seawater for cooling.", "CEEW study, 2026", READ, False, "Keep, as a limit: humid heat affects these sites differently"),
        ("Simple evaporative cooling can use about 70% less energy than ordinary air conditioning where the wet-bulb temperature is low.", "Guide for the US Department of Energy", READ, True, "Keep"),
        ("Liquid cooling at the servers does not always save water, because the heat may still leave through a cooling tower.", "July report", REPORT, False, "Maybe: answers a common question"),
    ]),
    ("Messages and advice", [
        ("Most proposed sites are not built, so there is still time to plan for the heat.", "This week's draft", "Follows from the project check", True, "Keep: the main message"),
        ("Check climate hazards before land is bought and designs are fixed.", "July blog's main message", "Our view", True, "Keep"),
        ("Governments could ask for a climate check before giving land or incentives.", "July blog", "Our view", True, "Keep"),
        ("Lenders and investors should ask for the same check.", "July blog", "Our view", False, "Keep: missing from the draft"),
        ("Power suppliers should plan for hot, humid days when data centres and homes need cooling together.", "July blog", "Our view", True, "Keep"),
        ("No single “best” or “worst” city: each hazard puts them in a different order, so one risk score would hide more than it shows.", "July blog", "Supported by our data", True, "Keep"),
        ("The same first check could be used for industrial parks, hospitals, ports and roads.", "July blog", "Our view", False, "Maybe: a good closing line"),
        ("Mumbai has heavy rain, flood-prone land and rising humid heat together. Chennai has humid heat and river floods. Eastern Delhi NCR has humid heat and the most flood-prone land of today's large hubs.", "July blog, updated", OURS, False, "Keep: one line for each city"),
    ]),
    ("What we do not cover", [
        ("Cyclones, storm surges, sea level rise at the site, and drains that overflow.", "Both versions", "Known limit", True, "Keep: vital for Visakhapatnam and Chennai"),
        ("Water supply, power grids, roads, and the design of any building.", "July blog", "Known limit", False, "Keep, one line"),
        ("Site positions are approximate, and 101 of the 192 listed sites state no capacity.", "Global DC Wiki", "Checked", True, "Keep"),
    ]),
    ("Do not use: no longer true", [
        ("Mumbai has 7.5 times as many humid-heat days as Pune (69 against 9).", "July blog", "Data corrected in October 2026", False, "Drop: replaced by the Mumbai and Pune item above"),
        ("Chennai has the most humid heat, about 75 days a year.", "July findings", "Data corrected in October 2026", False, "Drop: Kolkata, Delhi NCR and Visakhapatnam are all higher"),
        ("Delhi NCR differs by about 15 days from west to east.", "July blog", "Data corrected in October 2026", False, "Drop: it is about 7"),
        ("City shares and pipeline from mid-2025 (Mumbai 46%, 1,280 MW in total).", "July blog", "Replaced by the mid-2026 report", False, "Drop"),
    ]),
]

rows, n = [], 0
for title, items in GROUPS:
    rows.append(f'<section><h2>{escape(title)}</h2>')
    for text, source, check, used, advice in items:
        n += 1
        rows.append(f'<article id="i{n}" data-n="{n}"><b class="n">{n}</b><div><p>{escape(text)}</p><p class="meta">{escape(source)} · {escape(check)}'
                    f'{" · <mark>in the draft now</mark>" if used else ""}</p><p class="adv">{escape(advice)}</p></div>'
                    f'<div class="b" role="group" aria-label="Choice for item {n}"><button data-v="Keep">Keep</button><button data-v="Drop">Drop</button><button data-v="Unsure">Unsure</button></div></article>')
    rows.append("</section>")


def table(columns: list[tuple[str, str, int]], caption: str) -> str:
    """A full data table over all areas."""
    head = "".join(f"<th>{escape(h)}</th>" for _, h, _ in columns)
    body = "".join(f'<tr><td>{escape(r["cluster"])}</td><td>{escape(b)}</td>' + "".join(
        f"<td>{r[k] * (100 if k == 'ext' else 1):.{d}f}</td>" for k, _, d in columns) + "</tr>" for b, r in B.items())
    return f'<h3>{escape(caption)}</h3><div class="scroll"><table><thead><tr><th>City</th><th>Area (block)</th>{head}</tr></thead><tbody>{body}</tbody></table></div>'


tables = table([("t28_b", "1990–2010", 1), ("t28_m45", "2040–60 usual", 1), ("t28_m85", "2040–60 pess.", 1), ("t28_l85", "2060–80 pess.", 1),
                ("t30_m45", "30°C: 2040–60 usual", 1), ("t30_l85", "30°C: 2060–80 pess.", 1), ("tm_b", "Average °C, 1990–2010", 1), ("tm_m45", "Average °C, 2040–60", 1), ("tx_b", "Yearly peak °C, 1990–2010", 1)],
               "Humid heat: days a year with wet-bulb 28°C or more, and other wet-bulb figures")
tables += table([("t35_b", "Days ≥35°C, 1990–2010", 0), ("t35_m45", "Days ≥35°C, 2040–60", 0), ("trop_b", "Nights >25°C, 1990–2010", 0), ("trop_m45", "Nights >25°C, 2040–60", 0),
                 ("rx_b", "Wettest day mm, 1990–2010", 0), ("rx_m45", "Wettest day mm, 2040–60", 0), ("r20_m45", "Days ≥20 mm, 2040–60", 0), ("cdd_m45", "Longest dry spell, 2040–60", 0), ("ext", "River flood %, today", 0)],
                "Ordinary heat, rain and river floods (future figures are business as usual)")
page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Data centre facts to review</title>
<meta name="claude:search" content="Working checklist of every fact considered for a case study on cooling India's data centres. Each numbered fact shows its source, how it was checked and a suggestion, with buttons to keep, drop or mark unsure, and a button to copy the choices. Full climate tables by area are at the end.">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600;700&display=swap"><style>
:root{{color-scheme:light dark;--bg:light-dark(#fff,#10181f);--ink:light-dark(#30495c,#d6e2ea);--head:light-dark(#0453a2,#8cc4f2);--soft:light-dark(#4a5e75,#a7b8c5);--line:light-dark(#d4e6f1,#2c3e4a);--panel:light-dark(#f6fafd,#18242d)}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 Outfit,'Segoe UI',sans-serif;overflow-x:clip}}main,header>div{{max-width:1080px;margin:auto;padding:0 20px}}
header{{background:light-dark(#f8f8f6,#151f27);padding:40px 0 28px}}h1{{color:var(--head);font-size:clamp(30px,4vw,40px);line-height:1.15;margin:0 0 12px;letter-spacing:-.02em}}h2{{color:var(--head);font-size:24px;margin:44px 0 6px}}h3{{color:var(--head);font-size:18px;margin:26px 0 8px}}p{{margin:0 0 8px;max-width:80ch}}
article{{display:grid;grid-template-columns:40px minmax(0,1fr) auto;gap:14px;padding:16px 0;border-bottom:1px solid var(--line);align-items:start}}.n{{color:var(--soft);font-weight:600;font-size:18px}}.meta{{font-size:14px;color:var(--soft)}}mark{{background:none;color:var(--head);font-weight:600}}.adv{{font-size:14.5px;font-weight:500;margin:0}}.adv::before{{content:"Suggestion: ";font-weight:400;color:var(--soft)}}
.b{{display:flex;gap:6px}}button{{font:500 15px Outfit,'Segoe UI',sans-serif;min-height:44px;padding:0 14px;border:1px solid var(--head);border-radius:22px;background:none;color:var(--head);cursor:pointer}}button[aria-pressed=true]{{background:light-dark(#0453a2,#8cc4f2);color:light-dark(#fff,#10181f)}}:focus-visible{{outline:3px solid var(--head);outline-offset:2px}}article.drop>div:nth-child(2){{opacity:.45;text-decoration:line-through}}
.bar{{position:sticky;bottom:0;background:var(--panel);border-top:1px solid var(--line);padding:12px 20px;display:flex;flex-wrap:wrap;gap:10px 16px;align-items:center;justify-content:center}}.scroll{{overflow-x:auto}}table{{border-collapse:collapse;font-size:14px;line-height:1.3;min-width:900px}}th,td{{padding:7px 8px;border-bottom:1px solid var(--line);text-align:right;font-variant-numeric:tabular-nums}}th{{background:var(--panel);color:var(--head);vertical-align:bottom}}th:nth-child(-n+2),td:nth-child(-n+2){{text-align:left}}
@media(max-width:760px){{article{{grid-template-columns:30px minmax(0,1fr)}}.b{{grid-column:2}}}}</style></head><body>
<header><div><h1>Data centre case study: every fact in one place</h1><p>{n} facts from the July blog, the July findings and research report, and this week's work. All climate numbers use today's data. Choose Keep, Drop or Unsure, then use “Copy my choices” and paste them into our chat. Item numbers also work, for example “drop 3, 7 and 12”.</p>
<p class="meta">Working document, for internal use. Unless a line says otherwise, future figures are for 2040–2060 under business as usual (SSP2-4.5); “pessimistic” is SSP5-8.5. A → B → C means 1990–2010, 2040–2060 business as usual, and 2060–2080 pessimistic.</p></div></header>
<main>{''.join(rows)}
<section><h2>Full climate tables</h2><p>Every area from the July study, plus the places around Visakhapatnam. Averages of all models.</p>{tables}</section></main>
<div class="bar"><span id="count" aria-live="polite"></span><button id="sug">Fill in the suggestions</button><button id="copy">Copy my choices</button><button id="clear">Clear</button></div>
<script>{{
const K='dc-review-1',A=[...document.querySelectorAll('article')];let S={{}};try{{S=JSON.parse(localStorage.getItem(K))||{{}}}}catch{{}}
const show=()=>{{const c={{Keep:0,Drop:0,Unsure:0}};A.forEach(a=>{{const v=S[a.dataset.n];if(v)c[v]++;a.classList.toggle('drop',v==='Drop');a.querySelectorAll('button').forEach(b=>b.setAttribute('aria-pressed',b.dataset.v===v))}});document.getElementById('count').textContent=`Keep ${{c.Keep}} · Drop ${{c.Drop}} · Unsure ${{c.Unsure}} · Not chosen ${{A.length-c.Keep-c.Drop-c.Unsure}}`;try{{localStorage.setItem(K,JSON.stringify(S))}}catch{{}}}};
A.forEach(a=>a.querySelectorAll('button').forEach(b=>b.addEventListener('click',()=>{{const n=a.dataset.n;if(S[n]===b.dataset.v)delete S[n];else S[n]=b.dataset.v;show()}})));
document.getElementById('sug').addEventListener('click',()=>{{A.forEach(a=>{{if(!S[a.dataset.n]){{const t=a.querySelector('.adv').textContent;S[a.dataset.n]=t.startsWith('Keep')?'Keep':t.startsWith('Drop')?'Drop':'Unsure'}}}});show()}});
let armed=false;document.getElementById('clear').addEventListener('click',e=>{{if(!armed){{armed=true;e.target.textContent='Clear all choices?';setTimeout(()=>{{armed=false;e.target.textContent='Clear'}},3000);return}}S={{}};armed=false;e.target.textContent='Clear';show()}});
document.getElementById('copy').addEventListener('click',async e=>{{const g=v=>A.filter(a=>S[a.dataset.n]===v).map(a=>a.dataset.n).join(', ')||'none',t=`Keep: ${{g('Keep')}}\\nDrop: ${{g('Drop')}}\\nUnsure: ${{g('Unsure')}}\\nNot chosen: ${{A.filter(a=>!S[a.dataset.n]).map(a=>a.dataset.n).join(', ')||'none'}}`;try{{await navigator.clipboard.writeText(t);e.target.textContent='Copied'}}catch{{e.target.textContent='Copy blocked: type the numbers instead'}}setTimeout(()=>e.target.textContent='Copy my choices',2500)}});show();
}}</script></body></html>
"""
(HERE / "index.html").write_text(page, encoding="utf-8")
print("items", n, "in draft", sum(i[3] for _, g in GROUPS for i in g), "warming range", round(min(warm), 2), round(max(warm), 2))
