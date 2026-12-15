"""YouTube upload pack for the tutorial series: videos, titles, descriptions, tags, thumbnails, captions.

Copies the chosen finished renders (``VIDEOS`` lists the run folder and MP4 for each video, i.e. the
cast: Aditi teaching; learners Saurabh, Mahendra and, in video 4, Prathna; release of 2026-12-14) into one
folder per video, and writes for each: ``title.txt`` (100 characters or fewer), ``description.txt``
(summary, chapters from the run's ``timeline.json``, series list, AI-voice note), ``tags.txt``
(500 characters or fewer), a 1280x720 thumbnail from the intro card (``shots/0001_intro.png``) and
the English captions (``subtitles.srt``). Also writes ``README.txt`` (upload settings) at the top.
Nothing in the pack names the speakers (user 2026-12-13: colleagues' names stay private). Videos already copied with the same size are not copied again.

After a re-render, point the video's ``run`` (and ``mp4``) at the new folder and run again.

Usage::

    python3 qa/harness/tutorial_youtube_pack.py [--out /mnt/d/IRT_YouTube_tutorials_2026-12-13]
"""
from __future__ import annotations

import argparse
import glob
import json
import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RUNS = REPO / "qa/runs"
FF = str(REPO / "qa/.venv-video/ffbin/ffmpeg")
DEFAULT_OUT = Path("/mnt/d/IRT_YouTube_tutorials_2026-12-13")

SITE = "https://irt.resilience.org.in"
SERIES = "India Resilience Tool: video guides"

VIDEOS = [
    dict(n=1, run="2026-12-14T07-58-45-066Z_tutorial-01", mp4="video01_first_three_minutes.mp4", learner="Saurabh",
         title="Your first three minutes with the India Resilience Tool",
         hook="New to the India Resilience Tool? In three minutes, find your way around the screen: what the map colours mean, the three panels, the map buttons, and how to start again if you get lost.",
         learn=["What the map and its legend show, including the grey stripes for no data",
                "The three parts of the screen: the Spatial Panel, the Resilience Filters and the results panel",
                "What \"Business as usual\" and \"Mid-century\" mean",
                "Zooming, hovering and the other map buttons",
                "Reset and the Quick Guide, for when you get lost"],
         chapters={"s01": "Welcome", "s02": "What the map colours show", "s03": "Reading the legend",
                   "s04": "The three parts of the screen", "s05": "Zooming, hovering and the baseline",
                   "s06": "The map buttons", "s07": "Reset and the Quick Guide", "s08": "What's next"},
         tags=["getting started", "map legend", "climate map India"]),
    dict(n=2, run="2026-12-14T08-17-42-888Z_tutorial-02", mp4="video02_district_profile.mp4", learner="Mahendra",
         title="How exposed is my district? Reading a Resilience Profile",
         hook="Find your own district and read its Resilience Profile: how many hot days it can expect by mid-century, how much that changes from the baseline, its rank in the State, the year-by-year trend, and how the possible futures compare. We use Dharwad, in Karnataka, as the example.",
         learn=["Finding a district or block with Search or the lists",
                "Reading the profile: the projected value, the change from the baseline, and the rank",
                "Trend over time, and what the spread between climate models tells you",
                "Scenario comparison: Business as usual and Pessimistic, side by side"],
         chapters={"s01": "Where to start", "s02": "Finding a district with Search", "s03": "Choosing from the lists",
                   "s04": "Hover cards and the profile", "s05": "Reading the Resilience Profile",
                   "s06": "Trend over time", "s07": "Comparing scenarios", "s08": "What's next"},
         tags=["district climate risk", "Dharwad", "Karnataka", "hot days", "climate projections"]),
    dict(n=3, run="2026-12-14T08-03-16-979Z_tutorial-03", mp4="video03_choosing_filters.mp4", learner="Saurabh",
         title="Choosing what to look at: hazards, metrics, scenarios and time periods",
         hook="Use the Resilience Filters to change what the map shows: the hazard, the exact measure, the possible future, the time period, how the climate models are combined, and whether you see absolute values or the change from the baseline.",
         learn=["Risk Domain and Metric: the hazard, and the exact measure of it",
                "Scenarios: Business as usual, Pessimistic and Historical",
                "Periods: early, mid and end century",
                "Statistic: mean or median across the climate models",
                "Map Mode: absolute value or change from the baseline",
                "Resetting the filters"],
         chapters={"s02": "Opening the Resilience Filters", "s03": "Risk Domain", "s04": "Metric",
                   "s05": "Scenario", "s06": "Period", "s07": "Statistic", "s08": "Map Mode",
                   "s10": "Resetting, and a tip"},
         first_chapter="The map can show much more",
         tags=["climate scenarios", "SSP", "heatwave", "extreme heat days", "drought", "floods"]),
    dict(n=4, run="2026-12-14T07-52-59-166Z_tutorial-04", mp4="video04_places_across_states.mp4", learner="Prathna",
         title="Choosing districts and blocks across several States",
         hook="Working in more than one State? Choose districts, or blocks, from several States at once: tick the States, pick places in each State's tab or on the map, check what you've chosen, and add them all to your analysis.",
         learn=["Ticking several States, and the tag each State gets",
                "The district list's State tabs, and the summary that counts your picks",
                "Adding a district by clicking it on the map",
                "Removing a State and its places",
                "Ranks stay within each place's own State",
                "Switching to blocks, and why to choose District or Block before adding places"],
         chapters={"s01": "Places in more than one State", "s02": "Ticking the States", "s03": "Picking districts in each State",
                   "s04": "On the map", "s05": "Add to Analysis and ranks", "s06": "Blocks across States", "s07": "Recap"},
         tags=["multiple states", "district selection", "block selection", "Maharashtra", "Karnataka"]),
    dict(n=5, run="2026-12-14T08-05-18-846Z_tutorial-05", mp4="video05_compare_and_save.mp4", learner="Mahendra",
         title="Compare places and save your work",
         hook="Working across several districts? Build a portfolio, compare the places side by side across scenarios and periods, download the results for your reports, and save the whole analysis to come back to later.",
         learn=["Choosing several places, even from different States",
                "Add to Analysis, and your portfolio in My Analysis",
                "Compare Portfolio: the table and the colour grid",
                "Download Reports",
                "Save Analysis, and opening it again next time"],
         chapters={"s01": "Comparing several districts", "s02": "Choosing places", "s03": "Add to Analysis and My Portfolio",
                   "s05": "Compare Portfolio", "s06": "Table, visualizations and downloads",
                   "s07": "Saving your analysis", "s08": "Recap"},
         skip={"s04"},
         tags=["portfolio analysis", "compare districts", "download climate data"]),
    dict(n=6, run="2026-12-14T10-18-52-499Z_tutorial-06", mp4="video06_your_own_sites.mp4", learner="Saurabh",
         title="Analyse your own sites by coordinates or from a file",
         hook="Check your own offices, warehouses or project sites. Add a site by its latitude and longitude, or upload a whole list from a CSV, Excel or shapefile, and see each site's climate hazards using the block it falls in.",
         learn=["Coordinate Analysis, and what the warning means",
                "Adding one site and checking it on the map",
                "Uploading a file of sites, and the columns it needs",
                "Pins, groups and each site's Resilience Profile",
                "Sending your sites to My Analysis"],
         chapters={"s01": "Checking your own sites", "s02": "Coordinate Analysis", "s03": "Adding one site",
                   "s04": "Uploading a file", "s05": "Your sites on the map", "s06": "Add to Analysis"},
         tags=["site screening", "asset climate risk", "coordinates", "CSV upload"]),
    dict(n=7, run="2026-12-13T08-07-57-330Z_tutorial-06", mp4="video07_ranking_table.mp4", learner="Mahendra",
         title="Where do my districts rank? Using the Ranking Table",
         hook="Need exact numbers instead of colours? The Ranking Table lists your chosen districts with their rank in the State, the projected value, the baseline, the change and a five-level band.",
         learn=["Switching from Map View to the Ranking Table",
                "What a rank like \"16 of 31\" means",
                "The projected value, the baseline, the change and the band",
                "Adding rows to My Analysis"],
         chapters={"s01": "Exact numbers for your districts", "s02": "Opening the Ranking Table",
                   "s03": "Reading the columns", "s04": "Adding rows to My Analysis"},
         tags=["district ranking", "climate data table"]),
    dict(n=8, run="2026-12-14T08-55-30-044Z_tutorial-08", mp4="video08_legend_settings.mp4", learner="Saurabh",
         title="Reading the legend: national and selection-based colour scales",
         hook="The legend settings change what the map colours mean. Learn when to use the national scale, which keeps colours the same across India, and when to use the selection-based scale, which shows small differences between your chosen places.",
         learn=["Map View Mode: National or Selection-based",
                "Seeing small differences between a few districts",
                "Legend Mode: Automatic or User Defined",
                "Checking the legend title before comparing maps"],
         chapters={"s01": "The legend settings", "s02": "National or Selection-based",
                   "s03": "Trying Selection-based", "s04": "Legend Mode and the legend title"},
         tags=["map legend", "colour scale"]),
    dict(n=9, run="2026-12-14T08-15-16-239Z_tutorial-09", mp4="video09_key_terms.mp4", learner="Mahendra",
         title="Key terms used in the India Resilience Tool, in plain language",
         hook="A quick plain-language guide to the words you'll meet in the India Resilience Tool: risk domain, metric, scenario, period, baseline, absolute value and change, mean and median, block, rank, and no data.",
         learn=["Risk domain and metric", "Scenarios and periods", "The baseline, and absolute value versus change",
                "Mean and median", "Blocks, rank and no data"],
         chapters={"s01": "Introduction", "s02": "Risk domain and metric", "s03": "Scenarios",
                   "s04": "Early, mid and end century", "s05": "The baseline", "s06": "Absolute value and change",
                   "s07": "Mean and median", "s08": "Blocks", "s09": "Rank", "s10": "No data"},
         tags=["climate glossary", "climate terms explained"]),
]

COMMON_TAGS = ["India Resilience Tool", "IRT", "climate risk", "climate change India", "climate hazards",
               "district climate data", "climate projections", "CMIP6", "tutorial", "how to"]

README = """INDIA RESILIENCE TOOL: VIDEO GUIDES
YouTube upload pack, 13 December 2026
====================================================================

Nine 1080p tutorial videos, each a conversation between a teacher and a
learner. Upload them in number order.

  #   Folder                   Length
{rows}


WHAT EACH FOLDER HOLDS
--------------------------------------------------------------------
  IRT_tutorial_NN.mp4              the video (1920x1080, 30 fps, H.264, AAC,
                                   about -17 LUFS)
  title.txt                        the title (100 characters or fewer)
  description.txt                  the description, with chapters, the series
                                   list and the AI-voice note
  tags.txt                         the tags, comma-separated (500 characters
                                   or fewer)
  IRT_tutorial_NN_thumbnail.jpg    the custom thumbnail (1280x720, the video's
                                   title card)
  IRT_tutorial_NN_captions_en.srt  the English captions


SETTINGS FOR EVERY VIDEO (YOUTUBE STUDIO)
--------------------------------------------------------------------
  Playlist ............ Create "{series}" and add the videos in order, 1 to 9.
  Audience ............ No, it's not made for kids.
  Altered content ..... YES. The voices are realistic AI clones of real people,
                        which YouTube requires you to disclose.
  Category ............ Education
  Video language ...... English (India)
  Caption certification None of these / content has never aired on TV
  Captions ............ Subtitles > Upload file > With timing > the .srt file,
                        language English.
  Chapters ............ Leave "Allow automatic chapters" on; the timestamps in
                        the description set them.
  Thumbnail ........... Upload the _thumbnail.jpg file (needs a verified channel).
  Licence ............. Standard YouTube Licence
  Comments ............ Your choice. "Hold potentially inappropriate comments
                        for review" is a safe default.
  Visibility .......... Suggest Unlisted first, check all nine, then make
                        them Public.


END SCREENS AND CARDS (OPTIONAL, AFTER UPLOAD)
--------------------------------------------------------------------
  - End screen (last 5 to 20 s) on videos 1 to 7: "Next video" pointing to the
    next number, plus "Playlist". On video 8: "Playlist".
  - Once the videos have links, the line "Next: video N ..." in each
    description can be replaced with the next video's link.


BEFORE PUBLISHING: CHECK
--------------------------------------------------------------------
  1. Public link. The descriptions point to {site}. The videos were recorded
     on the development site; change the link if the public address is
     different.
  2. Voice credits. The descriptions say the voices are cloned with
     Qwen3-TTS, with consent, from members of the Foundation for Resilience
     Actions, without naming anyone. Add names only if the speakers agree.
  3. Interface version. The screens show the development build of 11 to 13
     December 2026. If the public site looks different, the description
     already says the screens may differ slightly.
"""


def ts(seconds: float) -> str:
    """Format seconds as a YouTube timestamp (m:ss)."""
    m, s = divmod(int(seconds), 60)
    return f"{m}:{s:02d}"


def chapters_for(v: dict, timeline: dict) -> list[tuple[str, str]]:
    """Return (timestamp, label) chapters; the first starts at 0:00 as YouTube requires."""
    starts: dict[str, float] = {}
    for b in timeline["beats"]:
        starts.setdefault(b["id"].split(".")[0], b["start"])
    out: list[tuple[str, str]] = []
    first = True
    for seg, start in starts.items():
        if seg in v.get("skip", set()) or (not first and seg not in v["chapters"]):
            continue  # skipped, or a sub-segment (e.g. "s03b") that belongs to the chapter before it
        if first:
            label = v.get("first_chapter") or v["chapters"][seg]
            out.append(("0:00", label))
            first = False
            if "first_chapter" in v and seg in v["chapters"]:
                out.append((ts(start), v["chapters"][seg]))
            continue
        out.append((ts(start), v["chapters"][seg]))
    return out


def copy_if_changed(src: Path, dst: Path) -> None:
    """Copy ``src`` to ``dst`` unless ``dst`` already exists with the same size."""
    if dst.exists() and dst.stat().st_size == src.stat().st_size:
        return
    shutil.copy2(src, dst)


def readme_text(index: list[dict]) -> str:
    """Plain-text upload guide for the top of the pack."""
    rows = "\n".join(f"  {e['n']}   {e['folder']:<24} {e['duration']:>5}" for e in index)
    return README.format(rows=rows, site=SITE, series=SERIES)


def main() -> None:
    """Build the folder."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT, help="pack folder (created if missing)")
    OUT = ap.parse_args().out
    OUT.mkdir(parents=True, exist_ok=True)
    titles = {v["n"]: v["title"] for v in VIDEOS}
    index = []
    for v in VIDEOS:
        run = Path(glob.glob(str(RUNS / (v["run"] + "*")))[0])
        timeline = json.loads((run / "timeline.json").read_text())
        dur = timeline["total_s"]
        folder = OUT / f"{v['n']:02d}_{v['mp4'].split('_', 1)[1].replace('.mp4', '')}"
        if v["n"] == 1:
            folder = OUT / "01_first_three_minutes"
        folder.mkdir(exist_ok=True)
        stem = f"IRT_tutorial_{v['n']:02d}"
        copy_if_changed(run / v["mp4"], folder / f"{stem}.mp4")
        shutil.copy2(run / "subtitles.srt", folder / f"{stem}_captions_en.srt")
        subprocess.run([FF, "-y", "-loglevel", "error", "-i", str(run / "shots/0001_intro.png"),
                        "-vf", "scale=1280:720:flags=lanczos", "-q:v", "2",
                        str(folder / f"{stem}_thumbnail.jpg")], check=True)

        title = f"{v['title']} | IRT video guide {v['n']} of {len(VIDEOS)}"
        assert len(title) <= 100, (len(title), title)
        chaps = chapters_for(v, timeline)
        nxt = f"Next: video {v['n'] + 1}, \"{titles[v['n'] + 1]}\"." if v["n"] < len(VIDEOS) else \
            "This is the last video in the series. Start again from video 1 at any time."
        desc = "\n".join([
            v["hook"],
            "",
            "In this video:",
            *[f"• {x}" for x in v["learn"]],
            "",
            "Chapters",
            *[f"{t} {label}" for t, label in chaps],
            "",
            f"Try it yourself: {SITE}",
            "",
            f"{nxt}",
            "",
            "About the India Resilience Tool",
            "The India Resilience Tool (IRT) shows how climate hazards, such as heat, drought, heavy rain and "
            "floods, are expected to change in every district and block of India, under different possible "
            "futures and time periods.",
            "",
            f"{SERIES}",
            *[f"{n}. {titles[n]}" for n in range(1, len(VIDEOS) + 1)],
            "",
            "About this video",
            "The voices in this video are AI-generated. They were cloned with Qwen3-TTS, with consent, from "
            "members of the Foundation for Resilience Actions. The music is original and was generated with ACE-Step 1.5. Screens are recorded from the "
            "India Resilience Tool, and they may differ slightly from the current version.",
            "",
            "#IndiaResilienceTool #ClimateRisk #ClimateChange",
        ])
        assert len(desc) <= 5000 and "<" not in desc and ">" not in desc
        tags = COMMON_TAGS + v["tags"]
        assert len(", ".join(tags)) <= 500
        (folder / "title.txt").write_text(title + "\n", encoding="utf-8")
        (folder / "description.txt").write_text(desc + "\n", encoding="utf-8")
        (folder / "tags.txt").write_text(", ".join(tags) + "\n", encoding="utf-8")
        index.append(dict(n=v["n"], folder=folder.name, title=title, duration=ts(dur),
                          source=f"qa/runs/{run.name}/{v['mp4']}"))
    (OUT / "README.txt").write_text(readme_text(index), encoding="utf-8", newline="\r\n")
    print(json.dumps(index, indent=1))


if __name__ == "__main__":
    main()
