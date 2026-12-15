"""Visibility audit for a captured tutorial (CHG-1143): does the viewer see what the narration names?

Run on a capture folder (``qa/runs/<stamp>_tutorial-<id>``) before or after rendering. It rebuilds
the premium timeline exactly as ``tutorial_compose.py --style premium`` does (with the narration
lengths from ``--audio-dir`` when given), simulates the camera frame by frame, and flags:

* ``ALERT``: an error message (alert or toast, e.g. "An analysis with this name already exists")
  was on screen at the end of the beat: the step failed visibly.
* ``OFFSCREEN``: the recorder found that a section the beat opened or scrolled to continues below
  the visible part of its panel or the window (e.g. video 2's Scenario comparison chart).
* ``HIGHLIGHT_OFF_PAGE``: a highlight box lies partly outside the browser viewport.
* ``HIGHLIGHT_OUT_OF_FRAME``: part of a highlight falls outside the camera's framing while it shows.
* ``CLICK_OUT_OF_FRAME``: the pointer clicks somewhere the camera is not showing.

Writes ``<capture>/audit.json`` and prints one line per finding; exit code 1 when anything is found.

Usage::

    python3 qa/harness/tutorial_audit.py qa/runs/<capture> [--audio-dir qa/runs/<capture>/audio]
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tutorial_compose as tc  # noqa: E402
from tutorial_premium import APP_H, APP_W, Camera, camera_targets  # noqa: E402

FPS = 15
MARGIN = 6  # CSS px of slack before a box counts as cut off


def build_timeline(capture_dir: Path, audio_dir: Optional[Path]):
    """The premium timeline for a capture, built the same way as the compositor builds it."""
    import yaml
    cap = json.loads((capture_dir / "capture.json").read_text())
    try:
        script = yaml.safe_load(Path(cap["script"]).read_text(encoding="utf-8"))
        roles = {f"{sg['id']}.{i}": b.get("voice") or "narrator"
                 for sg in script["segments"] for i, b in enumerate(sg.get("beats") or [], 1)}
        for sg in cap["segments"]:
            for b in sg["beats"]:
                b.setdefault("voice", roles.get(b["id"], "narrator"))
        seg_opts = {sg["id"]: sg for sg in script["segments"]}
        for sg in cap["segments"]:
            if seg_opts.get(sg["id"], {}).get("camera"):
                sg["camera"] = seg_opts[sg["id"]]["camera"]
    except (OSError, KeyError, TypeError):
        pass
    tc.LEAD, tc.BEAT_LEAD, tc.BEAT_TAIL, tc.SEG_GAP = 0.25, 0.06, 0.15, 0.25   # premium pacing
    durations = json.loads((audio_dir / "durations.json").read_text())["seconds"] if audio_dir else {}
    return cap, tc.build_timeline(cap, durations)


def camera_views(tl) -> list[tuple[float, float, float]]:
    """The camera's actual (eased) view per frame, as the premium renderer moves it."""
    cam, views = Camera(), []
    for tgt in camera_targets(tl, FPS):
        views.append(cam.step(tgt, 1 / FPS))
    return views


def view_rect(v) -> tuple[float, float, float, float]:
    cx, cy, s = v
    w, h = APP_W / s, APP_H / s
    return cx - w / 2, cy - h / 2, cx + w / 2, cy + h / 2


def outside(box: dict, rect) -> float:
    """How far (CSS px) a box sticks out of a rectangle; 0 when it fits."""
    x0, y0, x1, y1 = rect
    return max(0.0, x0 - box["x"], y0 - box["y"], box["x"] + box["width"] - x1, box["y"] + box["height"] - y1)


def main(argv: Optional[list[str]] = None) -> int:
    """Audit one capture; return 1 when there are findings, 2 on bad input."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("capture_dir", type=Path)
    ap.add_argument("--audio-dir", type=Path)
    a = ap.parse_args(argv)
    if not (a.capture_dir / "capture.json").exists():
        print(f"no capture.json in {a.capture_dir}", file=sys.stderr)
        return 2
    cap, tl = build_timeline(a.capture_dir, a.audio_dir)
    views = camera_views(tl)
    at = lambda t: views[min(max(int(t * FPS), 0), len(views) - 1)]
    beats = {b["id"]: b for sg in cap["segments"] for b in sg["beats"]}
    timing = {b["id"]: b for b in tl.beats}
    findings = []

    for bid, b in beats.items():
        for text in b.get("alerts") or []:
            findings.append({"beat": bid, "kind": "ALERT", "detail": f"error message on screen: '{text}'"})
        for o in b.get("offscreen") or []:
            findings.append({"beat": bid, "kind": "OFFSCREEN", "detail":
                             f"'{o['text']}' continues {o['hidden']} px below the visible area"})
        for key in ("spotlight", "spotlight_from"):
            box = b.get(key)
            if box and outside(box, (0, 0, APP_W, APP_H)) > MARGIN:
                findings.append({"beat": bid, "kind": "HIGHLIGHT_OFF_PAGE",
                                 "detail": f"{key} sticks out of the page by {outside(box, (0, 0, APP_W, APP_H)):.0f} px"})

    for sp in tl.spots:
        bid = next((x["id"] for x in tl.beats if x["start"] <= sp.t0 <= x["start"] + x["length"]), "?")
        worst = 0.0
        t = sp.t0 + 0.3
        while t <= sp.t1 - 0.1:
            worst = max(worst, outside(sp.box, view_rect(at(t))))
            t += 1 / FPS
        if worst > MARGIN:
            findings.append({"beat": bid, "kind": "HIGHLIGHT_OUT_OF_FRAME",
                             "detail": f"up to {worst:.0f} px of the highlight is outside the camera's framing"})

    for r in tl.ripples:
        bid = next((x["id"] for x in tl.beats if x["start"] <= r.t <= x["start"] + x["length"]), "?")
        x0, y0, x1, y1 = view_rect(at(r.t))
        if not (x0 <= r.p[0] <= x1 and y0 <= r.p[1] <= y1):
            findings.append({"beat": bid, "kind": "CLICK_OUT_OF_FRAME",
                             "detail": f"click at ({r.p[0]:.0f}, {r.p[1]:.0f}) is outside the camera's framing"})

    findings.sort(key=lambda f: (f["beat"], f["kind"]))
    (a.capture_dir / "audit.json").write_text(json.dumps(findings, indent=2))
    for f in findings:
        t = timing.get(f["beat"], {}).get("start")
        when = f"{int(t // 60)}:{t % 60:04.1f}" if t is not None else "?"
        print(f"  {f['beat']:6s} ~{when}  {f['kind']:22s} {f['detail']}")
    print(f"  {len(findings)} finding(s) in {cap['id']}")
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
