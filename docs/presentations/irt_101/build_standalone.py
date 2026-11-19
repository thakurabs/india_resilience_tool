"""Build a single self-contained HTML presentation from the IRT 101 deck files.

Reads ``project/deck.json`` (slide order, fonts), ``project/deck.css`` and
``project/slides/<id>.html`` and writes ``irt_101.html`` next to this script.
The output opens in any browser with no server: arrow keys / space / click to
advance (fragments first, then slides), ``N`` toggles speaker notes, ``F``
toggles fullscreen, and ``#slide-N`` in the URL jumps to a slide.

Fonts load from Google Fonts when online; offline they fall back to Arial.

Usage:
    python3 docs/presentations/irt_101/build_standalone.py
"""

from __future__ import annotations

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE / "project"
OUT = HERE / "irt_101.html"

VIEWER_CSS = """
html, body { margin: 0; height: 100%; background: #0B1722; overflow: hidden; }
#stage { position: absolute; left: 0; top: 0; width: 1920px; height: 1080px; transform-origin: 0 0; }
#stage > section { position: absolute; left: 0; top: 0; width: 1920px; height: 1080px; display: none; overflow: hidden; }
#stage > section.active { display: flex; }
section aside { display: none; }
.pnum::after { content: none; }
x-shape { display: block; }
x-shape[kind="arrow-right"] { clip-path: polygon(0 30%, 60% 30%, 60% 0, 100% 50%, 60% 100%, 60% 70%, 0 70%); }
#notes { position: fixed; left: 0; right: 0; bottom: 0; max-height: 35vh; overflow: auto; display: none;
  background: rgba(11, 23, 34, 0.94); color: #E9E4D8; font: 18px/1.5 Inter, Arial, sans-serif; padding: 16px 24px; box-sizing: border-box; }
#notes.show { display: block; }
#counter { position: fixed; right: 12px; top: 8px; color: #8FA0B0; font: 14px Inter, Arial, sans-serif; opacity: 0.6; }
"""

VIEWER_JS = """
(function () {
  var slides = Array.prototype.slice.call(document.querySelectorAll('#stage > section'));
  var stage = document.getElementById('stage');
  var notes = document.getElementById('notes');
  var counter = document.getElementById('counter');
  var idx = 0;
  slides.forEach(function (s, i) {
    s.querySelectorAll('.pnum').forEach(function (p) { p.textContent = String(i + 1); });
  });
  function fit() {
    var k = Math.min(window.innerWidth / 1920, window.innerHeight / 1080);
    stage.style.transform = 'translate(' + (window.innerWidth - 1920 * k) / 2 + 'px,' +
      (window.innerHeight - 1080 * k) / 2 + 'px) scale(' + k + ')';
  }
  function frags(s) {
    var f = Array.prototype.slice.call(s.querySelectorAll('.fragment'));
    var groups = {};
    f.forEach(function (el, i) {
      var k = el.hasAttribute('data-fragment-index') ? Number(el.getAttribute('data-fragment-index')) : 1000 + i;
      (groups[k] = groups[k] || []).push(el);
    });
    return Object.keys(groups).map(Number).sort(function (a, b) { return a - b; }).map(function (k) { return groups[k]; });
  }
  function show(i, revealAll) {
    idx = Math.max(0, Math.min(slides.length - 1, i));
    slides.forEach(function (s, j) { s.classList.toggle('active', j === idx); });
    var s = slides[idx];
    s.querySelectorAll('.fragment').forEach(function (el) {
      el.classList.toggle('visible', !!revealAll);
      el.classList.remove('current-fragment');
    });
    var a = s.querySelector('aside');
    notes.textContent = a ? a.textContent : '';
    counter.textContent = (idx + 1) + ' / ' + slides.length;
    if (location.hash !== '#slide-' + (idx + 1)) history.replaceState(null, '', '#slide-' + (idx + 1));
  }
  function next() {
    var g = frags(slides[idx]);
    for (var i = 0; i < g.length; i++) {
      if (!g[i][0].classList.contains('visible')) {
        slides[idx].querySelectorAll('.current-fragment').forEach(function (el) { el.classList.remove('current-fragment'); });
        g[i].forEach(function (el) { el.classList.add('visible', 'current-fragment'); });
        return;
      }
    }
    if (idx < slides.length - 1) show(idx + 1, false);
  }
  function prev() {
    var g = frags(slides[idx]);
    for (var i = g.length - 1; i >= 0; i--) {
      if (g[i][0].classList.contains('visible')) {
        g[i].forEach(function (el) { el.classList.remove('visible', 'current-fragment'); });
        return;
      }
    }
    if (idx > 0) show(idx - 1, true);
  }
  document.addEventListener('keydown', function (e) {
    if (['ArrowRight', 'ArrowDown', 'PageDown', ' ', 'Enter'].indexOf(e.key) >= 0) { e.preventDefault(); next(); }
    else if (['ArrowLeft', 'ArrowUp', 'PageUp', 'Backspace'].indexOf(e.key) >= 0) { e.preventDefault(); prev(); }
    else if (e.key === 'Home') show(0, false);
    else if (e.key === 'End') show(slides.length - 1, false);
    else if (e.key === 'n' || e.key === 'N') notes.classList.toggle('show');
    else if (e.key === 'f' || e.key === 'F') {
      if (document.fullscreenElement) document.exitFullscreen(); else document.documentElement.requestFullscreen();
    }
  });
  document.addEventListener('click', function (e) {
    if (e.target.closest('#notes')) return;
    if (e.clientX < window.innerWidth / 4) prev(); else next();
  });
  window.addEventListener('resize', fit);
  window.addEventListener('hashchange', function () {
    var m = /^#slide-(\\d+)$/.exec(location.hash);
    if (m && Number(m[1]) - 1 !== idx) show(Number(m[1]) - 1, false);
  });
  fit();
  var m = /^#slide-(\\d+)$/.exec(location.hash);
  show(m ? Number(m[1]) - 1 : 0, false);
})();
"""


def build() -> Path:
    """Assemble the standalone HTML file and return its path.

    Raises:
        FileNotFoundError: if the deck index, stylesheet or a listed slide is missing.
    """
    deck = json.loads((PROJECT / "deck.json").read_text(encoding="utf-8"))
    css = (PROJECT / "deck.css").read_text(encoding="utf-8")
    sections = []
    for slide_id in deck["order"]:
        path = PROJECT / "slides" / f"{slide_id}.html"
        if not path.exists():
            raise FileNotFoundError(f"Slide listed in deck.json order is missing: {path}")
        sections.append(path.read_text(encoding="utf-8").strip())
    font_links = "\n".join(
        f'<link rel="stylesheet" href="{face["href"]}">'
        for face in deck.get("faces", {}).values()
        if face.get("href")
    )
    title = deck.get("title", "Presentation")
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<!-- Generated by build_standalone.py from project/; edit the slide files, not this file. -->
{font_links}
<style>
{css}
{VIEWER_CSS}
</style>
</head>
<body>
<div id="stage">
{chr(10).join(sections)}
</div>
<div id="notes"></div>
<div id="counter"></div>
<script>
{VIEWER_JS}
</script>
</body>
</html>
"""
    OUT.write_text(html, encoding="utf-8")
    return OUT


if __name__ == "__main__":
    out = build()
    print(f"Wrote {out} ({out.stat().st_size:,} bytes)")
