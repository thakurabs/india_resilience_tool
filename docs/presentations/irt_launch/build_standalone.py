"""Build a single self-contained HTML presentation from the IRT launch deck files.

Copied from ``irt_101/build_standalone.py``; adds inlining of ``src="assets/..."``
images (PNG, SVG, JPG) as data URIs so slides can carry logos, maps and screenshots.

Reads ``project/deck.json`` (slide order, fonts), ``project/deck.css`` and
``project/slides/<id>.html`` and writes ``irt_launch.html`` next to this script.
The output opens in any browser with no server: arrow keys / space / click to
advance (fragments first, then slides), ``N`` toggles speaker notes, ``F``
toggles fullscreen (the notes panel opens at two-thirds of the screen; drag its top edge to resize), and ``#slide-N`` in the URL jumps to a slide. A progress
slider along the bottom edge moves from left (first slide) to right (last slide);
drag it, or click the bar, to jump to a slide. Elements
carrying ``data-info`` get a clickable (i) button with a popover (standalone only;
the Slides artifact ignores the attribute). Elements carrying ``data-map-key`` open a
two-image popup: ``assets/maps/<key>_hist.png`` + ``<key>_ssp585_late.png`` (metric
maps), or ``<key>_left.png`` + ``<key>_right.png`` with ``data-map-captions="A|B"``
and ``data-map-src`` (comparisons). ``data-chart-key`` opens an SVG from
``assets/charts/``; ``data-chart-src`` can supply its source caption.

Fonts (Inter, Space Grotesk, STIX Two Text; SIL Open Font License) are embedded from
``assets/fonts/`` so the file looks the same offline. If that folder is missing, the
page links Google Fonts instead and falls back to Arial offline.

Usage:
    python3 docs/presentations/irt_launch/build_standalone.py
"""

from __future__ import annotations

import base64
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE / "project"
OUT = HERE / "irt_launch.html"
FONTS = HERE / "assets" / "fonts"

VIEWER_CSS = """
html, body { margin: 0; height: 100%; background: #0B1722; overflow: hidden; }
#stage { position: absolute; left: 0; top: 0; width: 1920px; height: 1080px; transform-origin: 0 0; }
#stage > section { position: absolute; left: 0; top: 0; width: 1920px; height: 1080px; display: none; overflow: hidden; }
#stage > section.active { display: flex; }
section aside { display: none; }
.pnum::after { content: none; }
x-shape { display: block; }
x-shape[kind="arrow-right"] { clip-path: polygon(0 30%, 60% 30%, 60% 0, 100% 50%, 60% 100%, 60% 70%, 0 70%); }
#notes { position: fixed; left: 0; right: 0; bottom: 0; height: 66vh; display: none; flex-direction: column; z-index: 40;
  background: rgba(11, 23, 34, 0.97); color: #E9E4D8; font: 20px/1.55 Inter, Arial, sans-serif; box-sizing: border-box;
  border-top: 1px solid rgba(240, 163, 94, 0.5); }
#notes.show { display: flex; }
#notes-grip { flex: none; height: 22px; cursor: ns-resize; touch-action: none; display: flex; align-items: center; justify-content: center; }
#notes-grip::before { content: ''; width: 72px; height: 6px; border-radius: 3px; background: rgba(233, 228, 216, 0.45); }
#notes-grip:hover::before, #notes.resizing #notes-grip::before { background: #F0A35E; }
#notes-body { flex: 1; overflow: auto; padding: 4px 32px 24px; }
#notes h4 { margin: 0.7em 0 0.2em; font: 700 19px 'Space Grotesk', Arial, sans-serif; color: #F0A35E; }
#notes h4:first-child { margin-top: 0; }
#notes p { margin: 0.3em 0; }
#notes ul, #notes ol { margin: 0.2em 0 0.5em; padding-left: 1.4em; }
#notes li { margin: 0.15em 0; }
#notes b { color: #FFFFFF; }
[data-info] { position: relative; }
.info-btn { position: absolute; top: 10px; right: 10px; width: 36px; height: 36px; border-radius: 50%;
  border: 2px solid currentColor; background: transparent; color: inherit; opacity: 0.75; cursor: pointer;
  font: italic 700 22px/30px Georgia, 'Times New Roman', serif; padding: 0; text-align: center; }
.info-btn:hover, .info-btn[aria-expanded="true"] { opacity: 1; }
.chip .info-btn { color: #44515E; }
.chip-on .info-btn { color: #F0A35E; }
.info-pop { position: absolute; top: calc(100% + 12px); left: 0; width: 520px; z-index: 50; display: none;
  background: #14283A; color: #F5F2EA; border-radius: 14px; padding: 22px 26px; box-shadow: 0 12px 32px rgba(0,0,0,0.25);
  font: 24px/1.45 Inter, Arial, sans-serif; text-align: left; }
.info-pop.align-right { left: auto; right: 0; }
.info-pop.show { display: block; }
.info-pop b { display: block; font-family: 'Space Grotesk', Arial, sans-serif; font-size: 26px; color: #F0A35E; margin-bottom: 8px; }
.info-pop .info-note { display: block; margin-top: 12px; font-size: 20px; color: #C9D3DC; }
.info-pop .info-note a { color: #F0A35E; text-decoration: underline; }
.map-link { cursor: pointer; text-decoration: underline; text-decoration-style: dotted; text-underline-offset: 6px; }
.map-link::after { content: " ↗"; font-size: 0.8em; color: #A8461A; }
[data-goto] { cursor: pointer; }
[data-goto]:hover, [data-goto]:focus-visible { background: #2E6A99 !important; color: #F5F2EA !important; outline: none; }
#goto-back { position: absolute; top: 40px; right: 64px; z-index: 25; display: none; border: 0; border-radius: 999px; padding: 10px 22px;
  background: #2E6A99; color: #F5F2EA; font: 600 24px Inter, Arial, sans-serif; cursor: pointer; box-shadow: 0 4px 14px rgba(20, 40, 58, 0.25); }
#goto-back.show { display: block; }
.compare-btn { align-self: flex-start; font-size: 24px; font-weight: 600; color: #A8461A; text-decoration: none; padding: 8px 20px; border: 2px solid #A8461A; border-radius: 999px; }
.compare-btn:hover, .compare-btn:focus-visible { background: #A8461A; color: #F5F2EA; }
.compare-btn:hover::after, .compare-btn:focus-visible::after { color: #F5F2EA; }
#map-modal { position: fixed; inset: 0; z-index: 100; display: none; background: rgba(11, 23, 34, 0.82); align-items: center; justify-content: center; }
#map-modal.show { display: flex; }
#map-modal .mm-box { background: #F5F2EA; border-radius: 16px; padding: 22px 26px 18px; width: min(96vw, 1700px); max-height: 94vh; box-sizing: border-box; display: flex; flex-direction: column; gap: 12px; font-family: Inter, Arial, sans-serif; color: #14283A; }
#map-modal .mm-head { display: flex; justify-content: space-between; align-items: baseline; gap: 16px; }
#map-modal h3 { margin: 0; font: 700 clamp(18px, 1.6vw, 28px) 'Space Grotesk', Arial, sans-serif; }
#map-modal .mm-close { border: 0; background: transparent; font-size: 34px; line-height: 1; cursor: pointer; color: #14283A; }
#map-modal .mm-maps { display: flex; gap: 18px; min-height: 0; }
#map-modal figure { flex: 1; margin: 0; display: flex; flex-direction: column; gap: 6px; min-width: 0; }
#map-modal figcaption { font: 600 clamp(14px, 1.1vw, 20px) Inter, Arial, sans-serif; color: #A8461A; }
#map-modal img { width: 100%; max-height: 72vh; object-fit: contain; border-radius: 8px; border: 1px solid #D9D2C3; background: #fff; }
#map-modal .mm-legend { display: flex; flex-wrap: wrap; gap: 8px 22px; font-size: clamp(13px, 1vw, 18px); color: #14283A; }
#map-modal .mm-leg-item { display: inline-flex; align-items: center; gap: 8px; }
#map-modal .mm-sw { width: 28px; height: 16px; border-radius: 3px; border: 1px solid rgba(0,0,0,0.15); }
#map-modal .mm-chart { overflow: hidden; display: flex; justify-content: center; border-radius: 8px; border: 1px solid #D9D2C3; background: #FBFAF6; }
#map-modal .mm-chart svg { display: block; width: auto; max-width: 100%; height: 72vh; }
.chart-link { cursor: pointer; position: relative; }
.chart-link::after { content: "\u2197"; position: absolute; top: 10px; right: 14px; font: 600 26px Inter, Arial, sans-serif; color: #A8461A; }
.takeaway.chart-link::after { color: #F0A35E; }
#map-modal .mm-note { font-size: clamp(13px, 1vw, 18px); color: #44515E; }
#map-modal .mm-src { font-size: clamp(12px, 0.9vw, 16px); color: #6B7682; }
#progress { position: absolute; left: 24px; bottom: 22px; width: 1872px; height: 6px; border-radius: 3px; background: rgba(20, 40, 58, 0.12); z-index: 20; cursor: pointer; touch-action: none; }
#progress::before { content: ''; position: absolute; left: -12px; right: -12px; top: -16px; bottom: -14px; }
#progress .pg-label { position: absolute; bottom: 22px; transform: translateX(-50%); padding: 4px 10px; border-radius: 6px; background: #14283A; color: #F5F2EA; font: 600 20px Inter, Arial, sans-serif; white-space: nowrap; opacity: 0; transition: opacity 150ms; pointer-events: none; }
#progress.dragging .pg-label, #progress:hover .pg-label { opacity: 1; }
#progress.dragging .pg-fill, #progress.dragging .pg-knob { transition: none; }
#progress .pg-knob { cursor: grab; }
#progress.dragging .pg-knob { cursor: grabbing; }
#progress .pg-fill { position: absolute; left: 0; top: 0; bottom: 0; width: 0; border-radius: 3px; background: #A8461A; transition: width 600ms cubic-bezier(0.2, 0.7, 0.2, 1); }
#progress .pg-knob { position: absolute; top: 50%; width: 22px; height: 22px; margin: -11px 0 0 -11px; border-radius: 50%; background: #A8461A; box-shadow: 0 0 0 4px rgba(245, 242, 234, 0.9); left: 0; transition: left 600ms cubic-bezier(0.2, 0.7, 0.2, 1); }
#progress.on-dark { background: rgba(245, 242, 234, 0.22); }
#progress.on-dark .pg-fill, #progress.on-dark .pg-knob { background: #F5F2EA; }
#progress.on-dark .pg-knob { box-shadow: 0 0 0 4px rgba(20, 40, 58, 0.35); }
#counter { position: fixed; right: 12px; top: 8px; color: #8FA0B0; font: 14px Inter, Arial, sans-serif; opacity: 0.6; }
"""

VIEWER_JS = """
(function () {
  var slides = Array.prototype.slice.call(document.querySelectorAll('#stage > section'));
  var stage = document.getElementById('stage');
  var notes = document.getElementById('notes');
  var counter = document.getElementById('counter');
  var idx = 0;
  // Notes panel: drag the grip on its top edge to resize (15-95% of the window); the size is remembered.
  var notesGrip = document.createElement('div'); notesGrip.id = 'notes-grip'; notesGrip.title = 'Drag to resize';
  var notesBody = document.createElement('div'); notesBody.id = 'notes-body';
  notes.appendChild(notesGrip); notes.appendChild(notesBody);
  function setNotesFrac(f) {
    f = Math.min(Math.max(f, 0.15), 0.95);
    notes.style.height = (f * 100) + 'vh';
    try { localStorage.setItem('irt101-notes-frac', String(f)); } catch (err) {}
  }
  try { var savedFrac = parseFloat(localStorage.getItem('irt101-notes-frac')); if (savedFrac) setNotesFrac(savedFrac); } catch (err) {}
  var notesDrag = false;
  notesGrip.addEventListener('pointerdown', function (e) {
    e.preventDefault(); e.stopPropagation(); notesDrag = true; notes.classList.add('resizing');
    try { notesGrip.setPointerCapture(e.pointerId); } catch (err) {}
  });
  notesGrip.addEventListener('pointermove', function (e) {
    if (notesDrag) setNotesFrac((window.innerHeight - e.clientY) / window.innerHeight);
  });
  function endNotesDrag(e) {
    if (!notesDrag) return; notesDrag = false; notes.classList.remove('resizing');
    try { notesGrip.releasePointerCapture(e.pointerId); } catch (err) {}
  }
  notesGrip.addEventListener('pointerup', endNotesDrag);
  notesGrip.addEventListener('pointercancel', endNotesDrag);
  // Speaker notes: a small Markdown subset (## headings, - bullets, 1. lists, **bold**, *italic*).
  // Old single-paragraph notes still render as one paragraph.
  function renderNotes(src) {
    function esc(t) { return t.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); }
    function inline(t) { return esc(t).replace(/\\*\\*(.+?)\\*\\*/g, '<b>$1</b>').replace(/\\*(.+?)\\*/g, '<i>$1</i>'); }
    var out = [], para = [], list = null;
    function flush() { if (para.length) { out.push('<p>' + inline(para.join(' ')) + '</p>'); para = []; } }
    function close() { if (list) { out.push('</' + list + '>'); list = null; } }
    src.split('\\n').forEach(function (line) {
      var t = line.trim(), m;
      if (!t) { flush(); close(); return; }
      if ((m = /^#{1,3}\\s+(.*)$/.exec(t))) { flush(); close(); out.push('<h4>' + inline(m[1]) + '</h4>'); return; }
      if ((m = /^[-*]\\s+(.*)$/.exec(t))) { flush(); if (list !== 'ul') { close(); out.push('<ul>'); list = 'ul'; } out.push('<li>' + inline(m[1]) + '</li>'); return; }
      if ((m = /^\\d+\\.\\s+(.*)$/.exec(t))) { flush(); if (list !== 'ol') { close(); out.push('<ol>'); list = 'ol'; } out.push('<li>' + inline(m[1]) + '</li>'); return; }
      close(); para.push(t);
    });
    flush(); close();
    return out.join('');
  }
  var progress = document.createElement('div'); progress.id = 'progress'; progress.setAttribute('aria-hidden', 'true');
  progress.innerHTML = '<div class="pg-fill"></div><div class="pg-knob"></div><div class="pg-label"></div>';
  stage.appendChild(progress);
  function updateProgress() {
    var frac = slides.length > 1 ? idx / (slides.length - 1) : 1;
    progress.querySelector('.pg-fill').style.width = (frac * 100) + '%';
    var knob = progress.querySelector('.pg-knob');
    knob.style.left = (frac * 1872) + 'px';
    var lbl = progress.querySelector('.pg-label'); lbl.style.left = (frac * 1872) + 'px'; lbl.textContent = 'Slide ' + (idx + 1) + ' / ' + slides.length;
    progress.classList.toggle('on-dark', ['dark', 'accent', 'green'].some(function (c) { return slides[idx].classList.contains(c); }));
  }
  function slideAt(clientX) {
    var r = progress.getBoundingClientRect();
    var frac = Math.min(Math.max((clientX - r.left) / r.width, 0), 1);
    return Math.round(frac * (slides.length - 1));
  }
  var dragging = false;
  progress.addEventListener('pointerdown', function (e) {
    e.preventDefault(); e.stopPropagation();
    dragging = true; progress.classList.add('dragging');
    try { progress.setPointerCapture(e.pointerId); } catch (err) {}
    var t = slideAt(e.clientX); if (t !== idx) show(t, false);
  });
  progress.addEventListener('pointermove', function (e) {
    if (!dragging) return;
    var t = slideAt(e.clientX); if (t !== idx) show(t, false);
  });
  function endDrag(e) {
    if (!dragging) return;
    dragging = false; progress.classList.remove('dragging');
    try { progress.releasePointerCapture(e.pointerId); } catch (err) {}
  }
  progress.addEventListener('pointerup', endDrag);
  progress.addEventListener('pointercancel', endDrag);
  progress.addEventListener('click', function (e) { e.stopPropagation(); });
  // Jump links (data-goto="N"): go to slide N, then offer a one-click way back.
  var returnTo = null, gotoNav = false;
  var backBtn = document.createElement('button'); backBtn.id = 'goto-back'; backBtn.type = 'button';
  stage.appendChild(backBtn);
  function gotoSlide(n) { gotoNav = true; show(n, true); gotoNav = false; }   // jumps show the whole slide, reveals included
  backBtn.addEventListener('click', function (e) {
    e.stopPropagation();
    if (returnTo === null) return;
    var r = returnTo; returnTo = null; gotoSlide(r);
  });
  document.querySelectorAll('[data-goto]').forEach(function (el) {
    el.setAttribute('role', 'button'); el.setAttribute('tabindex', '0');
    el.setAttribute('aria-label', 'Go to slide ' + el.getAttribute('data-goto'));
    function go(e) {
      if (e) { e.stopPropagation(); e.preventDefault(); }
      returnTo = idx; gotoSlide(Number(el.getAttribute('data-goto')) - 1);
    }
    el.addEventListener('click', go);
    el.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') go(e); });
  });
  function closeInfo() {
    document.querySelectorAll('.info-pop.show').forEach(function (p) { p.classList.remove('show'); });
    document.querySelectorAll('.info-btn[aria-expanded="true"]').forEach(function (b) { b.setAttribute('aria-expanded', 'false'); });
  }
  var modal = document.createElement('div'); modal.id = 'map-modal'; modal.setAttribute('role', 'dialog'); modal.setAttribute('aria-modal', 'true');
  modal.innerHTML = '<div class="mm-box"><div class="mm-head"><h3></h3><button class="mm-close" type="button" aria-label="Close">\u00d7</button></div>' +
    '<div class="mm-maps"><figure><figcaption>1990\u20132010 \u00b7 Historical baseline</figcaption><img class="mm-hist" alt=""></figure>' +
    '<figure><figcaption>2060\u20132080 \u00b7 SSP5-8.5 (Pessimistic)</figcaption><img class="mm-fut" alt=""></figure></div>' +
    '<div class="mm-chart"></div><div class="mm-legend"></div><p class="mm-note"></p><p class="mm-src">Screenshots from the IRT web app, national view, mean across models, same colour scale in both maps.</p></div>';
  document.body.appendChild(modal);
  function closeMap() { modal.classList.remove('show'); }
  var MAP_CAPS = ['1990\u20132010 \u00b7 Historical baseline', '2060\u20132080 \u00b7 SSP5-8.5 (Pessimistic)'];
  var MAP_SRC = 'Screenshots from the IRT web app, national view, mean across models, same colour scale in both maps.';
  var CHART_SRC = 'Built from IRT data: ensemble median per district (dumbbells) or one dot per model (model charts); SSP5-8.5, 2060\u20132080 vs 1990\u20132010.';
  document.querySelectorAll('[data-chart-key]').forEach(function (el) {
    var key = el.getAttribute('data-chart-key');
    if (!window.IRT_CHARTS || !IRT_CHARTS[key]) return;
    el.classList.add('chart-link'); el.setAttribute('role', 'button'); el.setAttribute('tabindex', '0');
    el.setAttribute('aria-label', (el.getAttribute('data-chart-title') || 'Chart') + ': open figure');
    function openChart(e) {
      if (el.closest('.fragment:not(.visible)')) return;   // still hidden: let the click advance the slide
      if (e) e.stopPropagation();
      modal.querySelector('h3').textContent = el.getAttribute('data-chart-title') || '';
      modal.querySelector('.mm-maps').style.display = 'none';
      var c = modal.querySelector('.mm-chart'); c.innerHTML = IRT_CHARTS[key]; c.style.display = '';
      modal.querySelector('.mm-legend').style.display = 'none';
      var note = el.getAttribute('data-chart-note') || '';
      var np = modal.querySelector('.mm-note'); np.textContent = note; np.style.display = note ? '' : 'none';
      modal.querySelector('.mm-src').textContent = el.getAttribute('data-chart-src') || CHART_SRC;
      modal.classList.add('show');
    }
    el.addEventListener('click', openChart);
    el.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); openChart(e); } });
  });
  modal.addEventListener('click', function (e) { e.stopPropagation(); if (e.target === modal || e.target.closest('.mm-close')) closeMap(); });
  document.querySelectorAll('[data-map-key]').forEach(function (el) {
    var key = el.getAttribute('data-map-key');
    if (!window.IRT_MAPS || !IRT_MAPS[key]) { el.classList.remove('map-link'); return; }
    el.setAttribute('role', 'button'); el.setAttribute('tabindex', '0');
    function open(e) {
      if (e) e.stopPropagation();
      var t = el.getAttribute('data-map-title') || el.textContent;
      modal.querySelector('h3').textContent = t;
      var h = modal.querySelector('.mm-hist'), f = modal.querySelector('.mm-fut');
      var single = !IRT_MAPS[key].fut;
      var caps = (el.getAttribute('data-map-captions') || '').split('|');
      if (single) caps = [caps[0] || '', ''];
      else if (caps.length !== 2) caps = MAP_CAPS;
      var fc = modal.querySelectorAll('.mm-maps figcaption');
      fc[0].textContent = caps[0]; fc[1].textContent = caps[1];
      h.src = IRT_MAPS[key].hist; h.alt = t + ', ' + caps[0];
      if (single) { f.removeAttribute('src'); f.alt = ''; } else { f.src = IRT_MAPS[key].fut; f.alt = t + ', ' + caps[1]; }
      f.closest('figure').style.display = single ? 'none' : '';
      var lg = modal.querySelector('.mm-legend'); lg.innerHTML = '';
      var legSpec = (el.getAttribute('data-map-legend') || '').split(';').filter(Boolean);
      legSpec.forEach(function (it) { var pr = it.split('|'); var item = document.createElement('span'); item.className = 'mm-leg-item';
        var sw = document.createElement('span'); sw.className = 'mm-sw'; sw.style.background = pr[0]; item.appendChild(sw);
        item.appendChild(document.createTextNode(pr[1])); lg.appendChild(item); });
      lg.style.display = legSpec.length ? '' : 'none';
      var note = el.getAttribute('data-map-note') || '';
      var np = modal.querySelector('.mm-note'); np.textContent = note; np.style.display = note ? '' : 'none';
      modal.querySelector('.mm-maps').style.display = '';
      modal.querySelector('.mm-chart').style.display = 'none';
      modal.querySelector('.mm-src').textContent = el.getAttribute('data-map-src') || MAP_SRC;
      modal.classList.add('show');
    }
    el.addEventListener('click', open);
    el.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(e); } });
  });
  document.querySelectorAll('[data-info]').forEach(function (el, n) {
    var btn = document.createElement('button');
    btn.className = 'info-btn'; btn.type = 'button'; btn.textContent = 'i';
    btn.setAttribute('aria-label', 'More about ' + (el.getAttribute('data-info-title') || 'this item'));
    btn.setAttribute('aria-expanded', 'false');
    var pop = document.createElement('div');
    pop.className = 'info-pop'; pop.id = 'info-pop-' + n; pop.setAttribute('role', 'note');
    btn.setAttribute('aria-controls', pop.id);
    var t = document.createElement('b'); t.textContent = el.getAttribute('data-info-title') || '';
    pop.appendChild(t);
    pop.appendChild(document.createTextNode(el.getAttribute('data-info')));
    var srcs = (el.getAttribute('data-info-sources') || '').split(';').filter(Boolean);
    if (srcs.length) {
      var nt = document.createElement('span'); nt.className = 'info-note';
      nt.appendChild(document.createTextNode('Source: '));
      srcs.forEach(function (sv, k) {
        var parts = sv.split('|');
        if (k) nt.appendChild(document.createTextNode(' · '));
        var a = document.createElement('a'); a.textContent = parts[0];
        a.href = parts[1]; a.target = '_blank'; a.rel = 'noopener noreferrer';
        nt.appendChild(a);
      });
      pop.appendChild(nt);
    }
    el.appendChild(btn); el.appendChild(pop);
    btn.addEventListener('click', function (e) {
      e.stopPropagation();
      var open = pop.classList.contains('show');
      closeInfo();
      if (!open) {
        pop.classList.toggle('align-right', el.offsetLeft + 520 > 1792);
        pop.classList.add('show'); btn.setAttribute('aria-expanded', 'true');
      }
    });
    pop.addEventListener('click', function (e) { e.stopPropagation(); });
  });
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
    closeInfo();
    if (typeof closeMap === 'function') closeMap();
    idx = Math.max(0, Math.min(slides.length - 1, i));
    if (!gotoNav) returnTo = null;
    if (returnTo !== null && returnTo !== idx) { backBtn.textContent = '\u21a9 Back to slide ' + (returnTo + 1); backBtn.classList.add('show'); }
    else backBtn.classList.remove('show');
    slides.forEach(function (s, j) { s.classList.toggle('active', j === idx); });
    var s = slides[idx];
    s.querySelectorAll('.fragment').forEach(function (el) {
      el.classList.toggle('visible', !!revealAll);
      el.classList.remove('current-fragment');
    });
    var a = s.querySelector('aside');
    notesBody.innerHTML = a ? renderNotes(a.textContent) : '';
    notesBody.scrollTop = 0;
    counter.textContent = (idx + 1) + ' / ' + slides.length;
    updateProgress();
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
    var mm = document.getElementById('map-modal');
    if (mm && mm.classList.contains('show')) { if (e.key === 'Escape') mm.classList.remove('show'); return; }
    if (e.target && e.target.closest && e.target.closest('[data-map-key],[data-chart-key],[data-goto],#goto-back') && (e.key === 'Enter' || e.key === ' ')) return;
    if (['ArrowRight', 'ArrowDown', 'PageDown', ' ', 'Enter'].indexOf(e.key) >= 0) { e.preventDefault(); next(); }
    else if (['ArrowLeft', 'ArrowUp', 'PageUp', 'Backspace'].indexOf(e.key) >= 0) { e.preventDefault(); prev(); }
    else if (e.key === 'Escape') closeInfo();
    else if (e.key === 'Home') show(0, false);
    else if (e.key === 'End') show(slides.length - 1, false);
    else if (e.key === 'n' || e.key === 'N') notes.classList.toggle('show');
    else if (e.key === 'f' || e.key === 'F') {
      if (document.fullscreenElement) document.exitFullscreen(); else document.documentElement.requestFullscreen();
    }
  });
  document.querySelectorAll('#stage a[href^="http"]').forEach(function (a) { a.target = '_blank'; a.rel = 'noopener noreferrer'; });
  document.addEventListener('click', function (e) {
    if (e.target.closest('#notes')) return;
    if (e.target.closest('#progress')) return;
    if (e.target.closest('a')) return;
    if (e.target.closest('.no-advance')) return;   // e.g. the launch stage: a near-miss on the button must not change slide
    if (document.querySelector('.info-pop.show')) { closeInfo(); return; }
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


def embedded_fonts_css() -> str:
    """Return ``assets/fonts/fonts.css`` with each ``.woff2`` inlined as a data URI.

    Returns an empty string when the fonts folder is absent, in which case the
    page falls back to linking Google Fonts (online only).

    Raises:
        FileNotFoundError: if fonts.css names a font file that is missing.
    """
    css_path = FONTS / "fonts.css"
    if not css_path.exists():
        return ""
    css = css_path.read_text(encoding="utf-8")

    def inline(match: re.Match) -> str:
        font = FONTS / match.group(1)
        if not font.exists():
            raise FileNotFoundError(f"Font listed in fonts.css is missing: {font}")
        b64 = base64.b64encode(font.read_bytes()).decode("ascii")
        return f"url(data:font/woff2;base64,{b64}) format('woff2')"

    return re.sub(r"url\(([^)]+\.woff2)\)\s*format\('woff2'\)", inline, css)


MIME = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".svg": "image/svg+xml"}


def inline_assets(html: str) -> str:
    """Replace ``src="assets/<path>"`` with a base64 data URI of that file.

    Raises:
        FileNotFoundError: if a referenced asset does not exist.
    """
    def repl(m: re.Match) -> str:
        rel = m.group(1)
        f = HERE / rel
        if not f.exists():
            raise FileNotFoundError(f"Slide references a missing asset: {f}")
        mime = MIME.get(f.suffix.lower(), "application/octet-stream")
        return f'src="data:{mime};base64,{base64.b64encode(f.read_bytes()).decode("ascii")}"'

    return re.sub(r'src="(assets/[^"]+)"', repl, html)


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
        sections.append(inline_assets(path.read_text(encoding="utf-8").strip()))
    maps = {}
    maps_dir = HERE / "assets" / "maps"
    if maps_dir.is_dir():
        for png in sorted(maps_dir.glob("*_hist.png")):
            key = png.name[: -len("_hist.png")]
            fut = maps_dir / f"{key}_ssp585_late.png"
            if fut.exists():
                maps[key] = {
                    "hist": "data:image/png;base64," + base64.b64encode(png.read_bytes()).decode("ascii"),
                    "fut": "data:image/png;base64," + base64.b64encode(fut.read_bytes()).decode("ascii"),
                }
        # Generic left/right comparison pairs (e.g. coastal_left.png + coastal_right.png);
        # captions and source line come from the slide's data-map-captions / data-map-src.
        for png in sorted(maps_dir.glob("*_left.png")):
            key = png.name[: -len("_left.png")]
            right = maps_dir / f"{key}_right.png"
            if right.exists() and key not in maps:
                maps[key] = {
                    "hist": "data:image/png;base64," + base64.b64encode(png.read_bytes()).decode("ascii"),
                    "fut": "data:image/png;base64," + base64.b64encode(right.read_bytes()).decode("ascii"),
                }
        # Single screenshots (e.g. filters_single.png): one image, caption from data-map-captions.
        for png in sorted(maps_dir.glob("*_single.png")):
            key = png.name[: -len("_single.png")]
            if key not in maps:
                maps[key] = {"hist": "data:image/png;base64," + base64.b64encode(png.read_bytes()).decode("ascii"), "fut": ""}
    maps_json = json.dumps(maps)
    charts = {}
    charts_dir = HERE / "assets" / "charts"
    if charts_dir.is_dir():
        for svg in sorted(charts_dir.glob("*.svg")):
            charts[svg.stem] = svg.read_text(encoding="utf-8")
    charts_json = json.dumps(charts)
    font_css = embedded_fonts_css()
    font_links = "" if font_css else "\n".join(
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
{font_css}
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
var IRT_MAPS = {maps_json};
var IRT_CHARTS = {charts_json};
</script>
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
