// Tutorial recorder, browser half (CHG-1123).
//
// Plays one docs/tutorials/<id>/script.yaml against the live app and captures a sharp
// screenshot of every settled state, plus the on-screen box of every target, into
// <out>/capture.json. It doesn't record video: tutorial_compose.py turns the
// capture into the final video (pointer motion, click ripples, highlights, zooms,
// crossfades, and narration timing). This design is deliberate: the WSL browser
// renders WebGL on the CPU (SwiftShader/llvmpipe, measured at 1-7 fps), too slow for
// live capture, but it produces perfectly sharp settled states.
//
// Usage:
//   node qa/harness/tutorial-recorder.mjs docs/tutorials/01_first_three_minutes/script.yaml [--out DIR] [--keep-going]
//
// Every take starts from a fresh page with the saved QA session. Scripts are segments of
// beats (one spoken sentence each, with its own highlight, actions and expect checks).
// A failed check stops the take at the end of its segment unless --keep-going.

import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync, existsSync, readFileSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { withSession, APP_URL } from './lib/session.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, '..', '..');
const VIEWPORT = { width: 1920, height: 1080 };
const DPR = 2; // 3840x2160 screenshots: zoom-ins crop from these and stay sharp
const SETTLE_MS = 1100;

// Map places used by `{ map: "<name>" }` targets. A target may also carry `lnglat`.
const GAZETTEER = {
  Nagpur: [79.0882, 21.1458],
  Pune: [73.8567, 18.5204],
  Dharwad: [75.0078, 15.4589],
  Bengaluru: [77.5946, 12.9716],
  Mysuru: [76.6394, 12.2958],
  Jaipur: [75.7873, 26.9124],
};

// ---------- args ----------
const argv = process.argv.slice(2);
const scriptPath = argv.find((a) => !a.startsWith('--'));
if (!scriptPath) {
  console.error('usage: node qa/harness/tutorial-recorder.mjs <script.yaml> [--out DIR] [--keep-going]');
  process.exit(2);
}
const keepGoing = argv.includes('--keep-going');
const outIdx = argv.indexOf('--out');

/**
 * Load a YAML script through PyYAML (already present for the repo's tooling), so the
 * harness needs no new Node dependency.
 * @param {string} p
 * @returns {any}
 */
function loadYaml(p) {
  const json = execFileSync('python3', ['-c',
    'import sys,json,yaml; print(json.dumps(yaml.safe_load(open(sys.argv[1], encoding="utf-8"))))', p],
  { encoding: 'utf-8' });
  return JSON.parse(json);
}

// {stamp} in any script string becomes the take's date and time ("13 Dec 08:14"), so a name typed
// into the app is unique per take (the app refuses a second saved analysis with the same name).
const TAKE_STAMP = (() => {
  const d = new Date();
  const mon = d.toLocaleString('en-GB', { month: 'short' });
  return `${d.getDate()} ${mon} ${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
})();
const fillStamp = (v) => (typeof v === 'string' ? v.replaceAll('{stamp}', TAKE_STAMP)
  : Array.isArray(v) ? v.map(fillStamp)
  : v && typeof v === 'object' ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, fillStamp(x)])) : v);
const script = fillStamp(loadYaml(resolve(scriptPath)));
const stamp = new Date().toISOString().replace(/[:.]/g, '-');
const OUT = outIdx >= 0 ? resolve(argv[outIdx + 1]) : join(REPO, 'qa', 'runs', `${stamp}_tutorial-${script.id}`);
const SHOTS = join(OUT, 'shots');
mkdirSync(SHOTS, { recursive: true });

// ---------- capture state ----------
const capture = {
  script: resolve(scriptPath),
  id: script.id,
  title: script.title,
  captured: new Date().toISOString(),
  app: APP_URL,
  viewport: VIEWPORT,
  dpr: DPR,
  intro: null,
  setup_shot: null,
  segments: [],
  failures: [],
};
let shotN = 0;

/**
 * Close the feedback pop-up (and, unless tour=false, the Quick Guide tour) if showing.
 * The feedback pop-up appears on its own, so shot() calls this with tour=false.
 * @param {import('playwright').Page} page
 */
async function dismissOverlays(page, { tour = true } = {}) {
  for (const name of tour ? [/^Skip for now$/, /^Skip tour$/] : [/^Skip for now$/]) {
    const b = page.getByRole('button', { name }).first();
    if ((await b.count()) && (await b.isVisible().catch(() => false))) {
      await b.click().catch(() => {});
      await page.waitForTimeout(400);
    }
  }
}

/**
 * Take a full-viewport screenshot (at DPR 2) and return its file name.
 * @param {import('playwright').Page} page
 * @param {string} tag
 * @param {{ dismiss?: boolean }} [opts]
 */
async function shot(page, tag, { dismiss = true } = {}) {
  // Only the feedback pop-up is auto-dismissed here; the Quick Guide is closed by script actions.
  if (dismiss) await dismissOverlays(page, { tour: false });
  shotN += 1;
  const name = `${String(shotN).padStart(4, '0')}_${tag.replace(/[^\w-]+/g, '_').slice(0, 40)}.png`;
  // SwiftShader at 2x occasionally refuses a capture mid-render ("Unable to capture
  // screenshot"); wait and retry before giving up.
  for (let attempt = 1; ; attempt += 1) {
    try {
      await page.screenshot({ path: join(SHOTS, name) });
      return name;
    } catch (e) {
      if (attempt >= 4) throw e;
      await page.waitForTimeout(1500 * attempt);
    }
  }
}

/**
 * Turn a script target into a Playwright locator, or a fixed point for map targets.
 * @param {import('playwright').Page} page
 * @param {any} t
 * @returns {Promise<{ locator?: import('playwright').Locator, box: {x:number,y:number,width:number,height:number} }>}
 */
async function resolveTarget(page, t) {
  if (!t) throw new Error('action has no target');
  if (t.map) {
    const lnglat = t.lnglat || GAZETTEER[t.map];
    if (!lnglat) throw new Error(`no coordinates for map place "${t.map}" (add lnglat)`);
    const p = await page.evaluate((ll) => {
      const m = window.__debugMap;
      if (!m) return null;
      const pt = m.project(ll);
      const r = m.getCanvas().getBoundingClientRect();
      return { x: r.left + pt.x, y: r.top + pt.y };
    }, lnglat);
    if (!p) throw new Error('map instance (window.__debugMap) not available');
    return { box: { x: p.x - 4, y: p.y - 4, width: 8, height: 8 } };
  }
  let loc;
  if (t.role) {
    loc = page.getByRole(t.role, { name: t.name, exact: !!t.exact });
    // Scope to an open dialog when one exists; otherwise the last visible match is used,
    // which is the dialog's copy because dialogs render last in the DOM.
    if (t.within === 'dialog' && (await page.getByRole('dialog').count())) {
      loc = page.getByRole('dialog').getByRole(t.role, { name: t.name, exact: !!t.exact });
    }
  } else if (t.label) {
    // A list of labels means "whichever is present" (toggles that rename themselves).
    const labels = Array.isArray(t.label) ? t.label : [t.label];
    loc = null;
    for (const l of labels) {
      const c = page.locator(`[aria-label="${l.replace(/"/g, '\\"')}"]`);
      if (await c.count()) { loc = c; break; }
    }
    if (!loc) throw new Error(`target not found: ${JSON.stringify(t)}`);
  }
  else if (t.text) loc = page.getByText(t.text, { exact: true });
  else if (t.contains) loc = page.getByText(t.contains, { exact: false });
  else if (t.placeholder) loc = page.getByPlaceholder(t.placeholder);
  else if (t.label_text) loc = page.getByLabel(t.label_text);
  else if (t.css) loc = page.locator(t.css);
  else throw new Error(`unsupported target ${JSON.stringify(t)}`);
  // Prefer the last visible match: panels and dialogs render later in the DOM.
  const n = await loc.count();
  let chosen = null;
  for (let i = n - 1; i >= 0; i -= 1) {
    const c = loc.nth(i);
    if (await c.isVisible().catch(() => false)) { chosen = c; break; }
  }
  if (!chosen) {
    if (n) { chosen = loc.first(); await chosen.scrollIntoViewIfNeeded({ timeout: 3000 }).catch(() => {}); }
    else throw new Error(`target not found: ${JSON.stringify(t)}`);
  }
  let box = await chosen.boundingBox();
  if (!box) throw new Error(`target has no box: ${JSON.stringify(t)}`);
  if (t.grow) {
    // Grow to the enclosing panel: the nearest ancestor at least 6x the target's area
    // (capped at 60% of the viewport), so a highlight outlines the panel, not its heading.
    // grow: 'tall' keeps climbing until the ancestor is at least 60% of the viewport height (sidebars).
    box = await chosen.evaluate((el, [vp, mode]) => {
      const r0 = el.getBoundingClientRect();
      const a0 = Math.max(1, r0.width * r0.height);
      let best = r0;
      for (let n = el.parentElement; n && n !== document.body; n = n.parentElement) {
        const r = n.getBoundingClientRect();
        const a = r.width * r.height;
        if (a > vp.width * vp.height * 0.6) break;
        best = r;
        if (mode === 'tall' ? r.height >= vp.height * 0.6 : a >= a0 * 6) break;
      }
      return { x: best.x, y: best.y, width: best.width, height: best.height };
    }, [VIEWPORT, t.grow]);
  }
  if (t.parent) {
    // Box of the Nth ancestor (e.g. the strip that holds one legend swatch).
    box = await chosen.evaluate((el, n) => {
      let e = el;
      for (let i = 0; i < n && e.parentElement; i += 1) e = e.parentElement;
      const r = e.getBoundingClientRect();
      return { x: r.x, y: r.y, width: r.width, height: r.height };
    }, t.parent);
  }
  if (t.expand) {
    // Padding in CSS px: [top, right, bottom, left], e.g. to take in tick labels above a colour bar.
    const [top, right, bottom, left] = t.expand;
    box = { x: box.x - left, y: box.y - top, width: box.width + left + right, height: box.height + top + bottom };
  }
  return { locator: chosen, box };
}

const centre = (b) => ({ x: b.x + b.width / 2, y: b.y + b.height / 2 });

/**
 * Pointer click at a target, recording a `click` event with its box and the settled screenshot.
 */
async function clickAt(page, seg, t, { settle = SETTLE_MS, tag = 'click', point = null } = {}) {
  const { box } = await resolveTarget(page, t);
  const c = point || centre(box);
  await page.mouse.move(c.x, c.y, { steps: 4 });
  await page.mouse.click(c.x, c.y);
  await page.waitForTimeout(settle);
  seg.events.push({ kind: 'click', box, point: c, shot: await shot(page, tag) });
  if (t && !t.map) (seg._check = seg._check || []).push(t);   // checked at the end of the beat
}

/**
 * Visibility audit (2026-12-13): after a click or scroll, find the section around the point (the
 * nearest ancestor clearly larger than the clicked element) and check that it fits inside its
 * scrolling panel and the window. A section that continues below the visible area means viewers
 * would not see what the narration talks about (video 2: Scenario comparison opened off-screen).
 * Findings go to beat.offscreen and capture.offscreen; they are warnings, not failures.
 */
async function checkOffscreen(page, beat, point, label) {
  const r = await page.evaluate(({ x, y }) => {
    let el = document.elementFromPoint(x, y);
    if (!el || el.tagName === 'CANVAS') return null;
    const r0 = el.getBoundingClientRect();
    let card = null;
    for (let n = el.parentElement; n && n !== document.body; n = n.parentElement) {
      const rr = n.getBoundingClientRect();
      if (rr.height >= Math.max(60, r0.height * 2.5) && rr.width >= r0.width * 0.8) { card = n; break; }
    }
    if (!card) return null;
    let scroller = null;
    for (let n = card.parentElement; n && n !== document.body; n = n.parentElement) {
      const st = getComputedStyle(n);
      if (/(auto|scroll)/.test(st.overflowY) && n.scrollHeight > n.clientHeight + 4) { scroller = n; break; }
    }
    const cr = card.getBoundingClientRect();
    const bottom = scroller ? Math.min(scroller.getBoundingClientRect().bottom, innerHeight) : innerHeight;
    return { hidden: Math.round(cr.bottom - bottom), card: { x: cr.x, y: cr.y, width: cr.width, height: cr.height },
             visible_bottom: Math.round(bottom), text: (card.innerText || '').trim().split('\n')[0].slice(0, 60) };
  }, point).catch(() => null);
  if (r && r.hidden > 24) {
    beat.offscreen = beat.offscreen || [];
    beat.offscreen.push({ target: label, ...r });
  }
}

/** Locate an option in an open listbox by exact (then partial) text. */
async function findOption(page, text) {
  const items = page.locator('li[role="option"]');
  const n = await items.count();
  let partial = null;
  for (let i = 0; i < n; i += 1) {
    const s = (await items.nth(i).innerText()).trim().replace(/\s+/g, ' ');
    if (s === text) return items.nth(i);
    if (!partial && s.includes(text)) partial = items.nth(i);
  }
  if (partial) return partial;
  throw new Error(`option "${text}" not in list`);
}

async function listOpen(page) { return (await page.locator('li[role="option"]').count()) > 0; }

// In-flight data requests (fetch/XHR) on the recorded page, counted by trackRequests().
let inflight = 0;

/** Count the page's fetch/XHR requests so settleMap() can tell when data has stopped arriving. */
function trackRequests(page) {
  const isData = (r) => ['fetch', 'xhr'].includes(r.resourceType());
  page.on('request', (r) => { if (isData(r)) inflight += 1; });
  const done = (r) => { if (isData(r)) inflight = Math.max(0, inflight - 1); };
  page.on('requestfinished', done);
  page.on('requestfailed', done);
}

/**
 * Wait until the map has finished redrawing after a change: no data request in flight for
 * 0.5 s, then no map render for 0.8 s (capped at `cap` ms overall). A choice such as a new
 * metric recolours districts in pieces as their values arrive; the software-rendered map
 * takes seconds, and a screenshot taken too early shows a half-coloured map (CHG-1163).
 * @param {import('playwright').Page} page
 * @param {number} [cap]
 */
async function settleMap(page, cap = 8000) {
  const t0 = Date.now();
  let quietSince = null;
  while (Date.now() - t0 < cap) {
    if (inflight === 0) {
      quietSince ??= Date.now();
      if (Date.now() - quietSince >= 500) break;
    } else quietSince = null;
    await page.waitForTimeout(100);
  }
  const left = Math.max(0, cap - (Date.now() - t0));
  await page.evaluate((ms) => new Promise((res) => {
    const m = window.__debugMap;
    if (!m) return res();
    let t;
    const finish = () => { clearTimeout(t); clearTimeout(stop); m.off('render', kick); res(); };
    const kick = () => { clearTimeout(t); t = setTimeout(finish, 800); };
    const stop = setTimeout(finish, ms);
    m.on('render', kick);
    kick();
  }), left).catch(() => {});
}

async function pickOptions(page, seg, a, options) {
  if (!(await listOpen(page))) await clickAt(page, seg, a.target, { settle: 700, tag: 'open-list' });
  for (const o of options) {
    const opt = await findOption(page, o);
    await opt.scrollIntoViewIfNeeded().catch(() => {});
    const box = await opt.boundingBox();
    const c = centre(box);
    await page.mouse.move(c.x, c.y, { steps: 4 });
    await page.mouse.click(c.x, c.y);
    await page.waitForTimeout(700);
    await settleMap(page);
    seg.events.push({ kind: 'click', box, point: c, shot: await shot(page, `opt-${o}`) });
  }
  if (a.close_after && (await listOpen(page))) await clickAt(page, seg, a.target, { settle: 900, tag: 'close-list' });
}

/**
 * Open the right-hand results panel if it is collapsed, then choose a tab.
 * The panel header is a div labelled "Expand resilience profile panel"; its chevron sits at the right end.
 */
async function openRightPanel(page, seg, tab) {
  const head = page.locator('[aria-label="Expand resilience profile panel"]').first();
  if ((await head.count()) && (await head.isVisible().catch(() => false))) {
    const box = await head.boundingBox();
    const p = { x: box.x + box.width - 22, y: box.y + box.height / 2 };
    await page.mouse.move(p.x, p.y, { steps: 4 });
    await page.mouse.click(p.x, p.y);
    await page.waitForTimeout(1500);
    seg.events.push({ kind: 'click', box: { x: p.x - 12, y: p.y - 12, width: 24, height: 24 }, point: p, shot: await shot(page, 'panel-open') });
  }
  if (tab) {
    const loc = page.getByText(tab, { exact: true });
    const n = await loc.count();
    let target = null;
    for (let i = n - 1; i >= 0; i -= 1) {
      const c = loc.nth(i);
      const b = await c.boundingBox();
      if (b && b.x > VIEWPORT.width * 0.55 && b.y < 140) { target = c; break; }
    }
    if (!target) target = loc.last();
    const box = await target.boundingBox();
    const c = centre(box);
    await page.mouse.move(c.x, c.y, { steps: 4 });
    await page.mouse.click(c.x, c.y);
    await page.waitForTimeout(1800);
    seg.events.push({ kind: 'click', box, point: c, shot: await shot(page, `tab-${tab}`) });
  }
}

/**
 * Run one script action, appending timeline events to `seg`.
 * @param {import('playwright').Page} page
 * @param {any} seg
 * @param {any} a
 */
async function runAction(page, seg, a) {
  // Conditional actions, for toggles: skip unless (or if) some text is on screen.
  const shows = async (text) => {
    const loc = page.getByText(text, { exact: true });
    const n = await loc.count();
    for (let i = 0; i < n; i += 1) if (await loc.nth(i).isVisible().catch(() => false)) return true;
    return false;
  };
  if (a.unless_visible && (await shows(a.unless_visible))) return;
  if (a.if_visible && !(await shows(a.if_visible))) return;
  switch (a.do) {
    case 'goto':
      await page.goto(new URL(a.url, APP_URL).href, { waitUntil: 'domcontentloaded' });
      await page.waitForLoadState('networkidle', { timeout: 30000 }).catch(() => {});
      await page.waitForTimeout(3500);
      return;
    case 'dismiss_overlays':
      await dismissOverlays(page);
      await page.keyboard.press('Escape').catch(() => {});
      await page.waitForTimeout(500);
      if (seg) seg.events.push({ kind: 'state', shot: await shot(page, 'dismiss') });
      return;
    case 'click': {
      try {
        await clickAt(page, seg, a.target);
      } catch (e) {
        if (a.optional) return;
        throw e;
      }
      return;
    }
    case 'hover': {
      const { box } = await resolveTarget(page, a.target);
      const c = centre(box);
      await page.mouse.move(c.x, c.y, { steps: 6 });
      await page.waitForTimeout(900);
      seg.events.push({ kind: 'hover', box, point: c, shot: await shot(page, 'hover', { dismiss: false }) });
      return;
    }
    case 'type': {
      const { locator, box } = await resolveTarget(page, a.target);
      const c = centre(box);
      await page.mouse.move(c.x, c.y, { steps: 4 });
      await page.mouse.click(c.x, c.y);
      await page.waitForTimeout(300);
      if (a.clear_first) await locator.fill('');
      seg.events.push({ kind: 'click', box, point: c, shot: await shot(page, 'focus') });
      const cps = a.cps || 7;
      for (const ch of String(a.value)) {
        await locator.press(ch === ' ' ? 'Space' : ch).catch(async () => { await page.keyboard.type(ch); });
        await page.waitForTimeout(120);
        seg.events.push({ kind: 'type_char', char: ch, dt: 1 / cps, shot: await shot(page, 'type', { dismiss: false }) });
      }
      await page.waitForTimeout(900);
      seg.events.push({ kind: 'state', shot: await shot(page, 'typed', { dismiss: false }) });
      return;
    }
    case 'clear': {
      const { locator } = await resolveTarget(page, a.target);
      await locator.fill('');
      await page.keyboard.press('Escape').catch(() => {});
      await page.waitForTimeout(500);
      seg.events.push({ kind: 'state', shot: await shot(page, 'clear') });
      return;
    }
    case 'select':
      await pickOptions(page, seg, { ...a, close_after: a.close_after ?? false }, [a.option]);
      if (await listOpen(page)) await clickAt(page, seg, a.target, { settle: 900, tag: 'close-list' });
      return;
    case 'select_many':
      await pickOptions(page, seg, a, a.options);
      return;
    case 'open_list':
      if (!(await listOpen(page))) await clickAt(page, seg, a.target, { settle: 800, tag: 'open-list' });
      return;
    case 'close_list':
      if (await listOpen(page)) await clickAt(page, seg, a.target, { settle: 800, tag: 'close-list' });
      return;
    case 'open_right_panel':
      await openRightPanel(page, seg, a.tab);
      return;
    case 'scroll': {
      const { locator } = await resolveTarget(page, a.target);
      // align: "start" brings the target to the top of its scrolling panel, so a section that has
      // just opened shows its contents (the default only scrolls when the target is off-screen).
      if (locator && a.align) await locator.evaluate((el, block) => el.scrollIntoView({ block, behavior: 'instant' }), a.align).catch(() => {});
      else if (locator) await locator.scrollIntoViewIfNeeded().catch(() => {});
      await page.waitForTimeout(700);
      seg.events.push({ kind: 'state', shot: await shot(page, 'scroll') });
      (seg._check = seg._check || []).push(a.target);
      return;
    }
    case 'press':
      await page.keyboard.press(a.key);
      await page.waitForTimeout(600);
      seg.events.push({ kind: 'state', shot: await shot(page, `press-${a.key}`) });
      return;
    case 'upload': {
      // File inputs are usually hidden, so take the first match without needing a box.
      const locator = a.target.css ? page.locator(a.target.css).first() : (await resolveTarget(page, a.target)).locator;
      await locator.setInputFiles(resolve(REPO, a.file));
      await page.waitForTimeout(1500);
      seg.events.push({ kind: 'state', shot: await shot(page, 'upload') });
      return;
    }
    case 'wait':
      // Composer holds the picture for this long; the browser only needs to settle.
      seg.events.push({ kind: 'wait', s: a.s || 1 });
      return;
    case 'zoom_in': {
      const { box } = await resolveTarget(page, a.target);
      seg.events.push({ kind: 'zoom', box, scale: a.scale || 1.8, duration: a.duration_s || 5 });
      return;
    }
    default:
      throw new Error(`unknown action "${a.do}"`);
  }
}

/**
 * Check that every expected text is visible; returns the missing ones.
 * @param {import('playwright').Page} page
 * @param {string[]} texts
 */
async function checkExpect(page, texts) {
  const missing = [];
  for (const t of texts || []) {
    const loc = page.getByText(t, { exact: false });
    let ok = false;
    for (let i = 0; i < 12 && !ok; i += 1) {
      const n = await loc.count();
      for (let j = 0; j < n && !ok; j += 1) ok = await loc.nth(j).isVisible().catch(() => false);
      if (!ok) await page.waitForTimeout(500);
    }
    if (!ok) missing.push(t);
  }
  return missing;
}

/** Render the intro card HTML in the same browser and screenshot it. */
async function renderIntro(page, card) {
  const tplPath = join(HERE, 'tutorial-assets', 'intro_card.html');
  if (!existsSync(tplPath) || !card) return null;
  const logo = join(REPO, 'docs', 'tutorials', 'assets', 'irt_logo.png');
  const fonts = join(REPO, 'docs', 'presentations', 'irt_101', 'assets', 'fonts');
  const esc = (s) => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;');
  const html = readFileSync(tplPath, 'utf-8')
    .replaceAll('{{TITLE}}', esc(card.title))
    .replaceAll('{{SUBTITLE}}', esc(card.subtitle))
    .replaceAll('{{SERIES}}', esc(card.series || 'India Resilience Tool · Video guide'))
    .replaceAll('{{LOGO}}', existsSync(logo) ? `file://${logo}` : '')
    .replaceAll('{{FONTS}}', `file://${fonts}`);
  const f = join(OUT, 'intro_card.html');
  writeFileSync(f, html);
  await page.goto(`file://${f}`);
  await page.waitForTimeout(800);
  return shot(page, 'intro', { dismiss: false });
}

// ---------- main ----------
await withSession(async (page, ctx) => {
  try {
    await record(page);
  } catch (e) {
    // Never fail silently: record the error so the capture says why it stopped.
    capture.failures.push({ beat: 'setup', error: String(e && e.message || e).split('\n')[0] });
    console.log(`  ✗ take stopped: ${capture.failures.at(-1).error}`);
  } finally {
    writeFileSync(join(OUT, 'capture.json'), JSON.stringify(capture, null, 2));
  }
}, { viewport: VIEWPORT, deviceScaleFactor: DPR });

/** Play the whole script on one page. */
async function record(page) {
  trackRequests(page);
  await page.emulateMedia({ reducedMotion: 'reduce' }).catch(() => {});

  // Untimed warm-up pass: load once so tiles, fonts and API responses are cached.
  await page.goto(APP_URL, { waitUntil: 'domcontentloaded' });
  await page.waitForLoadState('networkidle', { timeout: 30000 }).catch(() => {});
  await page.waitForTimeout(2500);

  capture.intro = await renderIntro(page, script.intro_card);
  capture.intro_card = script.intro_card || null;

  const setupSeg = { events: [] };
  for (const a of script.setup || []) await runAction(page, setupSeg, a);
  await dismissOverlays(page);
  capture.setup_shot = await shot(page, 'setup');

  // Each segment is a list of beats: about one spoken sentence each, with its own
  // highlight, actions and checks. The compositor voices and times every beat separately,
  // so a highlight changes exactly when the voice reaches the thing it names.
  for (const s of script.segments) {
    const seg = { id: s.id, beats: [], zoom: null, error: null };
    if (s.zoom) {
      // A zoom that holds for the whole segment (e.g. while several beats describe the legend).
      const { box } = await resolveTarget(page, s.zoom.target).catch(() => ({ box: null }));
      if (box) seg.zoom = { box, scale: s.zoom.scale || 1.8 };
      else capture.failures.push({ beat: `${s.id}.zoom`, error: 'zoom target not found' });
    }
    const beats = s.beats || [];
    for (let i = 0; i < beats.length; i += 1) {
      const bt = beats[i];
      const beat = {
        id: `${s.id}.${i + 1}`,
        say: String(bt.say || '').trim(),
        caption: String(bt.caption || bt.say || '').trim(),
        hold: bt.hold ?? 0.25,
        act_after: bt.act_after ?? 0.2,
        drift: !!bt.drift,
        start_shot: await shot(page, `${s.id}-${i + 1}-start`),
        events: [],
        spotlight: null,
        expect_missing: [],
        error: null,
      };
      try {
        const spot = async () => (await resolveTarget(page, bt.spotlight).catch(() => ({ box: null }))).box;
        // spotlight_from: the box before the actions (e.g. a closed panel). The compositor animates it
        // into the spotlight box measured after them, so the outline grows with the panel as it opens.
        if (bt.spotlight_from) {
          beat.spotlight_from = (await resolveTarget(page, bt.spotlight_from).catch(() => ({ box: null }))).box;
          if (!beat.spotlight_from) capture.failures.push({ beat: beat.id, error: 'spotlight_from target not found' });
        }
        if (bt.spotlight && !bt.spotlight_after) beat.spotlight = await spot();
        for (const a of bt.actions || []) await runAction(page, beat, a);
        beat.expect_missing = await checkExpect(page, bt.expect);
        // A target may only exist after the actions (a panel that opens), or move because of them.
        if (bt.spotlight && !beat.spotlight) {
          beat.spotlight = await spot();
          // Measured after the actions: the compositor shows it once they have played out.
          if (beat.spotlight && (bt.actions || []).length) beat.spotlight_after = true;
        }
      } catch (e) {
        beat.error = String(e && e.message || e).split('\n')[0];
      }
      // Visibility audit at the end of the beat: what the viewer sees while the narration goes on.
      for (const t of beat._check || []) {
        const b = await resolveTarget(page, t).then((r) => r.box).catch(() => null);
        if (b) await checkOffscreen(page, beat, { x: b.x + b.width / 2, y: b.y + b.height / 2 }, JSON.stringify(t));
      }
      delete beat._check;
      // Error audit: any visible alert or toast with error wording (e.g. "An analysis with this
      // name already exists") means the step failed on screen, whatever the checks matched.
      const alerts = await page.evaluate(() => {
        const bad = /(already exists|error|failed|went wrong|invalid|not allowed|unable to|could not)/i;
        const out = new Set();
        for (const el of document.querySelectorAll('[role=alert],[role=status],[aria-live],[class*="toast"],[class*="Toast"],[class*="snackbar"],[class*="notification"]')) {
          const r = el.getBoundingClientRect();
          const t = (el.innerText || '').trim().replace(/\s+/g, ' ');
          if (r.width > 2 && r.height > 2 && t && bad.test(t)) out.add(t.slice(0, 120));
        }
        return [...out];
      }).catch(() => []);
      if (alerts.length) beat.alerts = alerts;
      beat.end_shot = await shot(page, `${s.id}-${i + 1}-end`);
      seg.beats.push(beat);
      for (const t of beat.alerts || []) {
        console.log(`  ! ${beat.id}  ALERT on screen: "${t}"`);
        (capture.alerts = capture.alerts || []).push({ beat: beat.id, text: t });
      }
      for (const o of beat.offscreen || []) {
        console.log(`  ! ${beat.id}  OFFSCREEN: "${o.text}" continues ${o.hidden}px below the visible area (after ${o.target})`);
        (capture.offscreen = capture.offscreen || []).push({ beat: beat.id, ...o });
      }
      const bad = beat.error || beat.expect_missing.length || (bt.spotlight && !beat.spotlight);
      console.log(`  ${bad ? '✗' : '✓'} ${beat.id}  events=${beat.events.length}${beat.error ? `  ERROR: ${beat.error}` : ''}${beat.expect_missing.length ? `  MISSING: ${beat.expect_missing.join(' | ')}` : ''}${bt.spotlight && !beat.spotlight ? '  SPOTLIGHT NOT FOUND' : ''}`);
      if (bad) {
        capture.failures.push({ beat: beat.id, error: beat.error, missing: beat.expect_missing, spotlight_missing: !!(bt.spotlight && !beat.spotlight) });
      }
    }
    capture.segments.push(seg);
    if (capture.failures.length && !keepGoing) break;
  }
}

console.log(`\n  Capture: ${OUT}/capture.json  (${shotN} shots, ${capture.failures.length} failed beats)`);
process.exitCode = capture.failures.length ? 1 : 0;
