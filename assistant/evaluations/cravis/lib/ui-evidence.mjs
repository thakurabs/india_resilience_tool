/** Bounded capture of ordinary, user-visible evidence; never executes exposed SQL. */
import { mkdirSync } from 'node:fs';
import { join, relative } from 'node:path';
import { performance } from 'node:perf_hooks';
import { atomicWrite, hashFile, sha256 } from './canonical.mjs';
import { MAX_DOWNLOAD_BYTES, saveInertDownload } from './downloads.mjs';
import { assertContainedPath } from './paths.mjs';
import { parseQuota } from './quota.mjs';
import { redactText, sanitizePathname } from './redaction.mjs';

export const UI_CAPTURE_LIMITS = Object.freeze({
  maxPanels: 4, maxPages: 20, maxRows: 5000, maxEvents: 100,
  maxTextChars: 100000, maxNodes: 5000, maxScreenshots: 16,
  maxDownloads: 5, maxDownloadBytes: MAX_DOWNLOAD_BYTES,
  settleMs: 150, pageTimeoutMs: 2500, downloadTimeoutMs: 10000
});

function limitsFor(overrides = {}) {
  const limits = { ...UI_CAPTURE_LIMITS, ...overrides };
  for (const [key, value] of Object.entries(limits)) {
    if (!Number.isInteger(value) || value < 1 || value > UI_CAPTURE_LIMITS[key]) throw new Error(`Invalid UI capture limit: ${key}`);
  }
  return limits;
}

async function visible(scope, selector) {
  if (!selector) return [];
  const nodes = scope.locator(selector);
  const found = [];
  for (let i = 0; i < await nodes.count(); i++) if (await nodes.nth(i).isVisible()) found.push(nodes.nth(i));
  return found;
}

function safeLink(href) {
  try {
    const url = new URL(href);
    if (!['https:', 'http:'].includes(url.protocol)) return null;
    return `${url.origin}${sanitizePathname(url.pathname)}`;
  } catch { return null; }
}

function redactValues(value) {
  if (typeof value === 'string') return redactText(value);
  if (Array.isArray(value)) return value.map(redactValues);
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, redactValues(item)]));
  return value;
}

/**
 * Capture rendered text/structure only; omit scripts, hidden nodes and form values.
 * @param {import('playwright').Locator} locator
 * @param {Partial<typeof UI_CAPTURE_LIMITS>} overrides
 * @returns {Promise<object>}
 */
export async function readVisibleSurface(locator, overrides = {}) {
  const limits = limitsFor(overrides);
  const raw = await locator.evaluate((root, bounds) => {
    const isVisible = (node) => {
      if (node.nodeType !== Node.ELEMENT_NODE) return true;
      for (let ancestor = node.parentElement; ancestor; ancestor = ancestor.parentElement) {
        if (ancestor.tagName === 'DETAILS' && !ancestor.open) {
          const summary = [...ancestor.children].find((child) => child.tagName === 'SUMMARY');
          if (!summary?.contains(node)) return false;
        }
      }
      const style = getComputedStyle(node);
      return !node.hidden && node.getAttribute('aria-hidden') !== 'true' && style.display !== 'none' && style.visibility !== 'hidden' && (style.display === 'contents' || node.getClientRects().length > 0);
    };
    let count = 0;
    let truncated = false;
    const forbidden = new Set(['SCRIPT', 'STYLE', 'NOSCRIPT', 'INPUT', 'TEXTAREA', 'SELECT', 'IFRAME', 'OBJECT', 'EMBED']);
    const copy = (node) => {
      if (++count > bounds.maxNodes) { truncated = true; return null; }
      if (node.nodeType === Node.TEXT_NODE) return document.createTextNode(node.textContent);
      if (node.nodeType !== Node.ELEMENT_NODE || forbidden.has(node.tagName) || !isVisible(node)) return null;
      const clone = document.createElement(node.tagName.toLowerCase());
      for (const name of ['role', 'aria-label', 'aria-expanded', 'aria-selected', 'colspan', 'rowspan']) {
        if (node.hasAttribute(name)) clone.setAttribute(name, node.getAttribute(name));
      }
      for (const child of node.childNodes) { const part = copy(child); if (part) clone.append(part); }
      if (['DIV', 'P', 'LI', 'TR', 'PRE', 'SECTION', 'H1', 'H2', 'H3', 'BR'].includes(node.tagName)) clone.append(document.createTextNode('\n'));
      return clone;
    };
    const clone = copy(root);
    const text = clone?.textContent ?? '';
    const html = clone?.outerHTML ?? '';
    const rendered = (node) => {
      for (let p = node; p && p !== root.parentElement; p = p.parentElement) if (!isVisible(p)) return false;
      return true;
    };
    let remainingRows = bounds.maxRows;
    const renderedTables = [...root.querySelectorAll('table')].filter(rendered);
    if (renderedTables.length > 20) truncated = true;
    const tables = renderedTables.slice(0, 20).map((table) => {
      const allRows = [...table.querySelectorAll('tr')].filter(rendered);
      const selected = allRows.slice(0, remainingRows);
      remainingRows -= selected.length;
      if (selected.length < allRows.length) truncated = true;
      return {
        headers: [...table.querySelectorAll('thead th')].filter(rendered).map((cell) => cell.innerText),
        rows: selected.map((row) => [...row.querySelectorAll('th,td')].filter(rendered).map((cell) => cell.innerText)),
        renderedRowCount: allRows.length
      };
    });
    return {
      text: text.slice(0, bounds.maxTextChars), html: html.slice(0, bounds.maxTextChars),
      truncated: truncated || text.length > bounds.maxTextChars || html.length > bounds.maxTextChars,
      tables,
      links: [...root.querySelectorAll('a[href]')].filter(rendered).slice(0, 100).map((a) => ({ text: a.innerText, href: a.href })),
      controls: [...root.querySelectorAll('button,[role="tab"],summary')].filter(rendered).slice(0, 100).map((el) => ({
        text: el.innerText, label: el.getAttribute('aria-label'), expanded: el.getAttribute('aria-expanded'), selected: el.getAttribute('aria-selected'), disabled: !!el.disabled
      }))
    };
  }, limits);
  raw.links = raw.links.map((item) => ({ text: item.text, href: safeLink(item.href) }));
  return redactValues(raw);
}

/**
 * Fingerprint panels before sending, so old artifacts are not attributed to a new answer.
 * @param {import('playwright').Page} page
 * @param {object} selectors
 * @param {Partial<typeof UI_CAPTURE_LIMITS>} overrides
 * @returns {Promise<{hashes: string[], panelCount: number}>}
 */
export async function readPanelBaseline(page, selectors, overrides = {}) {
  const limits = limitsFor(overrides);
  const panels = await visible(page, selectors.evidence?.resultsPanel);
  const hashes = [];
  for (const panel of panels.slice(0, limits.maxPanels)) hashes.push(sha256(JSON.stringify(await readVisibleSurface(panel, limits))));
  return { hashes, panelCount: panels.length };
}

/**
 * Sample visible changes during execution, with a bounded event history.
 * @param {import('playwright').Page} page
 * @param {object} selectors
 * @param {{baselineResponseCount?: number, baselinePanels?: object|null, limits?: Partial<typeof UI_CAPTURE_LIMITS>}} options
 * @returns {{stop: () => Promise<object>}}
 */
export function startUiObservation(page, selectors, { baselineResponseCount = 0, baselinePanels = null, limits: overrides = {} } = {}) {
  const limits = limitsFor(overrides);
  const events = [];
  let stopped = false;
  let dropped = 0;
  let lastHash = null;
  let firstPanelChangeAt = null;
  let firstPanelVisualAt = null;
  let firstPanelExportAt = null;
  const stepEvents = [];
  let stepsDropped = 0;
  let lastSteps = null;
  const started = performance.now();
  const task = (async () => {
    while (!stopped) {
      try {
        const conversation = await visible(page, selectors.activeConversation);
        const responses = conversation.length === 1 ? await visible(conversation[0], selectors.response) : [];
        const responseCount = conversation.length === 1 ? await conversation[0].locator(selectors.response).count() : 0;
        const current = responseCount > baselineResponseCount ? responses.at(-1) : null;
        const response = current ? await readVisibleSurface(current, limits) : null;
        const panels = await readPanelBaseline(page, selectors, limits);
        const changed = baselinePanels && panels.hashes.some((hash) => !baselinePanels.hashes.includes(hash));
        if (changed) {
          firstPanelChangeAt ??= performance.now();
          const panelNodes = await visible(page, selectors.evidence?.resultsPanel);
          for (const panel of panelNodes.slice(0, limits.maxPanels)) {
            if ((await visible(panel, `${selectors.table},${selectors.chart},${selectors.map}`)).length) firstPanelVisualAt ??= performance.now();
            if ((await visible(panel, selectors.evidence?.download)).length) firstPanelExportAt ??= performance.now();
          }
        }
        // Step labels are tracked separately from answer text so a long streamed answer
        // cannot crowd the step sequence out of the bounded event history.
        if (current && selectors.evidence?.stepLabel) {
          const labels = [];
          for (const node of (await visible(current, selectors.evidence.stepLabel)).slice(0, 40)) {
            const label = redactText((await node.innerText()).replace(/\s+/g, ' ').trim().slice(0, 200));
            if (label) labels.push(label);
          }
          const signature = labels.join('\u0000');
          if (signature !== lastSteps) {
            lastSteps = signature;
            if (stepEvents.length < 200) stepEvents.push({ offsetMs: Math.round(performance.now() - started), steps: labels }); else stepsDropped++;
          }
        }
        const statusNodes = current ? await visible(current, selectors.evidence?.status) : [];
        const statuses = [];
        for (const node of statusNodes.slice(0, 10)) statuses.push(redactText((await node.innerText()).slice(0, 2000)));
        const data = { response, panels, statuses };
        const hash = sha256(JSON.stringify(data));
        if (hash !== lastHash) {
          const event = { capturedAt: new Date().toISOString(), offsetMs: performance.now() - started, ...data };
          if (events.length < limits.maxEvents) events.push(event); else dropped++;
          lastHash = hash;
        }
      } catch (error) {
        if (!stopped && events.length < limits.maxEvents) events.push({ offsetMs: performance.now() - started, error: redactText(error.message) });
      }
      if (!stopped) await new Promise((resolve) => setTimeout(resolve, limits.settleMs));
    }
  })();
  return { async stop() { stopped = true; await task; return { events, dropped, stepEvents, stepsDropped, baselinePanels, complete: dropped === 0, firstPanelChangeAt, firstPanelVisualAt, firstPanelExportAt }; } };
}

function downloadCollector(page, root, limits) {
  const tasks = [];
  const results = [];
  const listener = (download) => {
    if (tasks.length >= limits.maxDownloads) {
      download.cancel().catch(() => {});
      if (!results.some((r) => r.reason === 'Download count limit reached')) results.push({ status: 'unavailable', reason: 'Download count limit reached' });
      return;
    }
    const sequence = tasks.length + 1;
    const task = (async () => {
      let stream;
      let expired = false;
      let timer;
      const timeout = new Promise((_, reject) => {
        timer = setTimeout(() => {
          expired = true;
          stream?.destroy(new Error('Download timed out'));
          download.cancel().catch(() => {});
          reject(new Error('Download timed out'));
        }, limits.downloadTimeoutMs);
      });
      try {
        const url = new URL(download.url());
        if (!['http:', 'https:', 'blob:', 'data:'].includes(url.protocol) || (url.protocol !== 'data:' && url.origin !== new URL(page.url()).origin)) throw new Error('Download origin is not the inspected page');
        const read = (async () => {
          stream = await download.createReadStream();
          if (!stream) throw new Error('Download stream unavailable');
          if (expired) { stream.destroy(); throw new Error('Download timed out'); }
          const chunks = [];
          let size = 0;
          for await (const chunk of stream) {
            size += chunk.length;
            if (size > limits.maxDownloadBytes) throw new Error('Download byte limit reached');
            chunks.push(chunk);
          }
          return Buffer.concat(chunks);
        })();
        const buffer = await Promise.race([read, timeout]);
        const saved = saveInertDownload(root, buffer, { suggestedName: redactText(download.suggestedFilename()), sequence });
        results.push({ status: 'saved', ...saved });
      } catch (error) {
        stream?.destroy();
        await download.cancel().catch(() => {});
        results.push({ status: 'unavailable', reason: redactText(error.message), sequence });
      } finally { clearTimeout(timer); }
    })();
    tasks.push(task);
  };
  page.on('download', listener);
  return { async stop() { page.off('download', listener); await Promise.all(tasks); return results; } };
}

/**
 * Raised only when the capture cannot prove that the allowance, the conversation and the last
 * user message are as they were before capture began. Only this class of failure blocks sends.
 */
class CaptureGuardError extends Error {}

async function identity(page, selectors) {
  const quotas = await visible(page, selectors.quota);
  const conversations = await visible(page, selectors.activeConversation);
  if (quotas.length !== 1 || conversations.length !== 1) throw new CaptureGuardError('Capture guard cannot identify quota/conversation');
  const quota = parseQuota(await quotas[0].innerText());
  if (!quota.ok) throw new CaptureGuardError('Capture guard cannot parse quota');
  const messages = conversations[0].locator(selectors.lastUserMessage);
  const last = await messages.count() ? (await messages.last().innerText()).normalize('NFKC').replace(/\s+/g, ' ').trim() : null;
  return { current: quota.current, maximum: quota.maximum, last, conversationId: await conversations[0].getAttribute('data-conversation-id') ?? await conversations[0].getAttribute('id') };
}

/**
 * Save separate UI surfaces through explicitly configured, scoped read-only controls.
 * @param {import('playwright').Page} page
 * @param {object} selectors
 * @param {{outputRoot: string, promptId: string, baselinePanels?: object|null, observation?: object|null, limits?: Partial<typeof UI_CAPTURE_LIMITS>, responseCountBefore?: number}} options
 * @returns {Promise<object>}
 */
export async function collectUiEvidence(page, selectors, {
  outputRoot, promptId, baselinePanels = null, observation = null, limits: overrides = {},
  responseCountBefore = 0
}) {
  if (!/^[A-Za-z0-9_-]+$/.test(promptId)) throw new Error('Unsafe prompt evidence identifier');
  const limits = limitsFor(overrides);
  const directory = assertContainedPath(outputRoot, join(outputRoot, `${promptId}-ui`));
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const downloadsRoot = assertContainedPath(directory, join(directory, 'downloads'));
  mkdirSync(downloadsRoot, { mode: 0o700 });
  const downloads = downloadCollector(page, downloadsRoot, limits);
  const report = { schemaVersion: 1, promptId, capturedAt: new Date().toISOString(), baselinePanels, observation,
    snapshots: [], actions: [], downloads: [], warnings: [], files: [], coverage: { exhaustive: false, reason: 'Only rendered, configured UI surfaces are observable; pagination and capture bounds are explicit.' } };
  let guardBefore;
  let stopped = false;
  let screenshotCount = 0;
  const check = async () => {
    if (stopped) throw new CaptureGuardError('Further capture actions stopped');
    if (JSON.stringify(await identity(page, selectors)) !== JSON.stringify(guardBefore)) {
      stopped = true;
      throw new CaptureGuardError('Quota, conversation or last user message changed during evidence capture');
    }
  };
  const snapshot = async (scope, kind, association = null, rowBudget = limits.maxRows) => {
    const surface = await readVisibleSurface(scope, { ...limits, maxRows: rowBudget });
    const record = { kind, association, capturedAt: new Date().toISOString(), ...surface };
    if (surface.truncated) report.warnings.push(`${kind}: visible content truncated by capture limits`);
    if (screenshotCount < limits.maxScreenshots) {
      try {
        const box = await scope.boundingBox();
        if (!box || box.height > 16000 || box.width > 16000) throw new Error('Surface exceeds screenshot dimensions');
        const bytes = await scope.screenshot({ timeout: 5000, animations: 'disabled', mask: [page.locator('input,textarea,[data-private]')] });
        if (bytes.length > 8 * 1024 * 1024) throw new Error('Screenshot exceeds 8 MiB');
        const name = `surface-${String(++screenshotCount).padStart(3, '0')}.png`;
        const path = assertContainedPath(directory, join(directory, name));
        atomicWrite(path, bytes);
        record.screenshot = name;
        report.files.push({ path: relative(outputRoot, path), sha256: hashFile(path), mediaType: 'image/png' });
      } catch (error) { record.screenshotUnavailable = redactText(error.message); }
    } else record.screenshotUnavailable = 'Screenshot count limit reached';
    report.snapshots.push(record);
    return record;
  };
  const click = async (node, label, { download = false } = {}) => {
    await check();
    const safe = await node.evaluate((el, toggleTexts) => {
      const button = el.tagName === 'BUTTON' && el.type !== 'submit' && !el.closest('form');
      const tab = ['BUTTON', 'DIV'].includes(el.tagName) && el.getAttribute('role') === 'tab' && !el.closest('form');
      const summary = el.tagName === 'SUMMARY';
      const link = el.tagName === 'A' && el.hasAttribute('download');
      // Some disclosures are plain text, not buttons. Only an exact, configured label outside
      // any form, link or button qualifies; nothing else that is merely clickable does.
      const own = (el.innerText || '').replace(/\s+/g, ' ').trim();
      const textToggle = ['P', 'DIV', 'SPAN'].includes(el.tagName) && toggleTexts.includes(own) && !el.closest('form,a,button') && !el.querySelector('form,a,button,input,textarea');
      return { button, tab, summary, link, textToggle, name: el.innerText || el.getAttribute('aria-label') || '', disabled: !!el.disabled };
    }, selectors.evidence?.safeToggleTexts ?? []);
    // A refused control is skipped, not clicked. Nothing on the page changed, so the refusal
    // is a gap in the capture, not a safety failure (CHG-0835).
    if (!(safe.button || safe.tab || safe.summary || safe.textToggle || (download && safe.link)) || /\b(send|submit|try prompt|ask a question|sign in|delete|remove)\b/i.test(safe.name)) {
      report.warnings.push(`Unsafe capture control: ${label}; not clicked (text: ${redactText(safe.name.replace(/\s+/g, ' ').trim()).slice(0, 60)})`);
      return false;
    }
    if (safe.disabled) return false;
    if (download) {
      const event = page.waitForEvent('download', { timeout: limits.downloadTimeoutMs }).then(() => true, () => false);
      await node.click({ timeout: 2500 });
      if (!await event) report.warnings.push(`${label}: no download event observed`);
    } else await node.click({ timeout: 2500 });
    report.actions.push({ label, capturedAt: new Date().toISOString() });
    await page.waitForTimeout(limits.settleMs);
    await check();
    return true;
  };
  const one = async (scope, selector, label) => {
    const nodes = await visible(scope, selector);
    if (nodes.length > 1) { report.warnings.push(`${label}: ambiguous controls; skipped`); return null; }
    return nodes[0] ?? null;
  };
  const expand = async (scope, selector, label) => {
    const nodes = await visible(scope, selector);
    for (const node of nodes.slice(0, 10)) {
      const open = await node.evaluate((el) => el.getAttribute('aria-expanded') === 'true' || /^(collapse|hide)\b/i.test(el.innerText.trim()) || (el.tagName === 'SUMMARY' && el.parentElement.open));
      if (!open) await click(node, label);
    }
    if (nodes.length > 10) report.warnings.push(`${label}: expansion limit reached`);
    if (!nodes.length) report.warnings.push(`${label}: not observable`);
  };
  try {
    guardBefore = await identity(page, selectors);
    const conversations = await visible(page, selectors.activeConversation);
    await snapshot(conversations[0], 'conversation', 'loaded_history_only');
    const responses = await visible(conversations[0], selectors.response);
    const current = await conversations[0].locator(selectors.response).count() > responseCountBefore ? responses.at(-1) : null;
    if (current) {
      // An answer can arrive as several blocks (a stated plan, then the result). Keep each
      // block added since the send; the last one is expanded and inspected below.
      const allResponses = conversations[0].locator(selectors.response);
      const total = await allResponses.count();
      const earlier = [];
      for (let index = responseCountBefore; index < total - 1; index += 1) if (await allResponses.nth(index).isVisible()) earlier.push(allResponses.nth(index));
      if (earlier.length > 8) report.warnings.push('Earlier answer blocks exceed the capture limit; only the first eight were kept');
      if (baselinePanels) for (const [index, block] of earlier.slice(0, 8).entries()) await snapshot(block, `response-part-${index + 1}`, 'current_turn_earlier_block');
      await snapshot(current, 'response', 'current_response');
      await expand(current, selectors.evidence?.processingToggle, 'processing disclosure');
      await snapshot(current, 'response-expanded', 'current_response');
    } else report.warnings.push('Current response not observable; prior answers were not substituted');
    const panels = await visible(page, selectors.evidence?.resultsPanel);
    if (!panels.length) report.warnings.push('Separate results panel not observable');
    if (panels.length > limits.maxPanels) report.warnings.push('Result panel count limit reached');
    for (const [index, panel] of panels.slice(0, limits.maxPanels).entries()) {
      const initial = await readVisibleSurface(panel, limits);
      const hash = sha256(JSON.stringify(initial));
      const association = baselinePanels ? (baselinePanels.hashes.includes(hash) ? 'unchanged_since_before_send' : 'new_or_changed_since_before_send') : 'baseline_unavailable';
      await snapshot(panel, `panel-${index}-initial`, association);
      let inspectedTargets = 0;
      for (const view of ['mapTab', 'dataTab']) {
        const tab = await one(panel, selectors.evidence?.[view], view);
        if (tab && await tab.getAttribute('aria-selected') !== 'true') await click(tab, view);
        if (tab) await snapshot(panel, `panel-${index}-${view}`, association);
        const hoverNodes = await visible(panel, selectors.evidence?.hoverTarget);
        for (const node of hoverNodes.slice(0, 10)) {
          await check(); await node.hover({ timeout: 2500 }); await page.waitForTimeout(limits.settleMs);
          await snapshot(panel, `panel-${index}-tooltip`, association);
          const tooltips = await visible(page, selectors.evidence?.tooltip);
          for (const tooltip of tooltips.slice(0, 10)) await snapshot(tooltip, 'tooltip-overlay', association);
          await check(); inspectedTargets++;
        }
      }
      await expand(panel, selectors.evidence?.sqlToggle, 'SQL disclosure');
      await snapshot(panel, `panel-${index}-expanded`, association);
      let previous = null;
      let rowCount = 0;
      for (let pageIndex = 0; pageIndex < limits.maxPages; pageIndex++) {
        const data = await snapshot(panel, `panel-${index}-table-page-${pageIndex + 1}`, association, limits.maxRows - rowCount);
        const signature = sha256(JSON.stringify(data.tables));
        rowCount += data.tables.reduce((sum, table) => sum + table.rows.length, 0);
        const next = await one(panel, selectors.evidence?.nextPage, 'next table page');
        if (!next || await next.isDisabled()) { data.pagination = next ? 'end' : 'not_observable'; break; }
        if (!data.tables.length || previous === signature) { report.warnings.push('Table pagination did not expose different rows; collection is partial'); break; }
        if (rowCount >= limits.maxRows || pageIndex + 1 === limits.maxPages) { report.warnings.push('Table pagination resource limit reached; collection is partial'); break; }
        previous = signature;
        if (!await click(next, 'next table page')) break;
        const start = performance.now();
        while (performance.now() - start < limits.pageTimeoutMs) {
          const nextData = await readVisibleSurface(panel, limits);
          if (sha256(JSON.stringify(nextData.tables)) !== signature) break;
          await page.waitForTimeout(limits.settleMs);
        }
      }
      if (!inspectedTargets) report.warnings.push(`panel-${index}: tooltips not inspected; no configured targets observable`);
      const exportNodes = await visible(panel, selectors.evidence?.download);
      for (const node of exportNodes.slice(0, limits.maxDownloads)) await click(node, 'download displayed result', { download: true });
      if (!exportNodes.length) report.warnings.push(`panel-${index}: download not observable`);
    }
    await check();
    report.guard = { unchanged: true, partial: report.warnings.some((warning) => /not clicked/.test(warning)), quotaBefore: { current: guardBefore.current, maximum: guardBefore.maximum }, quotaAfter: { current: guardBefore.current, maximum: guardBefore.maximum } };
  } catch (error) {
    report.warnings.push(redactText(error.message));
    // A click timeout, a re-rendered node or a missing surface ends the capture early but does
    // not block further sends, provided a final check shows the page identity is unchanged.
    let unchangedAfterError = false;
    if (!(error instanceof CaptureGuardError) && guardBefore) {
      try { unchangedAfterError = JSON.stringify(await identity(page, selectors)) === JSON.stringify(guardBefore); } catch { unchangedAfterError = false; }
    }
    report.guard = unchangedAfterError
      ? { unchanged: true, partial: true, reason: redactText(error.message), quotaBefore: { current: guardBefore.current, maximum: guardBefore.maximum }, quotaAfter: { current: guardBefore.current, maximum: guardBefore.maximum } }
      : { unchanged: false, reason: redactText(error.message) };
  } finally {
    report.downloads = await downloads.stop();
    for (const item of report.downloads.filter((item) => item.status === 'saved')) report.files.push({ path: relative(outputRoot, join(downloadsRoot, item.generatedName)), sha256: item.sha256, mediaType: item.mediaType });
  }
  const path = assertContainedPath(directory, join(directory, 'capture.json'));
  atomicWrite(path, `${JSON.stringify(report, null, 2)}\n`);
  return { ...report, path: relative(outputRoot, path), sha256: hashFile(path) };
}
