import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { atomicWrite, sha256 } from './canonical.mjs';
import { confirmQuotaDecrement, parseQuota } from './quota.mjs';
import { installRequestPolicy, validateTargetUrl } from './policy.mjs';
import { redactText, sanitizeNetworkRecord, sanitizePathname } from './redaction.mjs';
import { readVisibleSurface } from './ui-evidence.mjs';

export function normalizePromptText(value) {
  return String(value ?? '').normalize('NFKC').replace(/\s+/g, ' ').trim();
}

export function promptIdentity(value) {
  const normalizedText = normalizePromptText(value);
  return { normalizedText, sha256: sha256(normalizedText) };
}

async function visibleElements(locator) {
  const count = await locator.count();
  const visible = [];
  for (let index = 0; index < count; index += 1) if (await locator.nth(index).isVisible()) visible.push(locator.nth(index));
  return visible;
}

export async function uniqueVisible(page, selector, { enabled = false, label = selector } = {}) {
  const visible = await visibleElements(page.locator(selector));
  const candidates = enabled ? await Promise.all(visible.map(async (item) => ({ item, enabled: await item.isEnabled() }))) : visible.map((item) => ({ item, enabled: true }));
  const matching = candidates.filter((candidate) => candidate.enabled).map((candidate) => candidate.item);
  if (matching.length !== 1) throw new Error(`Expected exactly one visible${enabled ? ' enabled' : ''} ${label}; found ${matching.length}`);
  return matching[0];
}

export async function lastUserIdentity(page, selectors) {
  const active = await uniqueVisible(page, selectors.activeConversation, { label: 'active conversation' });
  const messages = active.locator(selectors.lastUserMessage);
  const count = await messages.count();
  if (!count) return null;
  return promptIdentity(await messages.nth(count - 1).innerText());
}

export async function activeConversationIdentity(page, selectors) {
  const active = await uniqueVisible(page, selectors.activeConversation, { label: 'active conversation' });
  return await active.getAttribute('data-conversation-id') ?? await active.getAttribute('id') ?? sha256(await active.innerText());
}

async function status(locator) {
  try { return (await visibleElements(locator)).length ? 'found' : 'not_observable'; } catch { return 'ambiguous'; }
}

export async function runRecon(page, selectors, { settleMs = 500 } = {}) {
  const input = await uniqueVisible(page, selectors.promptInput, { label: 'active prompt input' });
  // Some pages keep Send disabled until text is typed; recon never types, so it only requires
  // that exactly one Send control is visible and records whether it is enabled.
  const submit = await uniqueVisible(page, selectors.submit, { label: 'submit control' });
  const submitEnabled = await submit.isEnabled();
  const quotaNode = await uniqueVisible(page, selectors.quota, { label: 'quota text' });
  const beforeQuota = parseQuota(await quotaNode.innerText());
  if (!beforeQuota.ok) throw new Error(`Quota is not unambiguously parseable: ${beforeQuota.reason}`);
  const beforeLast = await lastUserIdentity(page, selectors);
  const conversationId = await activeConversationIdentity(page, selectors);
  const beforeActivations = await page.evaluate(() => Number(globalThis.__cravisDriverSendActivations ?? 0));
  await page.waitForTimeout(settleMs);
  const afterQuota = parseQuota(await quotaNode.innerText());
  const afterLast = await lastUserIdentity(page, selectors);
  const afterActivations = await page.evaluate(() => Number(globalThis.__cravisDriverSendActivations ?? 0));
  const unchanged = beforeQuota.ok && afterQuota.ok && beforeQuota.current === afterQuota.current && beforeQuota.maximum === afterQuota.maximum;
  if (!unchanged || JSON.stringify(beforeLast) !== JSON.stringify(afterLast) || beforeActivations !== afterActivations) throw new Error('Recon zero-send proof failed');
  return {
    zeroSendProven: true, quota: beforeQuota, lastUserMessage: beforeLast, conversationId,
    controls: { promptInput: 'found', submit: 'found', submitEnabledWhileEmpty: submitEnabled, idleStop: await status(page.locator(selectors.busy)), upload: await status(page.locator(selectors.upload)) },
    optional: {
      table: await status(page.locator(selectors.table)), chart: await status(page.locator(selectors.chart)), map: await status(page.locator(selectors.map)),
      sources: await status(page.locator(selectors.sources)), export: await status(page.locator(selectors.export)), followUps: 'not_observable', workflowStatuses: 'not_observable'
    },
    proof: { quotaUnchanged: true, lastUserMessageUnchanged: true, driverSendActivations: afterActivations - beforeActivations, sendLedgerRecords: 0 },
    inputTag: await input.evaluate((node) => node.tagName), submitTag: await submit.evaluate((node) => node.tagName)
  };
}

export function attachSanitizedCollectors(page, { excludedPathPrefixes = [] } = {}) {
  const network = [];
  const errors = [];
  const starts = new WeakMap();
  page.on('request', (request) => starts.set(request, performance.now()));
  page.on('response', async (response) => {
    const request = response.request();
    const record = sanitizeNetworkRecord({ url: request.url(), method: request.method(), resourceType: request.resourceType(), status: response.status(), durationMs: Math.round(performance.now() - (starts.get(request) ?? performance.now())) }, excludedPathPrefixes);
    if (record) network.push(record);
  });
  page.on('requestfailed', (request) => {
    const record = sanitizeNetworkRecord({ url: request.url(), method: request.method(), resourceType: request.resourceType(), durationMs: Math.round(performance.now() - (starts.get(request) ?? performance.now())), failureClass: request.failure()?.errorText ?? 'request_failed' }, excludedPathPrefixes);
    if (record) network.push(record);
  });
  page.on('console', (message) => errors.push({ type: 'console', level: message.type(), text: redactText(message.text()) }));
  page.on('pageerror', (error) => errors.push({ type: 'pageerror', text: redactText(error.message) }));
  return { network, errors };
}

export async function observeResponse(page, selectors, t0, { timeoutMs = 300000, stableMs = 3000, pollMs = 250, baselineResponseCount = 0, baselineCompleteCount = 0 } = {}) {
  const active = await uniqueVisible(page, selectors.activeConversation, { label: 'active conversation' });
  const response = active.locator(selectors.response);
  const started = performance.now();
  let lastSignature = '';
  let lastChange = performance.now();
  let busySeen = false;
  let lastText = '';
  let lastCurrent = null;
  const timing = { T0: t0, T1: null, T2: null, T_visual: null, T3: null, T4: null };
  while (performance.now() - started < timeoutMs) {
    const busy = (await visibleElements(page.locator(selectors.busy))).length > 0;
    if (busy) busySeen = true;
    const count = await response.count();
    const hasCurrentResponse = count > baselineResponseCount;
    const current = hasCurrentResponse ? response.last() : null;
    const text = current ? normalizePromptText(await current.innerText().catch(() => '')) : '';
    const html = current ? await current.innerHTML().catch(() => '') : '';
    lastText = text;
    lastCurrent = current;
    const signature = sha256(`${text}\0${html}`);
    if ((text || html) && timing.T1 == null) timing.T1 = performance.now();
    if (text.length >= 20 && timing.T2 == null) timing.T2 = performance.now();
    if (current && timing.T_visual == null) {
      const visualCount = await current.locator(`${selectors.table}, ${selectors.chart}, ${selectors.map}`).count().catch(() => 0);
      if (visualCount) timing.T_visual = performance.now();
    }
    if (signature !== lastSignature) { lastSignature = signature; lastChange = performance.now(); }
    if (current && timing.T4 == null && await current.locator(selectors.export).count().catch(() => 0)) timing.T4 = performance.now();
    // Fallback for pages with no observable busy state: a per-answer completion marker
    // (for example its copy button) has appeared since the send and the text has settled.
    const completionMarker = selectors.responseComplete
      ? await active.locator(selectors.responseComplete).count().catch(() => 0) > baselineCompleteCount : false;
    if ((busySeen || completionMarker) && !busy && timing.T2 != null && performance.now() - lastChange >= stableMs) {
      timing.T3 = performance.now();
      const responseHtml = current ? (await readVisibleSurface(current)).html : '';
      return { outcome: 'completed_automatic', timing, signals: { busySeen, idleObserved: true, stableMs, completionMarker }, responseText: text, responseHtml, responseHash: sha256(text) };
    }
    await page.waitForTimeout(pollMs);
  }
  timing.T3 = performance.now();
  const responseHtml = lastCurrent ? await readVisibleSurface(lastCurrent).then((surface) => surface.html, () => '') : '';
  return { outcome: 'timed_out', timing, signals: { busySeen, idleObserved: false, stableMs: 0 }, responseText: lastText, responseHtml, responseHash: lastText ? sha256(lastText) : null };
}

export function applyManualTerminalOutcome(observation, outcome, at = performance.now()) {
  if (!['completed_manual', 'partial_manual', 'timed_out', 'uncertain'].includes(outcome)) throw new Error(`Invalid manual terminal outcome: ${outcome}`);
  return { ...observation, outcome, timing: { ...observation.timing, T3: at }, manualAdjudication: true, evidenceConfidenceUpgraded: false };
}

export function segmentOffsets(timing, segmentStartedAt) {
  return {
    T0OffsetMs: timing.T0 == null ? null : timing.T0 - segmentStartedAt,
    T3OffsetMs: timing.T3 == null ? null : timing.T3 - segmentStartedAt
  };
}

/**
 * Keep the content of the operator's own API traffic for one prompt (CHG-0827).
 * Only configured origins and resource types are kept; authentication paths are never read;
 * bodies are redacted and bounded. Nothing is replayed or sent by this collector.
 * @param {import('playwright').Page} page
 * @param {{origins?: string[], resourceTypes?: string[], excludedPathPrefixes?: string[], maxBodyBytes?: number, maxRecords?: number, maxTotalBytes?: number, drainMs?: number}} options
 * @returns {{stop: () => Promise<object>}}
 */
export function attachContentCollector(page, { origins = [], resourceTypes = ['xhr', 'fetch', 'eventsource', 'websocket'], excludedPathPrefixes = [], maxBodyBytes = 2097152, maxRecords = 400, maxTotalBytes = 33554432, drainMs = 5000 } = {}) {
  const allowed = new Set(origins.map((origin) => new URL(origin).origin));
  const types = new Set(resourceTypes);
  const records = [];
  const webSockets = [];
  const pending = new Set();
  const started = performance.now();
  let total = 0;
  let dropped = 0;
  let stopped = false;
  const bounded = (value) => {
    const text = redactText(String(value ?? ''));
    const room = Math.max(0, Math.min(maxBodyBytes, maxTotalBytes - total));
    const kept = text.slice(0, room);
    total += kept.length;
    return { text: kept, truncated: kept.length < text.length };
  };
  const eligible = (rawUrl, resourceType) => {
    let url;
    try { url = new URL(rawUrl); } catch { return null; }
    const origin = url.protocol === 'wss:' ? `https://${url.host}` : url.protocol === 'ws:' ? `http://${url.host}` : url.origin;
    if (!allowed.has(origin) || !types.has(resourceType)) return null;
    if (excludedPathPrefixes.some((prefix) => url.pathname.startsWith(prefix))) return null;
    return { origin, pathname: sanitizePathname(url.pathname) };
  };
  const onResponse = (response) => {
    if (stopped) return;
    const request = response.request();
    const target = eligible(request.url(), request.resourceType());
    if (!target) return;
    if (records.length >= maxRecords) { dropped += 1; return; }
    const requestBody = bounded(request.postData());
    const record = { sequence: records.length + 1, ...target, method: request.method(), resourceType: request.resourceType(), status: response.status(),
      contentType: (response.headers()['content-type'] ?? '').split(';')[0], offsetMs: Math.round(performance.now() - started),
      requestBody: requestBody.text, requestBodyTruncated: requestBody.truncated, responseBody: null, responseBodyTruncated: false, responseBodyUnavailable: null };
    records.push(record);
    const task = response.text().then((body) => {
      const kept = bounded(body);
      record.responseBody = kept.text; record.responseBodyTruncated = kept.truncated; record.completedOffsetMs = Math.round(performance.now() - started);
    }, (error) => { record.responseBodyUnavailable = redactText(error.message).slice(0, 200); }).finally(() => pending.delete(task));
    pending.add(task);
  };
  const onWebSocket = (socket) => {
    const target = eligible(socket.url(), 'websocket');
    if (!target || stopped) return;
    const entry = { ...target, frames: [], framesDropped: 0 };
    webSockets.push(entry);
    const keep = (direction) => ({ payload }) => {
      if (stopped) return;
      if (entry.frames.length >= maxRecords) { entry.framesDropped += 1; return; }
      const kept = bounded(typeof payload === 'string' ? payload : `[binary ${payload.length} bytes]`);
      entry.frames.push({ direction, offsetMs: Math.round(performance.now() - started), payload: kept.text, truncated: kept.truncated });
    };
    socket.on('framesent', keep('sent'));
    socket.on('framereceived', keep('received'));
  };
  page.on('response', onResponse);
  page.on('websocket', onWebSocket);
  return {
    async stop() {
      // A stream that never closes must not hold the campaign open.
      await Promise.race([Promise.allSettled([...pending]), new Promise((resolve) => setTimeout(resolve, drainMs))]);
      stopped = true;
      page.off('response', onResponse);
      page.off('websocket', onWebSocket);
      for (const record of records) if (record.responseBody == null && !record.responseBodyUnavailable) record.responseBodyUnavailable = 'Body not complete when capture stopped';
      return { schemaVersion: 1, records, webSockets, dropped, totalChars: total, complete: dropped === 0 && records.every((record) => !record.requestBodyTruncated && !record.responseBodyTruncated && !record.responseBodyUnavailable) };
    }
  };
}

/**
 * Read a fixed allowlist of non-secret interface settings (for example the chosen model).
 * @param {import('playwright').Page} page
 * @param {string[]} keys
 * @returns {Promise<Record<string, string|null>>}
 */
export async function readClientSettings(page, keys = []) {
  if (!keys.length) return {};
  const raw = await page.evaluate((names) => Object.fromEntries(names.map((name) => {
    try { return [name, globalThis.localStorage?.getItem(name) ?? null]; } catch { return [name, null]; }
  })), keys).catch(() => ({}));
  return Object.fromEntries(Object.entries(raw).map(([key, value]) => [key, value == null ? null : redactText(String(value)).slice(0, 200)]));
}

/**
 * Write the browser's current login state back to disk. CRAVIS rotates its refresh token
 * on use, so a session that is loaded but never saved is dead on the next run.
 * @param {import('playwright').BrowserContext} context
 * @param {string} statePath absolute path, already containment-checked by the caller
 * @returns {Promise<boolean>} whether the state was saved
 */
export async function saveSessionState(context, statePath) {
  try {
    const state = await context.storageState();
    if (!state.cookies?.length) return false;
    atomicWrite(statePath, `${JSON.stringify(state, null, 2)}\n`);
    return true;
  } catch { return false; }
}

export async function launchCampaignBrowser({ targetUrl, approvedOrigins, storageState, videoDir, selectors, simulation = false, headless = false, excludedPathPrefixes = [], skipNavigation = false, validateUrl = null }) {
  validateTargetUrl(validateUrl ?? targetUrl, approvedOrigins, { simulation });
  const { chromium } = await import('playwright');
  const browser = await chromium.launch({ headless, args: headless ? ['--use-gl=swiftshader', '--enable-unsafe-swiftshader'] : [] });
  mkdirSync(videoDir, { recursive: true, mode: 0o700 });
  const segmentStartedAt = performance.now();
  const context = await browser.newContext({ storageState, recordVideo: { dir: videoDir }, viewport: { width: 1600, height: 1000 } });
  const page = await context.newPage();
  const blockedOrigins = [];
  await installRequestPolicy(page, approvedOrigins, { simulation, onBlocked: (origin) => blockedOrigins.push(origin) });
  const collectors = attachSanitizedCollectors(page, { excludedPathPrefixes });
  if (!skipNavigation) await page.goto(targetUrl, { waitUntil: 'domcontentloaded' });
  return { browser, context, page, blockedOrigins, collectors, selectors, segmentId: `segment-${Date.now()}`, segmentStartedAt };
}
