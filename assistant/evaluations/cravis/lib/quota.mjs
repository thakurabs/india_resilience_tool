export const QUOTA_PARSER_VERSION = 'quota-v1';

export function parseQuota(rawText) {
  const raw = String(rawText ?? '').trim();
  const matches = [...raw.matchAll(/(?<!\d)(\d{1,9})\s*(?:\/|of)\s*(\d{1,9})(?!\d)/gi)];
  if (matches.length !== 1) return { ok: false, raw, parserVersion: QUOTA_PARSER_VERSION, reason: matches.length ? 'ambiguous' : 'malformed' };
  const current = Number(matches[0][1]);
  const maximum = Number(matches[0][2]);
  if (maximum <= 0 || current < 0 || current > maximum) return { ok: false, raw, parserVersion: QUOTA_PARSER_VERSION, reason: 'out_of_range' };
  return { ok: true, raw, current, maximum, parserVersion: QUOTA_PARSER_VERSION };
}

export function quotaPollDelays() {
  return [...Array(20).fill(250), ...Array(25).fill(1000)];
}

/**
 * Poll the allowance text until it drops by exactly one.
 *
 * The live page was seen (R01, 2026-11-11) to keep the old count for the whole time an answer
 * is being written. `keepWaiting` lets the caller extend polling past the base schedule while
 * the answer is still in progress, followed by `graceReads` further one-second reads.
 * @param {{ok: boolean, current: number, maximum: number}} before parsed count before the send
 * @param {() => Promise<string>} readQuota reads the allowance text
 * @param {{sleep?: Function, now?: Function, selector?: string|null, keepWaiting?: (() => boolean)|null, graceReads?: number, maxExtendedReads?: number}} [options]
 * @returns {Promise<{ok: boolean, reason?: string, before?: object, after?: object, observations: object[]}>}
 */
export async function confirmQuotaDecrement(before, readQuota, { sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)), now = () => new Date().toISOString(), selector = null, keepWaiting = null, graceReads = 15, maxExtendedReads = 600 } = {}) {
  if (!before?.ok) return { ok: false, reason: 'invalid_baseline', observations: [] };
  const observations = [];
  const readOnce = async (delay) => {
    await sleep(delay);
    let raw = null;
    try { raw = await readQuota(); } catch { raw = null; }
    const parsed = parseQuota(raw);
    const observation = { ...parsed, timestamp: now(), sourceSelector: selector };
    observations.push(observation);
    if (!parsed.ok) return null;
    if (parsed.maximum !== before.maximum) return { ok: false, reason: 'maximum_changed', observations };
    const decrement = before.current - parsed.current;
    if (decrement === 1) return { ok: true, before, after: observation, observations };
    if (decrement > 1 || decrement < 0) return { ok: false, reason: decrement > 1 ? 'multi_decrement' : 'quota_increased', observations };
    return null;
  };
  for (const delay of quotaPollDelays()) {
    const decided = await readOnce(delay);
    if (decided) return decided;
  }
  if (keepWaiting) {
    let graceLeft = graceReads;
    for (let reads = 0; reads < maxExtendedReads && graceLeft > 0; reads += 1) {
      if (!keepWaiting()) graceLeft -= 1;
      const decided = await readOnce(1000);
      if (decided) return decided;
    }
  }
  return { ok: false, reason: observations.some((o) => o.ok) ? 'unchanged' : 'missing_or_malformed', observations };
}
