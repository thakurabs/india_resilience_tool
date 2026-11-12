/**
 * One-time operator authorisation for a list of reference probes (CHG-0841). It replaces the
 * typed `SEND <id>` confirmation for probes only; scored prompts P01-P08 keep the typed gate.
 * Each listed probe may be sent once, only with the exact text it had when authorised, and only
 * before the authorisation expires. The send ledger, quota proof and no-retry rules still apply.
 */
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { atomicWrite, canonicalJson, hashJson } from './canonical.mjs';
import { promptIdentity } from './browser.mjs';
import { findPrompt, readJson } from './config.mjs';

export const DEFAULT_AUTHORIZATION_DAYS = 30;
const MAX_AUTHORIZATION_DAYS = 90;

/**
 * Path of a campaign's authorisation file.
 * @param {{root: string}} paths campaign paths
 * @returns {string}
 */
export function authorizationPath(paths) { return join(paths.root, 'authorization.json'); }

/**
 * Write the authorisation for a campaign. Refuses to overwrite an existing one.
 * @param {{root: string}} paths campaign paths
 * @param {object} config loaded configuration
 * @param {{campaignId: string, probeIds: string[], authorizedBy: string, days?: number, now?: Date}} options
 * @returns {object} the written record
 */
export function createAuthorization(paths, config, { campaignId, probeIds, authorizedBy, days = DEFAULT_AUTHORIZATION_DAYS, now = new Date() }) {
  const path = authorizationPath(paths);
  if (existsSync(path)) throw new Error(`An authorisation already exists for ${campaignId}; it is immutable`);
  if (!existsSync(paths.campaign)) throw new Error(`Campaign ${campaignId} does not exist`);
  if (!Number.isFinite(days) || days <= 0 || days > MAX_AUTHORIZATION_DAYS) throw new Error(`Authorisation days must be between 1 and ${MAX_AUTHORIZATION_DAYS}`);
  if (!authorizedBy || !String(authorizedBy).trim()) throw new Error('Authorisation needs --by <who authorised it>');
  const ids = [...new Set(probeIds)];
  if (!ids.length || ids.length !== probeIds.length) throw new Error('Probe list must be non-empty and without duplicates');
  const probes = ids.map((id) => {
    const prompt = findPrompt(config, id);
    if (!prompt) throw new Error(`Unknown probe: ${id}`);
    if (prompt.kind !== 'probe') throw new Error(`${id} is a scored prompt; scored prompts keep the typed SEND confirmation`);
    return { id, sha256: promptIdentity(prompt.text).sha256 };
  });
  const record = { schemaVersion: 1, campaignId, authorizedBy: String(authorizedBy).trim(), createdAt: now.toISOString(),
    expiresAt: new Date(now.getTime() + days * 86400000).toISOString(), probes };
  record.hash = hashJson(record);
  atomicWrite(path, `${canonicalJson(record)}\n`);
  return record;
}

/**
 * Read and integrity-check a campaign's authorisation.
 * @param {{root: string}} paths
 * @param {string} campaignId
 * @returns {object}
 */
export function readAuthorization(paths, campaignId) {
  const path = authorizationPath(paths);
  if (!existsSync(path)) throw new Error(`No authorisation for ${campaignId}; run authorize first`);
  const record = readJson(path);
  const { hash, ...body } = record;
  if (hashJson(body) !== hash) throw new Error('Authorisation file has been altered');
  if (record.campaignId !== campaignId) throw new Error('Authorisation belongs to another campaign');
  return record;
}

/**
 * Decide whether one probe may be sent under the authorisation. Throws with the reason if not.
 * @param {object} authorization from readAuthorization
 * @param {object} config
 * @param {string} promptId
 * @param {object[]} ledgerRecords current campaign ledger records
 * @param {Date} [now]
 * @returns {{confirmation: string, source: string}}
 */
export function authorizeSend(authorization, config, promptId, ledgerRecords, now = new Date()) {
  if (now.getTime() >= Date.parse(authorization.expiresAt)) throw new Error(`Authorisation expired at ${authorization.expiresAt}`);
  const entry = authorization.probes.find((item) => item.id === promptId);
  if (!entry) throw new Error(`${promptId} is not in the authorisation`);
  const prompt = findPrompt(config, promptId);
  if (!prompt || promptIdentity(prompt.text).sha256 !== entry.sha256) throw new Error(`${promptId} text changed after it was authorised`);
  if (ledgerRecords.some((record) => record.promptId === promptId && record.state === 'click_attempt_persisted')) throw new Error(`${promptId} was already sent under this campaign`);
  return { confirmation: `SEND ${promptId}`, source: `authorization:${authorization.hash.slice(0, 16)}` };
}
