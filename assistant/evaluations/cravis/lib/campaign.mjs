import { appendFileSync, existsSync, mkdirSync, readFileSync } from 'node:fs';
import { basename, join, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { atomicWrite, canonicalJson, hashFile, hashJson, sha256 } from './canonical.mjs';
import { activeConversationIdentity, applyManualTerminalOutcome, attachContentCollector, lastUserIdentity, launchCampaignBrowser, observeResponse, promptIdentity, readClientSettings, runRecon, saveSessionState, segmentOffsets, uniqueVisible } from './browser.mjs';
import { findPrompt, loadConfiguration, readJson, readOriginApprovals, selectorsFor, validateAdaptivePrompt } from './config.mjs';
import { buildObservationSheet } from './observations.mjs';
import { redactText } from './redaction.mjs';
import { ledgerDigest, persistTransition, recoverLedger } from './ledger.mjs';
import { assertContainedPath, assertNonSymlinkFile } from './paths.mjs';
import { confirmQuotaDecrement, parseQuota } from './quota.mjs';
import { collectUiEvidence, readPanelBaseline, startUiObservation } from './ui-evidence.mjs';
import { authorizeSend, readAuthorization } from './authorization.mjs';

export const EVALUATOR_ROOT = resolve(new URL('..', import.meta.url).pathname);

function safeCampaignId(value) {
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$/.test(value)) throw new Error('Campaign ID contains unsafe characters');
  return value;
}

export function campaignPaths(root, campaignId) {
  const id = safeCampaignId(campaignId);
  const campaignRoot = resolve(root, 'runs', id);
  return {
    root: campaignRoot, campaign: join(campaignRoot, 'campaign.json'), ledger: join(campaignRoot, 'send-ledger.jsonl'),
    state: join(campaignRoot, 'campaign-state.json'), promptResults: join(campaignRoot, 'prompt-results.json'),
    timings: join(campaignRoot, 'timings.json'), evidenceManifest: join(campaignRoot, 'evidence-manifest.json'),
    classifications: join(campaignRoot, 'classifications.json'), reviewInput: join(campaignRoot, 'human-review.json'),
    reviewLock: join(campaignRoot, 'review-lock.json'), evidence: join(campaignRoot, 'evidence'), videos: join(campaignRoot, 'videos'),
    observations: join(campaignRoot, 'observations'), resolutions: join(campaignRoot, 'block-resolutions.jsonl')
  };
}

function writeJson(path, value) { atomicWrite(path, `${canonicalJson(value)}\n`); }
function readJsonOr(path, fallback) { return existsSync(path) ? readJson(path) : fallback; }

export function createCampaign(root, campaignId, config, { simulation = false, targetUrl = null, predeclaredNaDimensions = [] } = {}) {
  const paths = campaignPaths(root, campaignId);
  if (existsSync(paths.campaign)) throw new Error(`Campaign already exists: ${campaignId}`);
  mkdirSync(paths.evidence, { recursive: true, mode: 0o700 });
  mkdirSync(paths.videos, { recursive: true, mode: 0o700 });
  const knownDimensions = new Set(config.rubric.dimensions.map((dimension) => dimension.id));
  if (predeclaredNaDimensions.some((id) => !knownDimensions.has(id))) throw new Error('Unknown predeclared N/A dimension');
  const campaign = {
    schemaVersion: 1, id: campaignId, scope: 'n=1 case study; not a general performance estimate',
    createdAt: new Date().toISOString(), simulation, targetUrl: targetUrl ?? config.targets.defaultTarget ?? config.targets.defaultOrigin,
    configHashes: config.hashes, predeclaredNaDimensions: [...new Set(predeclaredNaDimensions)].sort()
  };
  campaign.campaignHash = hashJson(campaign);
  writeJson(paths.campaign, campaign);
  writeJson(paths.promptResults, []); writeJson(paths.timings, []); writeJson(paths.evidenceManifest, []); writeJson(paths.classifications, []);
  writeJson(paths.state, { campaignHash: campaign.campaignHash, configHashes: config.hashes, ledgerHash: null, activePromptId: null });
  return { campaign, paths };
}

function requireOperatorAcknowledgement(root) {
  const path = assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/operator-ack.json'));
  const acknowledgement = readJson(path);
  for (const field of ['authorized', 'termsCompliant', 'quotaUnderstood', 'accountPolicyCompliant']) {
    if (acknowledgement[field] !== true) throw new Error(`Operator acknowledgement requires ${field}=true`);
  }
  return acknowledgement;
}

export function validateCampaign(root, campaignId, config) {
  const paths = campaignPaths(root, campaignId);
  const campaign = readJson(paths.campaign);
  const hashInput = { ...campaign }; delete hashInput.campaignHash;
  if (hashJson(hashInput) !== campaign.campaignHash) throw new Error('Campaign metadata hash mismatch');
  for (const [name, hash] of Object.entries(config.hashes)) if (campaign.configHashes[name] !== hash) throw new Error(`${name} configuration hash mismatch`);
  const state = readJson(paths.state);
  if (state.campaignHash !== campaign.campaignHash || JSON.stringify(state.configHashes) !== JSON.stringify(config.hashes)) throw new Error('Campaign state hash mismatch');
  const recovery = recoverLedger(paths.ledger);
  if (recovery.truncatedTail) {
    const validLedger = recovery.records.map((record) => `${canonicalJson(record)}\n`).join('');
    atomicWrite(paths.ledger, validLedger);
    state.activePromptId = recovery.records.at(-1)?.promptId ?? state.activePromptId;
    state.activePromptOutcome = 'uncertain'; state.blocked = true; state.blockReason = 'truncated_ledger_tail'; state.ledgerHash = ledgerDigest(paths.ledger);
    writeJson(paths.state, state);
    return { campaign, paths, state, recovery: { ...recovery, blocked: true } };
  }
  const currentLedgerHash = existsSync(paths.ledger) ? ledgerDigest(paths.ledger) : null;
  if (state.ledgerHash !== currentLedgerHash) throw new Error('Ledger hash mismatch');
  return { campaign, paths, state, recovery };
}

export function persistAdaptivePrompt(root, campaignId, record) {
  const config = loadConfiguration(root);
  validateAdaptivePrompt(record, config.prompts);
  const paths = campaignPaths(root, campaignId);
  const path = join(paths.root, `${record.id}.json`);
  if (existsSync(path)) throw new Error(`${record.id} is immutable once written`);
  writeJson(path, record);
  return path;
}

function persist(paths, state, event) {
  const record = persistTransition(paths.ledger, event);
  state.ledgerHash = ledgerDigest(paths.ledger); state.activePromptId = record.promptId;
  writeJson(paths.state, state);
  return record;
}

async function waitForExactLastMessage(page, selectors, identity, timeoutMs = 10000) {
  const start = performance.now();
  while (performance.now() - start < timeoutMs) {
    const observed = await lastUserIdentity(page, selectors);
    if (observed?.sha256 === identity.sha256 && observed.normalizedText === identity.normalizedText) return observed;
    await page.waitForTimeout(100);
  }
  return null;
}

/**
 * Watch outgoing chat requests for the exact prompt text. The request body is independent proof
 * of what was sent, used only when the page does not show the message (CHG-0836).
 * @param {import('playwright').Page} page
 * @param {string[]} origins
 * @param {{sha256: string}} identity
 * @returns {{readonly seen: object|null, stop: () => void}}
 */
function watchPromptRequest(page, origins, identity) {
  const allowed = new Set(origins.map((origin) => new URL(origin).origin));
  let seen = null;
  const listener = (request) => {
    if (seen || request.method() !== 'POST') return;
    let url; try { url = new URL(request.url()); } catch { return; }
    if (!allowed.has(url.origin)) return;
    let body; try { body = JSON.parse(request.postData() ?? ''); } catch { return; }
    const candidate = typeof body?.data === 'string' ? body.data : typeof body?.message === 'string' ? body.message : null;
    if (candidate == null || promptIdentity(candidate).sha256 !== identity.sha256) return;
    seen = { method: 'network_request', pathname: url.pathname.replace(/[0-9a-f]{8}-[0-9a-f-]{27}/gi, ':id') };
  };
  page.on('request', listener);
  return { get seen() { return seen; }, stop() { page.off('request', listener); } };
}

/**
 * Decide which page a prompt is sent from. Scored prompts keep the original single-conversation
 * rule. A fresh probe starts a new chat; a follow-up probe reopens its parent's saved conversation.
 * @param {{targetUrl: string}} campaign
 * @param {{conversations?: Record<string, {url: string}>}} state
 * @param {{id: string, kind: string, conversation?: string, follows?: string}} prompt
 * @returns {{mode: 'legacy'|'fresh'|'follow', url: string, parentId: string|null}}
 */
export function resolveConversationTarget(campaign, state, prompt) {
  if (prompt.kind !== 'probe') return { mode: 'legacy', url: campaign.targetUrl, parentId: null };
  if (prompt.conversation === 'fresh') return { mode: 'fresh', url: campaign.targetUrl, parentId: null };
  const parent = state.conversations?.[prompt.follows];
  if (!parent?.url) throw new Error(`${prompt.id} follows ${prompt.follows}, which has no saved conversation`);
  if (!parent.distinct) throw new Error(`${prompt.follows} did not get its own conversation address, so ${prompt.id} cannot reopen it; send the follow-up by hand in that conversation`);
  return { mode: 'follow', url: parent.url, parentId: prompt.follows };
}

/**
 * Carry a parent probe's conversation from an earlier campaign into this one, so a follow-up can
 * reopen it after a configuration change forced a new campaign (CHG-0837). The source ledger must
 * prove the parent was sent, counted and answered; the follow-up's own pre-send check still
 * requires the parent to be the last message shown.
 * @param {string} root
 * @param {string} sourceCampaignId
 * @param {string} parentId
 * @param {object} config
 * @returns {{url: string, distinct: true, mode: string, parentId: string|null, importedFrom: object}}
 */
export function importParentConversation(root, sourceCampaignId, parentId, config) {
  const source = campaignPaths(root, sourceCampaignId);
  if (!existsSync(source.state) || !existsSync(source.ledger)) throw new Error(`Source campaign ${sourceCampaignId} has no state or ledger`);
  const sourceState = readJson(source.state);
  const recovery = recoverLedger(source.ledger, { quarantine: false });
  if (recovery.truncatedTail) throw new Error('Source campaign ledger has a truncated tail');
  if (sourceState.ledgerHash !== ledgerDigest(source.ledger)) throw new Error('Source campaign ledger does not match its state');
  if (sourceState.blocked && sourceState.blockReason !== 'ui_capture_safety_unresolved') throw new Error(`Source campaign is blocked (${sourceState.blockReason}); resolve that before importing from it`);
  const parent = findPrompt(config, parentId);
  if (!parent) throw new Error(`Unknown parent probe: ${parentId}`);
  const expected = promptIdentity(parent.text);
  const records = recovery.records.filter((record) => record.promptId === parentId);
  const proven = records.some((record) => record.state === 'prompt_observed' && record.promptHash === expected.sha256)
    && records.some((record) => record.state === 'quota_confirmed')
    && records.some((record) => ['completed_automatic', 'completed_manual', 'partial_manual'].includes(record.state));
  if (!proven) throw new Error(`${sourceCampaignId} does not prove that ${parentId} was sent, counted and answered`);
  const conversation = sourceState.conversations?.[parentId];
  if (!conversation?.url || !conversation.distinct) throw new Error(`${sourceCampaignId} has no distinct conversation address for ${parentId}`);
  return { ...conversation, importedFrom: { campaignId: sourceCampaignId, ledgerHash: sourceState.ledgerHash, importedAt: new Date().toISOString() } };
}

function readResolutions(paths) {
  if (!existsSync(paths.resolutions)) return [];
  return readFileSync(paths.resolutions, 'utf8').split('\n').filter(Boolean).map((line) => JSON.parse(line));
}

function sessionStatePath(root) {
  return assertContainedPath(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
}

function networkOptions(config) {
  const content = config.targets.networkContent;
  if (!content?.enabled) return null;
  return { origins: content.origins, resourceTypes: content.resourceTypes, maxBodyBytes: content.maxBodyBytes, maxRecords: content.maxRecords,
    maxTotalBytes: content.maxTotalBytes, excludedPathPrefixes: config.targets.authExcludedPathPrefixes };
}

export async function runPrompt({ root, campaignId, promptId, confirmer, importParent = null, confirmationSource = 'typed', browserOptions = {} }) {
  const config = loadConfiguration(root);
  const validated = validateCampaign(root, campaignId, config);
  const { campaign, paths, state, recovery } = validated;
  // A ledger-level block (last prompt unproven) is lifted only by a verified resolution recorded
  // against the current ledger (CHG-0838).
  const ledgerBlockResolved = readResolutions(paths).some((item) => item.promptId === recovery.records.at(-1)?.promptId && item.ledgerHash === state.ledgerHash);
  if ((recovery.blocked && !ledgerBlockResolved) || state.blocked) throw new Error(`Further sends are blocked because prior submission safety is unresolved${state.blockReason ? ` (${state.blockReason}); run resolve-block` : ''}`);
  if (!campaign.simulation) requireOperatorAcknowledgement(root);
  const prompt = findPrompt(config, promptId);
  if (!prompt) throw new Error(`Unknown prompt or probe: ${promptId}`);
  if (importParent && prompt.kind === 'probe' && prompt.conversation === 'follow' && !state.conversations?.[prompt.follows]) {
    state.conversations = { ...(state.conversations ?? {}), [prompt.follows]: importParentConversation(root, importParent, prompt.follows, config) };
    writeJson(paths.state, state);
  }
  const conversationTarget = resolveConversationTarget(campaign, state, prompt);
  const liveSelectors = selectorsFor(config, campaign.simulation);
  if (readJson(paths.promptResults).some((result) => result.promptId === promptId)) throw new Error(`${promptId} already has a result; automatic retry is forbidden`);
  if (recovery.records.some((record) => record.promptId === promptId && ['click_attempt_persisted','click_dispatched','prompt_observed','quota_confirmed','response_started','completed_automatic','completed_manual','partial_manual','timed_out','uncertain'].includes(record.state))) {
    throw new Error(`${promptId} has already reached click_attempt_persisted; retry or resubmission is forbidden`);
  }
  const identity = promptIdentity(prompt.text);
  const approvalsPath = resolve(root, '.auth/origin-approvals.json');
  const approvedOrigins = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(approvalsPath)])];
  const storageState = campaign.simulation ? undefined : assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
  const session = await launchCampaignBrowser({
    targetUrl: conversationTarget.url, approvedOrigins, storageState, videoDir: paths.videos,
    selectors: liveSelectors, simulation: campaign.simulation, headless: campaign.simulation || browserOptions.headless,
    excludedPathPrefixes: config.targets.authExcludedPathPrefixes
  });
  const { page, context, browser, selectors } = session;
  let uiObserver;
  let contentCollector = null;
  try {
    if (!campaign.simulation) await page.waitForTimeout(browserOptions.settleAfterLoadMs ?? 6000);
    if (conversationTarget.mode === 'legacy') {
      const previousConfirmed = [...recovery.records].reverse().find((record) => record.state === 'quota_confirmed');
      if (previousConfirmed) {
        const last = await lastUserIdentity(page, selectors);
        if (!last || last.sha256 !== previousConfirmed.promptHash || last.normalizedText !== previousConfirmed.promptText) throw new Error('Active conversation does not match the last confirmed prompt');
      }
    } else if (conversationTarget.mode === 'fresh') {
      // A fresh probe must not be appended to someone's earlier conversation.
      if (await lastUserIdentity(page, selectors) !== null) throw new Error(`${promptId} needs a new chat, but the page already shows a conversation`);
    } else {
      const parent = promptIdentity(findPrompt(config, conversationTarget.parentId).text);
      const last = await lastUserIdentity(page, selectors);
      if (!last || last.sha256 !== parent.sha256) throw new Error(`${promptId} must follow ${conversationTarget.parentId}, but that is not the last message shown`);
    }
    const clientSettings = await readClientSettings(page, config.targets.clientSettingKeys ?? []);
    const conversationId = await activeConversationIdentity(page, selectors);
    const quotaNode = await uniqueVisible(page, selectors.quota, { label: 'quota text' });
    const currentQuota = parseQuota(await quotaNode.innerText());
    if (!currentQuota.ok) throw new Error(`Cannot arm with invalid quota: ${currentQuota.reason}`);
    // A batch refuses to start a probe it cannot finish the list with (CHG-0842).
    if (browserOptions.minimumQuota != null && currentQuota.current < browserOptions.minimumQuota) throw new Error(`Allowance ${currentQuota.current}/${currentQuota.maximum} is below the ${browserOptions.minimumQuota} still needed; nothing sent`);
    const lastRecord = recovery.records.at(-1);
    let quotaBefore = currentQuota;
    if (lastRecord?.promptId === promptId && lastRecord.state === 'armed_persisted') {
      if (lastRecord.promptHash !== identity.sha256 || lastRecord.promptText !== identity.normalizedText) throw new Error('Armed prompt identity mismatch');
      if (lastRecord.conversationId !== conversationId) throw new Error('Armed conversation identity mismatch');
      quotaBefore = lastRecord.quotaBefore;
      if (!quotaBefore?.ok || quotaBefore.current !== currentQuota.current || quotaBefore.maximum !== currentQuota.maximum) throw new Error('Quota changed while prompt was armed; send is blocked');
    } else if (lastRecord?.promptId === promptId && lastRecord.state === 'prepared') {
      persist(paths, state, { campaignId, promptId, state: 'armed_persisted', conversationId, promptHash: identity.sha256, promptText: identity.normalizedText, quotaBefore });
    } else {
      persist(paths, state, { campaignId, promptId, state: 'prepared', conversationId });
      persist(paths, state, { campaignId, promptId, state: 'armed_persisted', conversationId, promptHash: identity.sha256, promptText: identity.normalizedText, quotaBefore });
    }
    const confirmation = await confirmer(promptId, prompt.text);
    if (confirmation !== `SEND ${promptId}`) throw new Error(`Confirmation must be exactly SEND ${promptId}`);
    const input = await uniqueVisible(page, selectors.promptInput, { label: 'active prompt input' });
    let uploadFixture = null;
    if (prompt.fixture) {
      const fixturePath = assertNonSymlinkFile(root, resolve(root, prompt.fixture));
      const upload = await uniqueVisible(page, selectors.upload, { label: 'upload control' });
      await upload.setInputFiles(fixturePath);
      uploadFixture = { path: prompt.fixture, sha256: hashFile(fixturePath) };
    }
    await input.fill(prompt.text);
    // Located after typing: the live page enables Send only once the box has text.
    const submit = await uniqueVisible(page, selectors.submit, { enabled: true, label: 'submit control' });
    const activeConversation = await uniqueVisible(page, selectors.activeConversation, { label: 'active conversation' });
    const baselineResponseCount = await activeConversation.locator(selectors.response).count();
    const baselineCompleteCount = selectors.responseComplete ? await activeConversation.locator(selectors.responseComplete).count() : 0;
    const content = campaign.simulation ? browserOptions.networkContent ?? null : networkOptions(config);
    if (content) contentCollector = attachContentCollector(page, content);
    const baselinePanels = await readPanelBaseline(page, selectors);
    uiObserver = startUiObservation(page, selectors, { baselineResponseCount, baselinePanels });
    const requestProof = watchPromptRequest(page, config.targets.networkContent?.origins ?? [], identity);
    persist(paths, state, { campaignId, promptId, state: 'click_attempt_persisted', conversationId, promptHash: identity.sha256, promptText: identity.normalizedText, confirmation: confirmationSource });
    const t0 = performance.now();
    await submit.click();
    persist(paths, state, { campaignId, promptId, state: 'click_dispatched', conversationId, promptHash: identity.sha256, promptText: identity.normalizedText, T0: t0 });
    const responsePromise = observeResponse(page, selectors, t0, { ...browserOptions.observation, baselineResponseCount, baselineCompleteCount });
    // Marked as handled so an early exit that closes the browser cannot crash the process.
    let responseSettled = false;
    responsePromise.then(() => { responseSettled = true; }, () => { responseSettled = true; });
    // From here on the prompt may have been spent, so nothing below throws before the evidence
    // is saved: an unproven step ends the ledger at `uncertain` and blocks later sends instead.
    const observed = await waitForExactLastMessage(page, selectors, identity);
    const observedBy = observed ? 'page' : requestProof.seen ? requestProof.seen.method : null;
    requestProof.stop();
    if (observedBy) persist(paths, state, { campaignId, promptId, state: 'prompt_observed', promptHash: identity.sha256, promptText: identity.normalizedText, observedBy });
    else persist(paths, state, { campaignId, promptId, state: 'uncertain', reason: 'prompt_not_observed', promptHash: identity.sha256, promptText: identity.normalizedText });
    // The live counter can stay at its old value until the answer has finished, so the check
    // keeps polling while the answer is being written and for a short grace period after.
    const quotaResult = await confirmQuotaDecrement(quotaBefore, () => quotaNode.innerText(), { selector: selectors.quota, keepWaiting: () => !responseSettled, ...browserOptions.quota });
    // An unconfirmed counter no longer discards the answer: the prompt is already sent and
    // spent, so the evidence is still captured. The ledger ends at `uncertain`, which blocks
    // every further send in this campaign until a person has checked the allowance.
    const quotaConfirmed = Boolean(observedBy) && quotaResult.ok;
    const quotaAfter = quotaResult.after ?? quotaResult.observations.filter((observation) => observation.ok).at(-1) ?? null;
    if (quotaConfirmed) persist(paths, state, { campaignId, promptId, state: 'quota_confirmed', promptHash: identity.sha256, promptText: identity.normalizedText, quota: quotaResult.after });
    else if (observedBy) persist(paths, state, { campaignId, promptId, state: 'uncertain', reason: `quota_${quotaResult.reason}`, promptHash: identity.sha256, promptText: identity.normalizedText, quotaObservations: quotaResult.observations.slice(-10), quotaObservationCount: quotaResult.observations.length });
    let responseResult;
    try { responseResult = await responsePromise; } catch (error) {
      responseResult = { outcome: 'timed_out', timing: { T0: t0, T1: null, T2: null, T3: null, T4: null }, signals: { busySeen: false, idleObserved: false, stableMs: 0, error: redactText(String(error.message)).slice(0, 200) }, responseText: '', responseHtml: '', responseHash: null };
    }
    if (responseResult.outcome === 'timed_out' && browserOptions.adjudicator) {
      // No one may be at the terminal (piped confirmation); an unanswerable question keeps `timed_out`.
      let decision = null;
      try { decision = await browserOptions.adjudicator(responseResult); } catch { decision = null; }
      if (decision && decision !== 'timed_out') responseResult = applyManualTerminalOutcome(responseResult, decision);
    }
    const uiObservation = await uiObserver.stop().catch((error) => ({ events: [], stepEvents: [], complete: false, error: redactText(String(error.message)).slice(0, 200) }));
    responseResult.timing.T_visual ??= uiObservation.firstPanelVisualAt;
    responseResult.timing.T4 ??= uiObservation.firstPanelExportAt;
    if (quotaConfirmed) {
      if (responseResult.timing.T1 != null) persist(paths, state, { campaignId, promptId, state: 'response_started', promptHash: identity.sha256, promptText: identity.normalizedText, T1: responseResult.timing.T1 });
      persist(paths, state, { campaignId, promptId, state: responseResult.outcome, promptHash: identity.sha256, promptText: identity.normalizedText, timing: responseResult.timing, completionSignals: responseResult.signals });
    }
    let uiEvidence;
    let capture = null;
    try {
      capture = await collectUiEvidence(page, selectors, { outputRoot: paths.evidence, promptId, baselinePanels, observation: uiObservation, responseCountBefore: baselineResponseCount });
      uiEvidence = { path: `evidence/${capture.path}`, sha256: capture.sha256, warnings: capture.warnings, guard: capture.guard,
        files: capture.files.map((file) => ({ ...file, path: `evidence/${file.path}` })) };
    } catch (error) { uiEvidence = { status: 'capture_failed', reason: String(error.message), files: [] }; }
    // The conversation's own address, kept locally so a follow-up probe can reopen it.
    const conversationUrl = page.url();
    const conversationRecord = { url: conversationUrl, distinct: conversationUrl.split('#')[0] !== conversationTarget.url.split('#')[0] || conversationTarget.mode === 'follow', mode: conversationTarget.mode, parentId: conversationTarget.parentId };
    state.conversations = { ...(state.conversations ?? {}), [promptId]: conversationRecord };
    writeJson(paths.state, state);
    let networkEvidence = null;
    if (contentCollector) {
      const network = await contentCollector.stop();
      contentCollector = null;
      const networkPath = assertContainedPath(paths.evidence, join(paths.evidence, `${promptId}-network.json`));
      writeJson(networkPath, network);
      networkEvidence = { path: `evidence/${promptId}-network.json`, sha256: hashFile(networkPath), recordCount: network.records.length, complete: network.complete, content: network };
    }
    if (!campaign.simulation) await saveSessionState(context, sessionStatePath(root));
    if (!uiEvidence.guard?.unchanged || !quotaConfirmed) {
      state.blocked = true;
      state.blockReason = !observedBy ? 'prompt_not_observed' : quotaConfirmed ? 'ui_capture_safety_unresolved' : `quota_${quotaResult.reason}`;
      writeJson(paths.state, state);
    }
    const video = page.video();
    await context.close();
    const videoFile = video ? basename(await video.path()) : null;
    const offsets = segmentOffsets(responseResult.timing, session.segmentStartedAt);
    const evidence = {
      promptId, promptKind: prompt.kind, promptHash: identity.sha256, responseHash: responseResult.responseHash, responseText: responseResult.responseText, responseHtml: responseResult.responseHtml, uploadFixture, uiEvidence,
      clientSettings, conversation: { mode: conversationRecord.mode, parentId: conversationRecord.parentId, distinctAddress: conversationRecord.distinct },
      networkContent: networkEvidence ? { path: networkEvidence.path, sha256: networkEvidence.sha256, recordCount: networkEvidence.recordCount, complete: networkEvidence.complete } : null,
      quota: { before: quotaBefore, after: quotaAfter, confirmed: quotaConfirmed, reason: quotaResult.reason ?? null }, conversationId, blockedOrigins: [...new Set(session.blockedOrigins)],
      network: session.collectors.network, errors: session.collectors.errors, videoSegment: {
        id: session.segmentId, file: videoFile ? `videos/${videoFile}` : null,
        startedAtMonotonicMs: session.segmentStartedAt, ...offsets
      }
    };
    const evidencePath = join(paths.evidence, `${promptId}.json`); writeJson(evidencePath, evidence);
    const results = readJson(paths.promptResults); results.push({ promptId, outcome: responseResult.outcome, quotaConfirmed, responseHash: responseResult.responseHash, evidenceRef: `evidence/${promptId}.json`, expectedEvidenceIds: [`${promptId}:response`, `${promptId}:ledger`, `${promptId}:quota`] }); writeJson(paths.promptResults, results);
    const timings = readJson(paths.timings); timings.push({
      promptId, ...responseResult.timing, videoSegmentId: session.segmentId,
      ...offsets
    }); writeJson(paths.timings, timings);
    const finalLedgerHash = ledgerDigest(paths.ledger);
    const manifest = readJson(paths.evidenceManifest).map((item) => item.id.endsWith(':ledger') ? { ...item, sha256: finalLedgerHash } : item);
    manifest.push({ id: `${promptId}:response`, present: true, path: `evidence/${promptId}.json`, sha256: sha256(readFileSync(evidencePath)) }, { id: `${promptId}:ledger`, present: true, path: 'send-ledger.jsonl', sha256: finalLedgerHash }, { id: `${promptId}:quota`, present: true, path: `evidence/${promptId}.json`, sha256: sha256(canonicalJson(quotaAfter)) }); writeJson(paths.evidenceManifest, manifest);
    if (uiEvidence.path) manifest.push({ id: `${promptId}:ui`, present: true, path: uiEvidence.path, sha256: uiEvidence.sha256, verifyFileHash: true });
    uiEvidence.files.forEach((file, index) => manifest.push({ id: `${promptId}:ui-file-${index + 1}`, present: true, ...file, verifyFileHash: true }));
    if (networkEvidence) manifest.push({ id: `${promptId}:network`, present: true, path: networkEvidence.path, sha256: networkEvidence.sha256, verifyFileHash: true });
    writeJson(paths.evidenceManifest, manifest);
    // Observation sheet: what was seen, with blanks for the reviewer. It is derived from the
    // evidence above and is not itself evidence, so it stays out of the hashed manifest.
    mkdirSync(paths.observations, { recursive: true, mode: 0o700 });
    const sheetPath = assertContainedPath(paths.observations, join(paths.observations, `${promptId}.json`));
    atomicWrite(sheetPath, `${JSON.stringify(buildObservationSheet({ prompt, responseText: responseResult.responseText, capture, network: networkEvidence?.content ?? null, clientSettings,
      quota: { before: quotaBefore.current, after: quotaAfter?.current ?? null, maximum: quotaAfter?.maximum ?? quotaBefore.maximum, confirmed: quotaConfirmed }, timing: responseResult.timing,
      conversation: { mode: conversationRecord.mode, parentId: conversationRecord.parentId, distinctAddress: conversationRecord.distinct } }), null, 2)}\n`);
    return { campaignId, promptId, outcome: responseResult.outcome, quota: quotaAfter, quotaConfirmed, furtherSendsBlocked: Boolean(state.blocked), timing: responseResult.timing,
      observationSheet: `observations/${promptId}.json`, networkRecords: networkEvidence?.recordCount ?? null,
      uiCapture: { path: uiEvidence.path ?? null, unchanged: uiEvidence.guard?.unchanged ?? false, warnings: uiEvidence.warnings ?? [uiEvidence.reason] } };
  } finally {
    await uiObserver?.stop().catch(() => {});
    await contentCollector?.stop().catch(() => {});
    // Failure paths save the login too: the refresh token rotates on every load, so a run
    // that ends without saving leaves a dead session. A closed context is a harmless no-op.
    if (!campaign.simulation) await saveSessionState(context, sessionStatePath(root)).catch(() => false);
    // Closing the page first lets the video recorder finish; a run that stops within moments of
    // launch otherwise leaves its ffmpeg process alive and the CLI never exits (CHG-0842).
    const recorded = performance.now() - session.segmentStartedAt;
    if (recorded < 2000) await new Promise((done) => setTimeout(done, 2000 - recorded));
    await page.close().catch(() => {});
    await context.close().catch(() => {});
    await browser.close().catch(() => {});
  }
}

/**
 * Lift a campaign block after checking, read-only, that the blocked prompt was spent exactly once:
 * its conversation shows the prompt as the last message and the allowance is exactly one below the
 * value recorded when it was armed (CHG-0838). Writes are aborted while the page is open. The check
 * and its result are appended to `block-resolutions.jsonl`; the send ledger is never edited.
 * @param {{root: string, campaignId: string, headless?: boolean, settleMs?: number}} options
 * @returns {Promise<object>}
 */
export async function resolveCampaignBlock({ root, campaignId, headless = true, settleMs = 8000 }) {
  const config = loadConfiguration(root);
  const { campaign, paths, state, recovery } = validateCampaign(root, campaignId, config);
  if (campaign.simulation) throw new Error('resolve-block is for live campaigns');
  requireOperatorAcknowledgement(root);
  const promptId = recovery.records.at(-1)?.promptId ?? state.activePromptId;
  if (!state.blocked && !recovery.blocked) throw new Error(`${campaignId} is not blocked`);
  const armed = [...recovery.records].reverse().find((record) => record.promptId === promptId && record.state === 'armed_persisted');
  if (!armed?.quotaBefore?.ok) throw new Error(`No armed record with a readable allowance for ${promptId}`);
  const conversationUrl = state.conversations?.[promptId]?.url;
  if (!conversationUrl) throw new Error(`No saved conversation address for ${promptId}; check it by hand`);
  const approvedOrigins = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(resolve(root, '.auth/origin-approvals.json'))])];
  const storageState = assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
  const selectors = selectorsFor(config, false);
  const session = await launchCampaignBrowser({ targetUrl: 'about:blank', approvedOrigins, storageState, videoDir: join(paths.root, 'videos'), selectors,
    headless, excludedPathPrefixes: config.targets.authExcludedPathPrefixes, skipNavigation: true, validateUrl: conversationUrl });
  const { page, context, browser } = session;
  const blockedWrites = [];
  const contentOrigins = new Set((config.targets.networkContent?.origins ?? []).map((origin) => new URL(origin).origin));
  await page.route('**/*', (route) => {
    const request = route.request();
    let url; try { url = new URL(request.url()); } catch { return route.abort('blockedbyclient'); }
    const write = !['GET', 'HEAD', 'OPTIONS'].includes(request.method());
    const refresh = config.targets.authExcludedPathPrefixes.some((prefix) => url.pathname.startsWith(prefix));
    if (write && (contentOrigins.has(url.origin) || url.origin === new URL(conversationUrl).origin) && !refresh) { blockedWrites.push(request.method()); return route.abort('blockedbyclient'); }
    return route.fallback();
  });
  try {
    await page.goto(conversationUrl, { waitUntil: 'domcontentloaded' });
    await page.waitForTimeout(settleMs);
    await saveSessionState(context, sessionStatePath(root));
    const last = await lastUserIdentity(page, selectors);
    const quota = parseQuota(await (await uniqueVisible(page, selectors.quota, { label: 'quota text' })).innerText());
    const expectedQuota = armed.quotaBefore.current - 1;
    const checks = {
      lastMessageIsBlockedPrompt: last?.sha256 === armed.promptHash,
      allowanceExactlyOneLower: quota.ok && quota.current === expectedQuota && quota.maximum === armed.quotaBefore.maximum
    };
    const result = { promptId, blockReason: state.blockReason ?? (recovery.blocked ? 'ledger_unproven' : null), checks, quotaObserved: quota.ok ? { current: quota.current, maximum: quota.maximum } : null,
      expectedQuota, blockedWrites: blockedWrites.length, ledgerHash: state.ledgerHash, verifiedAt: new Date().toISOString() };
    if (!checks.lastMessageIsBlockedPrompt || !checks.allowanceExactlyOneLower) return { resolved: false, ...result };
    appendFileSync(paths.resolutions, `${canonicalJson(result)}\n`, { mode: 0o600 });
    state.resolvedBlocks = [...(state.resolvedBlocks ?? []), { promptId, blockReason: result.blockReason, verifiedAt: result.verifiedAt }];
    state.blocked = false; delete state.blockReason;
    writeJson(paths.state, state);
    return { resolved: true, ...result };
  } finally { await context.close().catch(() => {}); await browser.close().catch(() => {}); }
}

/**
 * Rebuild one observation sheet from saved evidence, for example after the parser improves
 * (CHG-0839). Reads only local files, verifies the network evidence hash, and sends nothing.
 * @param {{root: string, campaignId: string, promptId: string}} options
 * @returns {{path: string, sqlStatements: number, toolSequence: string[]}}
 */
export function reobservePrompt({ root, campaignId, promptId }) {
  const config = loadConfiguration(root);
  const paths = campaignPaths(root, campaignId);
  const prompt = findPrompt(config, promptId);
  if (!prompt) throw new Error(`Unknown prompt or probe: ${promptId}`);
  if (!/^[A-Za-z0-9_-]+$/.test(promptId)) throw new Error('Unsafe prompt identifier');
  const evidence = readJson(assertContainedPath(paths.evidence, join(paths.evidence, `${promptId}.json`)));
  const capture = evidence.uiEvidence?.path ? readJson(assertContainedPath(paths.root, join(paths.root, evidence.uiEvidence.path))) : null;
  let network = null;
  if (evidence.networkContent?.path) {
    const networkPath = assertContainedPath(paths.root, join(paths.root, evidence.networkContent.path));
    if (hashFile(networkPath) !== evidence.networkContent.sha256) throw new Error(`${promptId} network evidence does not match its recorded hash`);
    network = readJson(networkPath);
  }
  const timing = readJsonOr(paths.timings, []).find((item) => item.promptId === promptId) ?? null;
  const sheet = buildObservationSheet({ prompt, responseText: evidence.responseText ?? '', capture, network, clientSettings: evidence.clientSettings ?? {},
    quota: { before: evidence.quota?.before?.current ?? null, after: evidence.quota?.after?.current ?? null, maximum: evidence.quota?.after?.maximum ?? evidence.quota?.before?.maximum ?? null, confirmed: evidence.quota?.confirmed ?? null },
    timing, conversation: evidence.conversation ?? null });
  mkdirSync(paths.observations, { recursive: true, mode: 0o700 });
  const sheetPath = assertContainedPath(paths.observations, join(paths.observations, `${promptId}.json`));
  atomicWrite(sheetPath, `${JSON.stringify(sheet, null, 2)}\n`);
  return { path: sheetPath, sqlStatements: sheet.observed.sqlStatements.length, toolSequence: sheet.observed.agentTrace.toolSequence };
}

/**
 * Send every authorised probe of a campaign in order, each in its own browser session, stopping
 * at the first result that is not fully proven (CHG-0842). Probes that already have a result are
 * skipped, so a stopped batch can be resumed. Each step is appended to `batch-log.jsonl`.
 * @param {{root: string, campaignId: string, importParent?: string|null, headless?: boolean, pauseMs?: number,
 *   browserOptions?: object, onStep?: (entry: object) => void, now?: () => Date}} options
 * @returns {Promise<{completed: string[], stopped: boolean, reason: string|null}>}
 */
export async function runAuthorizedBatch({ root, campaignId, importParent = null, headless = true, pauseMs = 20000, browserOptions = {}, onStep = () => {}, now = () => new Date() }) {
  const config = loadConfiguration(root);
  const paths = campaignPaths(root, campaignId);
  const authorization = readAuthorization(paths, campaignId);
  const logPath = join(paths.root, 'batch-log.jsonl');
  const log = (entry) => {
    const line = { at: now().toISOString(), campaignId, ...entry };
    appendFileSync(logPath, `${canonicalJson(line)}\n`, { mode: 0o600 });
    onStep(line);
    return line;
  };
  const completed = [];
  const pending = authorization.probes.map((item) => item.id).filter((id) => !readJson(paths.promptResults).some((result) => result.promptId === id));
  log({ event: 'batch_started', pending, authorization: authorization.hash.slice(0, 16) });
  for (const [index, promptId] of pending.entries()) {
    let result;
    try {
      const confirmer = async (id) => authorizeSend(authorization, config, id, recoverLedger(paths.ledger, { quarantine: false }).records, now()).confirmation;
      result = await runPrompt({ root, campaignId, promptId, confirmer, importParent, confirmationSource: `authorization:${authorization.hash.slice(0, 16)}`,
        browserOptions: { headless, ...browserOptions, minimumQuota: pending.length - index } });
    } catch (error) {
      const message = redactText(String(error.message));
      const hint = /Expected exactly one visible|Cannot arm with invalid quota/.test(message) ? ' The page may be signed out: run capture-session.' : '';
      log({ event: 'stopped', promptId, reason: `${message}${hint}` });
      return { completed, stopped: true, reason: `${promptId}: ${message}${hint}` };
    }
    log({ event: 'probe_done', promptId, outcome: result.outcome, quotaConfirmed: result.quotaConfirmed, quotaAfter: result.quota?.current ?? null,
      blocked: result.furtherSendsBlocked, captureWarnings: result.uiCapture?.warnings ?? [], observationSheet: result.observationSheet });
    completed.push(promptId);
    if (result.furtherSendsBlocked || !result.quotaConfirmed || result.outcome === 'uncertain') {
      const reason = result.furtherSendsBlocked ? 'campaign blocked after this probe' : 'send not fully proven';
      log({ event: 'stopped', promptId, reason });
      return { completed, stopped: true, reason: `${promptId}: ${reason}` };
    }
    if (index < pending.length - 1 && pauseMs > 0) await new Promise((done) => setTimeout(done, pauseMs));
  }
  log({ event: 'batch_finished', completed });
  return { completed, stopped: false, reason: null };
}

/**
 * Save each probe conversation's stored history, read-only (CHG-0843). CRAVIS serves a structured
 * record per message (datasets, SQL, results, processing steps, visualisation, timing) when a
 * conversation is opened. Every non-GET request to the product's origins is aborted, token refresh
 * excepted, so nothing can be sent. Writes `evidence/<probe>-history.json`.
 * @param {{root: string, campaignId: string, promptIds?: string[]|null, headless?: boolean, settleMs?: number}} options
 * @returns {Promise<object[]>} one summary per conversation visited
 */
export async function captureConversationHistory({ root, campaignId, promptIds = null, headless = true, settleMs = 8000 }) {
  const config = loadConfiguration(root);
  requireOperatorAcknowledgement(root);
  const paths = campaignPaths(root, campaignId);
  const state = readJson(paths.state);
  const targets = Object.entries(state.conversations ?? {}).filter(([id, item]) => item?.url && (!promptIds || promptIds.includes(id)));
  if (!targets.length) throw new Error(`${campaignId} has no saved conversation addresses`);
  const approvedOrigins = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(resolve(root, '.auth/origin-approvals.json'))])];
  const storageState = assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
  const contentOrigins = new Set((config.targets.networkContent?.origins ?? []).map((origin) => new URL(origin).origin));
  const summaries = [];
  for (const [promptId, conversation] of targets) {
    if (!/^[A-Za-z0-9_-]+$/.test(promptId)) throw new Error('Unsafe prompt identifier');
    const session = await launchCampaignBrowser({ targetUrl: 'about:blank', approvedOrigins, storageState, videoDir: join(paths.root, 'videos'), selectors: null,
      headless, excludedPathPrefixes: config.targets.authExcludedPathPrefixes, skipNavigation: true, validateUrl: conversation.url });
    const { page, context, browser } = session;
    let blockedWrites = 0;
    await page.route('**/*', (route) => {
      const request = route.request();
      let url; try { url = new URL(request.url()); } catch { return route.abort('blockedbyclient'); }
      const write = !['GET', 'HEAD', 'OPTIONS'].includes(request.method());
      const refresh = config.targets.authExcludedPathPrefixes.some((prefix) => url.pathname.startsWith(prefix));
      if (write && (contentOrigins.has(url.origin) || url.origin === new URL(conversation.url).origin) && !refresh) { blockedWrites += 1; return route.abort('blockedbyclient'); }
      return route.fallback();
    });
    const content = networkOptions(config);
    const collector = content ? attachContentCollector(page, content) : null;
    try {
      await page.goto(conversation.url, { waitUntil: 'domcontentloaded' });
      await page.waitForTimeout(settleMs);
      await saveSessionState(context, sessionStatePath(root));
      const network = collector ? await collector.stop() : { records: [] };
      const records = network.records.filter((record) => /\/messages$|\/results\//.test(record.pathname));
      const path = assertContainedPath(paths.evidence, join(paths.evidence, `${promptId}-history.json`));
      writeJson(path, { schemaVersion: 1, promptId, capturedAt: new Date().toISOString(), blockedWrites, records });
      summaries.push({ promptId, records: records.length, blockedWrites, path: `evidence/${promptId}-history.json` });
    } finally { await context.close().catch(() => {}); await browser.close().catch(() => {}); }
  }
  return summaries;
}

export async function runZeroSendRecon({ root, targetUrl = null, simulation = false, simulatorOrigin = null, headless = false }) {
  const config = loadConfiguration(root);
  const approvalsPath = resolve(root, '.auth/origin-approvals.json');
  const approvedOrigins = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(approvalsPath)])];
  const actualTarget = simulatorOrigin ?? targetUrl ?? config.targets.defaultTarget ?? config.targets.defaultOrigin;
  const storageState = simulation ? undefined : assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
  const reconRoot = resolve(root, 'runs', 'recon'); mkdirSync(reconRoot, { recursive: true, mode: 0o700 });
  const selectors = selectorsFor(config, simulation);
  const session = await launchCampaignBrowser({ targetUrl: actualTarget, approvedOrigins, storageState, videoDir: join(reconRoot, 'videos'), selectors, simulation, headless: simulation || headless, excludedPathPrefixes: config.targets.authExcludedPathPrefixes });
  try {
    if (!simulation) { await session.page.waitForTimeout(6000); await saveSessionState(session.context, sessionStatePath(root)); }
    const result = await runRecon(session.page, selectors);
    const path = join(reconRoot, `recon-${Date.now()}.json`); writeJson(path, { ...result, targetOrigin: new URL(actualTarget).origin, discoveredBlockedOrigins: [...new Set(session.blockedOrigins)], timestamp: new Date().toISOString() });
    return { ...result, path };
  } finally { await session.context.close().catch(() => {}); await session.browser.close().catch(() => {}); }
}

/**
 * Inspect a loaded conversation without filling, arming, or sending a prompt.
 * @param {{root: string, inspectionId: string, targetUrl?: string|null, simulation?: boolean, simulatorOrigin?: string|null}} options
 * @returns {Promise<object>}
 */
export async function runUiInspection({ root, inspectionId, targetUrl = null, simulation = false, simulatorOrigin = null, headless = true }) {
  const config = loadConfiguration(root);
  if (!simulation) requireOperatorAcknowledgement(root);
  const id = safeCampaignId(inspectionId);
  const inspectionRoot = resolve(root, 'runs', id);
  if (existsSync(inspectionRoot)) throw new Error(`Inspection already exists: ${id}`);
  const evidenceRoot = join(inspectionRoot, 'evidence');
  mkdirSync(evidenceRoot, { recursive: true, mode: 0o700 });
  const approvedOrigins = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(resolve(root, '.auth/origin-approvals.json'))])];
  const storageState = simulation ? undefined : assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
  const selectors = selectorsFor(config, simulation);
  const session = await launchCampaignBrowser({ targetUrl: simulatorOrigin ?? targetUrl ?? config.targets.defaultTarget ?? config.targets.defaultOrigin,
    approvedOrigins, storageState, videoDir: join(inspectionRoot, 'videos'), selectors,
    simulation, headless: simulation || headless, excludedPathPrefixes: config.targets.authExcludedPathPrefixes });
  try {
    if (!simulation) { await session.page.waitForTimeout(6000); await saveSessionState(session.context, sessionStatePath(root)); }
    const capture = await collectUiEvidence(session.page, selectors, { outputRoot: evidenceRoot, promptId: 'inspection' });
    const summary = { inspectionId: id, kind: 'existing_conversation_inspection', simulation,
      configHashes: config.hashes, path: `evidence/${capture.path}`, sha256: capture.sha256,
      guard: capture.guard, warnings: capture.warnings, promptSubmissions: 0 };
    writeJson(join(inspectionRoot, 'inspection.json'), summary);
    return summary;
  } finally { await session.context.close().catch(() => {}); await session.browser.close().catch(() => {}); }
}

/**
 * Read-only structural dump of the signed-in page, for building and checking live selectors.
 * Nothing is typed into or submitted from the chat form, and every non-GET request to the
 * content origins is aborted (token refresh excepted), so a question cannot be sent even by
 * accident. Output stays under ignored `runs/`.
 * @param {{root: string, inspectionId: string, targetUrl?: string|null, simulation?: boolean, simulatorOrigin?: string|null, openHistoryText?: string|null, settleMs?: number}} options
 * @returns {Promise<object>}
 */
export async function runDomInspection({ root, inspectionId, targetUrl = null, simulation = false, simulatorOrigin = null, openHistoryText = null, settleMs = 8000 }) {
  const config = loadConfiguration(root);
  if (!simulation) requireOperatorAcknowledgement(root);
  const id = safeCampaignId(inspectionId);
  const inspectionRoot = resolve(root, 'runs', id);
  if (existsSync(inspectionRoot)) throw new Error(`Inspection already exists: ${id}`);
  mkdirSync(inspectionRoot, { recursive: true, mode: 0o700 });
  const approvedOrigins = [...new Set([...config.targets.approvedOrigins, ...readOriginApprovals(resolve(root, '.auth/origin-approvals.json'))])];
  const storageState = simulation ? undefined : assertNonSymlinkFile(resolve(root, '.auth'), resolve(root, '.auth/cravis-state.json'));
  const actualTarget = simulatorOrigin ?? targetUrl ?? config.targets.defaultTarget ?? config.targets.defaultOrigin;
  const session = await launchCampaignBrowser({ targetUrl: 'about:blank', approvedOrigins: [...approvedOrigins], storageState, videoDir: join(inspectionRoot, 'videos'),
    selectors: null, simulation, headless: true, excludedPathPrefixes: config.targets.authExcludedPathPrefixes, skipNavigation: true, validateUrl: actualTarget });
  const { page, context, browser } = session;
  const blockedWrites = [];
  const contentOrigins = new Set((config.targets.networkContent?.origins ?? []).map((origin) => new URL(origin).origin));
  // Registered after the origin policy, so it runs first; allowed requests fall through to that policy.
  await page.route('**/*', (route) => {
    const request = route.request();
    let url; try { url = new URL(request.url()); } catch { return route.abort('blockedbyclient'); }
    const write = !['GET', 'HEAD', 'OPTIONS'].includes(request.method());
    const refresh = config.targets.authExcludedPathPrefixes.some((prefix) => url.pathname.startsWith(prefix));
    if (write && (contentOrigins.has(url.origin) || url.origin === new URL(actualTarget).origin) && !refresh) { blockedWrites.push(`${request.method()} ${url.pathname.replace(/[0-9a-f]{8}-[0-9a-f-]{27}/gi, ':id')}`); return route.abort('blockedbyclient'); }
    return route.fallback();
  });
  const content = simulation ? null : networkOptions(config);
  const collector = content ? attachContentCollector(page, content) : null;
  const pages = [];
  const dump = async (label) => {
    const data = await page.evaluate(() => {
      const copy = document.body.cloneNode(true);
      copy.querySelectorAll('script,style,noscript,iframe').forEach((node) => node.remove());
      copy.querySelectorAll('input,textarea').forEach((node) => { node.removeAttribute('value'); node.textContent = ''; });
      copy.querySelectorAll('svg').forEach((node) => { node.innerHTML = ''; });
      return { html: copy.outerHTML, text: document.body.innerText, path: location.pathname, hasQuery: location.search.length > 0 };
    });
    const name = `dom-${String(pages.length + 1).padStart(2, '0')}-${label}`;
    atomicWrite(join(inspectionRoot, `${name}.html`), redactText(data.html).slice(0, 5_000_000));
    atomicWrite(join(inspectionRoot, `${name}.txt`), redactText(data.text).slice(0, 500_000));
    await page.screenshot({ path: join(inspectionRoot, `${name}.png`) }).catch(() => {});
    pages.push({ label, file: `${name}.html`, path: data.path.replace(/[0-9a-f]{8}-[0-9a-f-]{27}/gi, ':id'), hasQuery: data.hasQuery, htmlChars: data.html.length });
  };
  try {
    await page.goto(actualTarget, { waitUntil: 'domcontentloaded' });
    await page.waitForTimeout(settleMs);
    if (!simulation) await saveSessionState(context, sessionStatePath(root));
    await dump('landing');
    const selectors = selectorsFor(config, simulation);
    const selectorCounts = {};
    const count = async (name, selector) => { if (!selector) return; try { const nodes = page.locator(selector); let shown = 0; const total = await nodes.count(); for (let i = 0; i < Math.min(total, 50); i += 1) if (await nodes.nth(i).isVisible()) shown += 1; selectorCounts[name] = { total, visible: shown }; } catch (error) { selectorCounts[name] = { error: redactText(error.message).slice(0, 160) }; } };
    const countAll = async (stage) => { for (const [name, selector] of Object.entries(selectors)) { if (typeof selector === 'string') await count(`${stage}.${name}`, selector); else for (const [inner, value] of Object.entries(selector)) if (typeof value === 'string') await count(`${stage}.evidence.${inner}`, value); } };
    await countAll('landing');
    if (openHistoryText) {
      const history = page.getByRole('button', { name: 'History' });
      if (await history.count()) { await history.first().click({ timeout: 5000 }).catch(() => {}); await page.waitForTimeout(2000); await dump('history'); }
      const entry = page.getByText(openHistoryText).first();
      if (await entry.count() && !await entry.evaluate((node) => !!node.closest('form'))) {
        await entry.click({ timeout: 5000 }).catch(() => {});
        await page.waitForTimeout(settleMs);
        await dump('conversation');
        await countAll('conversation');
      } else pages.push({ label: 'conversation', missing: 'History entry not found' });
    }
    const clientSettings = await readClientSettings(page, config.targets.clientSettingKeys ?? []);
    const network = collector ? await collector.stop() : null;
    if (network) writeJson(join(inspectionRoot, 'network.json'), network);
    if (!simulation) await saveSessionState(context, sessionStatePath(root));
    const summary = { inspectionId: id, kind: 'read_only_dom_inspection', simulation, promptSubmissions: 0, blockedWrites, pages, selectorCounts, clientSettings,
      networkRecords: network?.records.length ?? null, blockedOrigins: [...new Set(session.blockedOrigins)] };
    writeJson(join(inspectionRoot, 'dom-inspection.json'), summary);
    return summary;
  } finally { await context.close().catch(() => {}); await browser.close().catch(() => {}); }
}
