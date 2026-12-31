/**
 * One consolidated evidence file for all reference probes (CHG-0843). Reads only local evidence:
 * campaign results, observation sheets, saved conversation history, and optional extra network
 * captures (for a probe recovered by inspection rather than a campaign). Writes under ignored
 * `runs/digest-<id>/`. It records what the evidence shows; interpretation stays with the reviewer.
 */
import { existsSync, mkdirSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { atomicWrite } from './canonical.mjs';
import { promptIdentity } from './browser.mjs';
import { findPrompt, readJson } from './config.mjs';
import { describeSql, extractAgentTrace } from './observations.mjs';
import { assertContainedPath } from './paths.mjs';
import { redactText } from './redaction.mjs';

const bound = (text, limit) => {
  const value = redactText(String(text ?? ''));
  return value.length > limit ? `${value.slice(0, limit)}... [${value.length} chars]` : value;
};

/**
 * Summarise CRAVIS's stored message history for one question: the matching user message and the
 * assistant messages that follow it until the next user message.
 * @param {object[]} records network records (the `/messages` response is used)
 * @param {string|null} promptText question to match; null keeps every assistant message
 * @returns {object[]} one entry per assistant message
 */
export function summarizeHistory(records, promptText = null) {
  const record = (records ?? []).find((item) => /\/messages$/.test(item.pathname ?? '') && item.responseBody);
  if (!record) return [];
  let messages;
  try { messages = JSON.parse(record.responseBody).messages ?? []; } catch { return []; }
  const target = promptText ? promptIdentity(promptText).sha256 : null;
  const out = [];
  let inside = target === null;
  let questionDatabases = null;
  for (const message of messages) {
    // CRAVIS records the datasets chosen for a question on the user message, not the answer.
    if (message.type === 'user') { inside = target === null || promptIdentity(String(message.content ?? '')).sha256 === target; questionDatabases = message.database_ids ?? null; continue; }
    if (!inside || message.type !== 'assistant') continue;
    // Served as JSON lists; a text (Python-repr) form is read as a fallback.
    const eventsValue = message.thinking_and_processing_events;
    const steps = Array.isArray(eventsValue)
      ? eventsValue.map((item) => item?.step).filter((step) => typeof step === 'string')
      : [...String(eventsValue ?? '').matchAll(/'step':\s*'([^']+)'/g)].map((match) => match[1]);
    const queriesValue = message.sql_queries;
    const sqlQueries = Array.isArray(queriesValue)
      ? queriesValue.map((item) => (typeof item === 'string' ? item : item?.query)).filter((query) => typeof query === 'string')
      : [...String(queriesValue ?? '').matchAll(/'query':\s*'((?:[^'\\]|\\.)*)'/g)].map((match) => match[1].replace(/\\n/g, '\n').replace(/\\'/g, "'"));
    const allSql = [...new Set([message.sql_query, ...sqlQueries].filter((sql) => typeof sql === 'string' && sql.trim()).map((sql) => sql.trim()))];
    const present = Object.entries(message).filter(([, value]) => value !== null && value !== '' && !(Array.isArray(value) && !value.length)).map(([key]) => key);
    out.push({
      answer: redactText(String(message.content ?? '')), model: message.ai_model_id ?? null, status: message.status ?? null,
      processingTime: message.processing_time ?? null, totalRows: message.total_rows ?? null, databaseIds: message.database_ids ?? questionDatabases,
      processingSteps: [...new Set(steps)], sql: allSql.map((sql) => ({ sql, ...describeSql(sql) })),
      visualization: message.visualization ? bound(typeof message.visualization === 'string' ? message.visualization : JSON.stringify(message.visualization), 400) : null,
      hasMapData: Boolean(message.map_data || message.mapbox_params), fieldsPresent: present
    });
  }
  return out;
}

function campaignEntries(root, campaignId, config) {
  const runRoot = resolve(root, 'runs', campaignId);
  const results = existsSync(join(runRoot, 'prompt-results.json')) ? readJson(join(runRoot, 'prompt-results.json')) : [];
  const timings = existsSync(join(runRoot, 'timings.json')) ? readJson(join(runRoot, 'timings.json')) : [];
  return results.map((result) => {
    const promptId = result.promptId;
    const prompt = findPrompt(config, promptId);
    const evidencePath = assertContainedPath(runRoot, join(runRoot, 'evidence', `${promptId}.json`));
    const evidence = existsSync(evidencePath) ? readJson(evidencePath) : {};
    const sheetPath = join(runRoot, 'observations', `${promptId}.json`);
    const sheet = existsSync(sheetPath) ? readJson(sheetPath) : null;
    const historyPath = join(runRoot, 'evidence', `${promptId}-history.json`);
    const history = existsSync(historyPath) ? summarizeHistory(readJson(historyPath).records, prompt?.text ?? null) : [];
    const timing = timings.find((item) => item.promptId === promptId) ?? null;
    const capture = evidence.uiEvidence?.path && existsSync(join(runRoot, evidence.uiEvidence.path)) ? readJson(join(runRoot, evidence.uiEvidence.path)) : null;
    return {
      promptId, text: prompt?.text ?? null, lookingFor: prompt?.observe ?? null, source: 'campaign', campaignId,
      outcome: result.outcome, quotaConfirmed: result.quotaConfirmed,
      quota: { before: evidence.quota?.before?.current ?? null, after: evidence.quota?.after?.current ?? null },
      seconds: timing && timing.T0 != null && timing.T3 != null ? Math.round((timing.T3 - timing.T0) / 100) / 10 : null,
      conversation: evidence.conversation ?? null,
      answer: redactText(String(evidence.responseText ?? '')),
      toolSequence: sheet?.observed?.agentTrace?.toolSequence ?? [],
      toolCalls: sheet?.observed?.agentTrace?.toolCalls ?? [],
      stateKeys: (sheet?.observed?.agentTrace?.stateDeltaKeys ?? []).map((item) => item.key),
      sql: sheet?.observed?.sqlStatements ?? [],
      outputs: sheet?.observed?.outputs ?? null,
      processingSteps: sheet?.observed?.processingStepLists ?? [],
      statedPlan: sheet?.observed?.statedPlan ?? [], askedToProceed: sheet?.observed?.askedToProceed ?? null,
      captureWarnings: capture?.warnings ?? evidence.uiEvidence?.warnings ?? [],
      screenshots: (capture?.files ?? []).filter((file) => file.mediaType === 'image/png').map((file) => `runs/${campaignId}/evidence/${file.path}`),
      history
    };
  });
}

function extraEntry(root, { promptId, networkPath }, config) {
  const prompt = findPrompt(config, promptId);
  const path = assertContainedPath(resolve(root, 'runs'), resolve(root, networkPath));
  const network = readJson(path);
  const history = summarizeHistory(network.records, prompt?.text ?? null);
  const trace = extractAgentTrace(network.records);
  return {
    promptId, text: prompt?.text ?? null, lookingFor: prompt?.observe ?? null, source: 'inspection (read-only; no send record)', campaignId: null,
    outcome: null, quotaConfirmed: null, quota: null, seconds: history[0]?.processingTime != null ? Math.round(history[0].processingTime * 10) / 10 : null, conversation: null,
    answer: history.map((item) => item.answer).join('\n\n'), toolSequence: trace.toolSequence, toolCalls: trace.toolCalls,
    stateKeys: trace.stateDeltaKeys.map((item) => item.key), sql: history.flatMap((item) => item.sql.map((sql) => ({ ...sql, source: 'history' }))),
    outputs: null, processingSteps: [], statedPlan: [], askedToProceed: null, captureWarnings: [], screenshots: [], history
  };
}

function markdown(entries, generatedAt) {
  const lines = [`# CRAVIS reference probes: consolidated evidence`, '', `Generated ${generatedAt}. Local evidence only; n=1 per probe. Seen and inferred are kept apart: everything below is what the evidence shows.`, ''];
  lines.push('| Probe | Source | Outcome | Allowance | Seconds | Tools | SQL |', '|---|---|---|---|---|---|---|');
  for (const entry of entries) {
    lines.push(`| ${entry.promptId} | ${entry.source}${entry.campaignId ? ` (${entry.campaignId})` : ''} | ${entry.outcome ?? 'n/a'} | ${entry.quota ? `${entry.quota.before}→${entry.quota.after}` : 'n/a'} | ${entry.seconds ?? 'n/a'} | ${entry.toolSequence.join(' → ') || 'n/a'} | ${entry.sql.length} |`);
  }
  for (const entry of entries) {
    lines.push('', `## ${entry.promptId}: ${entry.text}`, '', `*Looking for:* ${entry.lookingFor ?? ''}`, '');
    if (entry.toolSequence.length) lines.push(`**Tool sequence:** ${entry.toolSequence.join(' → ')}`, '');
    for (const call of entry.toolCalls) {
      lines.push(`- \`${call.name}\`${call.author ? ` (by ${call.author})` : ''}: args ${bound(call.args, 600)}`);
      if (call.response) lines.push(`  - result: ${bound(JSON.stringify(call.response), 600)}`);
    }
    const historyMeta = entry.history[0];
    if (historyMeta) {
      lines.push('', `**Stored record:** datasets ${JSON.stringify(historyMeta.databaseIds)}; steps ${historyMeta.processingSteps.join(', ') || 'none'}; rows ${historyMeta.totalRows ?? 'n/a'}; map data ${historyMeta.hasMapData ? 'yes' : 'no'}; visualisation ${historyMeta.visualization ?? 'none'}`);
    }
    if (entry.stateKeys.length) lines.push('', `**Session-state keys:** ${entry.stateKeys.join(', ')}`);
    const sqlList = entry.sql.length ? entry.sql : entry.history.flatMap((item) => item.sql);
    for (const [index, sql] of sqlList.entries()) {
      lines.push('', `**SQL ${index + 1}** (${sql.source ?? 'history'}; tables: ${sql.tables.join(', ') || 'none'}; aggregates: ${sql.aggregates.join(', ') || 'none'})`, '', '```sql', sql.sql, '```');
    }
    if (entry.outputs) lines.push('', `**Outputs:** ${Object.entries(entry.outputs).filter(([, value]) => value).map(([key]) => key).join(', ') || 'text only'}`);
    if (entry.statedPlan.length) lines.push('', `**Stated plan:** ${bound(entry.statedPlan.join(' / '), 800)}${entry.askedToProceed ? ' (asked to proceed)' : ''}`);
    lines.push('', '**Answer:**', '', ...String(entry.answer || '(not captured)').split('\n').map((line) => `> ${line}`));
    if (entry.captureWarnings.length) lines.push('', `**Capture gaps:** ${entry.captureWarnings.join('; ')}`);
    if (entry.screenshots.length) lines.push('', `**Screenshots:** ${entry.screenshots.join(', ')}`);
  }
  return `${lines.join('\n')}\n`;
}

/**
 * Build the consolidated digest.
 * @param {{root: string, config: object, campaignIds: string[], extras?: {promptId: string, networkPath: string}[], outputId: string, now?: Date}} options
 * @returns {{json: string, markdown: string, probes: string[]}}
 */
export function buildDigest({ root, config, campaignIds, extras = [], outputId, now = new Date() }) {
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$/.test(outputId)) throw new Error('Unsafe digest identifier');
  const byProbe = new Map();
  for (const extra of extras) byProbe.set(extra.promptId, extraEntry(root, extra, config));
  for (const campaignId of campaignIds) for (const entry of campaignEntries(root, campaignId, config)) byProbe.set(entry.promptId, entry);
  const entries = [...byProbe.values()].sort((a, b) => a.promptId.localeCompare(b.promptId));
  const directory = assertContainedPath(resolve(root, 'runs'), resolve(root, 'runs', `digest-${outputId}`));
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const generatedAt = now.toISOString();
  const jsonPath = join(directory, 'probes.json');
  const mdPath = join(directory, 'probes.md');
  atomicWrite(jsonPath, `${JSON.stringify({ schemaVersion: 1, generatedAt, campaignIds, probes: entries }, null, 2)}\n`);
  atomicWrite(mdPath, markdown(entries, generatedAt));
  return { json: jsonPath, markdown: mdPath, probes: entries.map((entry) => entry.promptId) };
}
