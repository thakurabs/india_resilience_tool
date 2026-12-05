/** Pure extraction of architecture observations from captured evidence (CHG-0830, CHG-0839). No I/O. */
import { redactText } from './redaction.mjs';

const SQL_START = /^\s*(?:with|select)\b/i;

function stripTags(html) {
  return String(html ?? '').replace(/<br\s*\/?>/gi, '\n').replace(/<[^>]+>/g, '')
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');
}

function normalizeSql(sql) {
  return sql.replace(/[ \t]+\n/g, '\n').replace(/\n{2,}/g, '\n').trim();
}

/**
 * Collect SQL shown in <pre> blocks of sanitised surface HTML, in first-seen order.
 * @param {string[]} htmlSurfaces
 * @returns {string[]}
 */
export function extractSqlStatements(htmlSurfaces) {
  const found = [];
  for (const html of htmlSurfaces) {
    for (const match of String(html ?? '').matchAll(/<pre\b[^>]*>([\s\S]*?)<\/pre>/gi)) {
      const sql = normalizeSql(stripTags(match[1]));
      if (SQL_START.test(sql) && !found.includes(sql)) found.push(sql);
    }
  }
  return found;
}

/**
 * Describe what one SQL statement does, without executing it.
 * @param {string} sql
 * @returns {object}
 */
export function describeSql(sql) {
  const text = String(sql ?? '');
  const identifier = '(?:"[^"]+"|[A-Za-z_][\\w$]*)';
  const tables = new Set();
  for (const match of text.matchAll(new RegExp(`\\b(?:from|join)\\s+(${identifier}(?:\\s*\\.\\s*${identifier})?)`, 'gi'))) {
    tables.add(match[1].replace(/\s+/g, ''));
  }
  const cteNames = new Set([...text.matchAll(new RegExp(`(?:\\bwith|,)\\s+(${identifier})\\s+as\\s*\\(`, 'gi'))].map((m) => m[1]));
  const aggregates = [...new Set([...text.matchAll(/\b(avg|sum|count|min|max|stddev(?:_samp|_pop)?|variance|var_samp|percentile_cont|percentile_disc|corr|regr_slope|regr_intercept|median)\s*\(/gi)].map((m) => m[1].toLowerCase()))].sort();
  return {
    tables: [...tables].filter((name) => !cteNames.has(name)).sort(),
    schemas: [...new Set([...tables].filter((name) => name.includes('.')).map((name) => name.split('.')[0]))].sort(),
    usesJoin: /\bjoin\b/i.test(text),
    usesCte: /^\s*with\b/i.test(text),
    usesSubquery: /\(\s*select\b/i.test(text),
    usesGroupBy: /\bgroup\s+by\b/i.test(text),
    usesWindow: /\bover\s*\(/i.test(text),
    usesWhere: /\bwhere\b/i.test(text),
    usesOrderBy: /\border\s+by\b/i.test(text),
    usesLimit: /\blimit\s+\d+/i.test(text),
    usesSetOperation: /\b(?:union|intersect|except)\b/i.test(text),
    aggregates,
    lineCount: text.split('\n').length
  };
}

/**
 * Pull the stated plan and assumptions out of answer text. Headings are matched loosely
 * because the wording observed so far ("Data action plan", "Plan") is only two samples.
 * @param {string} text
 * @returns {{planSections: string[], assumptions: string[], asksToProceed: boolean}}
 */
export function extractPlan(text) {
  const lines = String(text ?? '').split('\n').map((line) => line.trim());
  const planSections = [];
  for (let index = 0; index < lines.length; index += 1) {
    if (!/^(?:data action plan|action plan|plan|approach)\s*:?$/i.test(lines[index])) continue;
    const body = [];
    for (let next = index + 1; next < lines.length && body.length < 40; next += 1) {
      const line = lines[next];
      if (/^(?:proceeding now\b|if that works for you\b|done\b)/i.test(line)) break;
      if (line) body.push(line);
    }
    if (body.length) planSections.push(body.join('\n'));
  }
  const assumptions = lines.filter((line) => /^assumptions?\s*:/i.test(line));
  const asksToProceed = lines.some((line) => /^if that works for you\b/i.test(line) || /\bshall i proceed\b|\bwould you like me to proceed\b/i.test(line));
  return { planSections, assumptions, asksToProceed };
}

/**
 * Read the step labels listed under a "Processing Steps" heading in rendered text.
 * @param {string} text
 * @returns {string[][]} one list per heading found
 */
export function extractProcessingSteps(text) {
  const lines = String(text ?? '').split('\n').map((line) => line.trim());
  const lists = [];
  for (let index = 0; index < lines.length; index += 1) {
    if (!/^processing steps\b/i.test(lines[index])) continue;
    const steps = [];
    for (let next = index + 1; next < lines.length && steps.length < 30; next += 1) {
      const line = lines[next];
      if (!line) continue;
      if (line.length > 60 || /[.!?:—]$/.test(line) || /^(?:hi|hello|absolutely|sure|done)\b/i.test(line)) break;
      steps.push(line);
    }
    lists.push(steps);
  }
  return lists;
}

function streamSummary(records) {
  const eventNames = new Map();
  const keyValues = new Map();
  const note = (map, key) => map.set(key, (map.get(key) ?? 0) + 1);
  const walk = (value, depth = 0) => {
    if (depth > 4 || value == null) return;
    if (Array.isArray(value)) { value.slice(0, 50).forEach((item) => walk(item, depth + 1)); return; }
    if (typeof value !== 'object') return;
    for (const [key, item] of Object.entries(value)) {
      if (/^(?:type|event|step|status|tool|tool_name|agent|agent_name|name|node|role|model|stage|action)$/i.test(key) && typeof item === 'string' && item.length <= 80) note(keyValues, `${key}=${item}`);
      walk(item, depth + 1);
    }
  };
  for (const record of records) {
    const body = String(record.responseBody ?? '');
    if (!body) continue;
    if (/^(?:event|data):/m.test(body)) {
      for (const line of body.split('\n')) {
        if (line.startsWith('event:')) note(eventNames, line.slice(6).trim());
        if (line.startsWith('data:')) { try { walk(JSON.parse(line.slice(5))); } catch { /* not JSON */ } }
      }
    } else { try { walk(JSON.parse(body)); } catch { /* not JSON */ } }
  }
  const top = (map) => [...map.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])).slice(0, 60).map(([value, count]) => ({ value, count }));
  return { streamEventNames: top(eventNames), labelledValues: top(keyValues) };
}

const PRIVATE_STATE_KEYS = new Set(['user_profile']);

function boundedJson(value, limit) {
  const text = redactText(typeof value === 'string' ? value : JSON.stringify(value ?? null));
  return text.length > limit ? `${text.slice(0, limit)}... [${text.length} chars]` : text;
}

function summarizeToolResult(response) {
  const result = response?.result ?? response;
  if (typeof result !== 'string') return { json: boundedJson(result, 1500) };
  if (SQL_START.test(result)) return { sql: result.trim() };
  try {
    const parsed = JSON.parse(result);
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return { keys: Object.keys(parsed).slice(0, 30), status: parsed.status ?? null, totalRows: parsed.total_rows ?? null, truncated: parsed.truncated ?? null,
        columns: Array.isArray(parsed.columns) ? parsed.columns.map((column) => (typeof column === 'string' ? column : `${column.name}:${column.type}`)) : null,
        preview: boundedJson(parsed, 1500) };
    }
  } catch { /* plain text result */ }
  return { text: boundedJson(result, 1500) };
}

/**
 * Read an agent event stream (Google ADK-style `data:` events, as CRAVIS sends them) into an
 * ordered trace: models, authoring agents, tool calls with arguments and result summaries, SQL
 * passed between tools, session-state keys, agent transfers and the completion record. Values of
 * private state keys are never copied. Only what the stream states is recorded.
 * @param {object[]} records network records with `responseBody`
 * @returns {object}
 */
export function extractAgentTrace(records) {
  const models = new Set();
  const authors = new Map();
  const calls = new Map();
  const stateKeys = new Map();
  const transfers = [];
  const sql = [];
  let completion = null;
  let events = 0;
  let unparsed = 0;
  const addSql = (value) => {
    if (typeof value !== 'string' || !SQL_START.test(value)) return;
    const text = value.trim();
    if (!sql.some((item) => item.replace(/\s+/g, ' ') === text.replace(/\s+/g, ' '))) sql.push(text);
  };
  for (const record of records ?? []) {
    const body = String(record.responseBody ?? '');
    if (!/^data:/m.test(body)) continue;
    for (const line of body.split('\n')) {
      if (!line.startsWith('data:')) continue;
      let event;
      try { event = JSON.parse(line.slice(5)); } catch { unparsed += 1; continue; }
      if (!event || typeof event !== 'object') continue;
      events += 1;
      for (const key of ['model_version', 'model']) if (typeof event[key] === 'string' && event[key].length <= 80) models.add(event[key]);
      if (typeof event.author === 'string') {
        const entry = authors.get(event.author) ?? { author: event.author, partialEvents: 0, finalEvents: 0 };
        if (event.partial) entry.partialEvents += 1; else entry.finalEvents += 1;
        authors.set(event.author, entry);
      }
      const parts = Array.isArray(event.content?.parts) ? event.content.parts : [];
      for (const part of parts) {
        const call = part?.function_call;
        if (call?.name) {
          const id = call.id ?? `${call.name}-${calls.size + 1}`;
          if (!calls.has(id)) calls.set(id, { order: calls.size + 1, id, name: call.name, author: event.author ?? null, args: boundedJson(call.args, 4000), response: null });
          for (const value of Object.values(call.args ?? {})) addSql(value);
        }
        const response = part?.function_response;
        if (response?.name) {
          const id = response.id ?? [...calls.values()].reverse().find((item) => item.name === response.name && !item.response)?.id;
          const entry = calls.get(id) ?? { order: calls.size + 1, id: id ?? null, name: response.name, author: event.author ?? null, args: null, response: null };
          entry.response = summarizeToolResult(response.response);
          if (entry.response.sql) addSql(entry.response.sql);
          calls.set(entry.id ?? `${response.name}-${calls.size + 1}`, entry);
        }
      }
      const actions = event.actions ?? {};
      if (typeof actions.transfer_to_agent === 'string') transfers.push({ to: actions.transfer_to_agent, from: event.author ?? null });
      for (const [key, value] of Object.entries(actions.state_delta ?? {})) {
        const chars = JSON.stringify(value ?? null).length;
        const previous = stateKeys.get(key);
        if (!previous || chars > previous.chars) stateKeys.set(key, { key, chars, preview: PRIVATE_STATE_KEYS.has(key) ? '[private; not copied]' : boundedJson(value, 300) });
      }
      if (event.type === 'pipeline_completion' || event.pipeline_complete === true) {
        completion = { processingTime: event.processing_time ?? null, stopped: event.stopped ?? null, error: event.error ? boundedJson(event.error, 300) : null };
      }
    }
  }
  return { events, unparsedEvents: unparsed, models: [...models].sort(), authors: [...authors.values()], toolCalls: [...calls.values()].sort((a, b) => a.order - b.order),
    toolSequence: [...calls.values()].sort((a, b) => a.order - b.order).map((item) => item.name), streamSql: sql, stateDeltaKeys: [...stateKeys.values()], transfers, completion };
}

/**
 * Build the per-probe observation sheet: machine-read fields plus blanks for the reviewer.
 * Inferences about internals belong in the human section, never in `observed`.
 * @param {{prompt: object, responseText?: string, capture?: object|null, network?: object|null, clientSettings?: object, quota?: object, timing?: object, conversation?: object}} input
 * @returns {object}
 */
export function buildObservationSheet({ prompt, responseText = '', capture = null, network = null, clientSettings = {}, quota = null, timing = null, conversation = null }) {
  const snapshots = capture?.snapshots ?? [];
  const texts = [responseText, ...snapshots.map((snapshot) => snapshot.text ?? '')];
  const fullText = texts.join('\n');
  const records = network?.records ?? [];
  const agentTrace = extractAgentTrace(records);
  const shown = extractSqlStatements(snapshots.map((snapshot) => snapshot.html ?? '')).map((sql) => ({ sql, source: 'page' }));
  const squash = (text) => text.replace(/\s+/g, ' ').trim();
  for (const sql of agentTrace.streamSql) if (!shown.some((item) => squash(item.sql) === squash(sql))) shown.push({ sql, source: 'stream' });
  const sqlStatements = shown.map(({ sql, source }) => ({ sql, source, ...describeSql(sql) }));
  const plans = extractPlan(texts.reduce((longest, text) => (text.length > longest.length ? text : longest), ''));
  const stepLists = extractProcessingSteps(fullText);
  const timelineSteps = capture?.observation?.stepEvents ?? [];
  const endpoints = [...new Set(records.map((record) => `${record.method} ${record.origin}${record.pathname}`))].sort();
  const html = snapshots.map((snapshot) => snapshot.html ?? '').join('\n');
  return {
    schemaVersion: 2,
    promptId: prompt.id, promptText: prompt.text, source: prompt.source ?? null, lookingFor: prompt.observe ?? null,
    conversation,
    observed: {
      clientSettings, quota, timing,
      statedPlan: plans.planSections, statedAssumptions: plans.assumptions, askedToProceed: plans.asksToProceed,
      processingStepLists: stepLists.filter((list, index, all) => all.findIndex((other) => other.join('|') === list.join('|')) === index),
      stepTimeline: timelineSteps,
      sqlStatements,
      tablesTouched: [...new Set(sqlStatements.flatMap((statement) => statement.tables))].sort(),
      outputs: {
        table: snapshots.some((snapshot) => (snapshot.tables ?? []).length > 0),
        mapOrChartCanvas: /<canvas\b/i.test(html),
        svgGraphic: /<svg\b[^>]*>(?:(?!<\/svg>)[\s\S]){200,}<\/svg>/i.test(html),
        nonSqlCodeBlock: [...html.matchAll(/<pre\b[^>]*>([\s\S]*?)<\/pre>/gi)].some((match) => !SQL_START.test(stripTags(match[1]))),
        download: (capture?.downloads ?? []).some((item) => item.status === 'saved')
      },
      agentTrace,
      network: { recordCount: records.length, endpoints, webSocketUrls: network?.webSockets ?? [], ...streamSummary(records) },
      captureWarnings: capture?.warnings ?? []
    },
    reviewer: {
      note: 'Complete by hand from the evidence. Keep what was seen separate from what is inferred.',
      askedClarifyingQuestion: null,
      howIntentWasInterpreted: '',
      datasetsNamedInAnswer: [],
      computedBeyondStoredValues: null,
      evidenceOfCodeExecution: null,
      evidenceOfDocumentRetrieval: null,
      handledMissingDataHonestly: null,
      inferencesAboutInternals: '',
      openQuestions: ''
    }
  };
}
