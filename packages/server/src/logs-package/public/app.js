// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// What this server did: the MCP tool calls it answered and the queries they ran, read from the logs store through
// logs.malloy. Built on the data app kit in ./kit (copied whole from the malloy-html-data-apps skill, never edited).
//
// Brief: someone running Publisher (an operator, or the person whose agent is talking to it) wants to see what an
// agent did: which tools it called, what it searched for, which Malloy it ran, and how each call ended. They open it
// after a session, or while one is running, and read the newest calls first.
// Pages: Calls (every call, newest first: the page that leads), Summary (calls by tool, queries by source, the slowest
// calls), About. A page for each call, reached by clicking it anywhere it appears: what it asked for, as the JSON request
// and in readable form, and the queries it ran (the rows of `queries` that share its span_id).
// The environment is read-only: the app only reads, through views logs.malloy names.
import { dataApp, rank, share, dataTable, pageHead, aboutPage, blocks, block, h, store, S, F } from './kit/kit.js'

const MODEL = 'logs.malloy'

// ---- Words for values ----

/** A recorded_at value as local date and time to the second: "10 Dec 2026, 14:02:11". */
function when(v) {
  if (v === null || v === undefined) return '–'
  const d = new Date(v)
  if (Number.isNaN(d.getTime())) return String(v)
  return d.toLocaleString(undefined, { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' })
}
const ms = (v) => (v === null || v === undefined ? '–' : `${F.format('number', v)} ms`)
// The caller is the x-publisher-caller header (a gateway sets it from the person's login). A client that talks to
// Publisher directly, such as Claude Code, sends none, so most local rows have no caller: say nothing rather than
// "not named" on every row.
const hasCaller = (v) => v !== null && v !== undefined && v !== ''
const callerName = (v) => (hasCaller(v) ? String(v) : '–')
/** How a call or query ended, in words: "ok" stays, anything else is said as it is stored. */
const outcomeWords = (v) => (v === null || v === undefined ? '–' : String(v))

// ---- A call's arguments, read back ----

/** The stored arguments as an object, or null when they are missing, cut short or not JSON. */
function parseArgs(text) {
  if (typeof text !== 'string' || !text.trim()) return null
  try {
    const v = JSON.parse(text)
    return v && typeof v === 'object' && !Array.isArray(v) ? v : null
  } catch {
    return null
  }
}

/** Any value as short text: a string as it is, anything else as compact JSON. */
const asText = (v) => (typeof v === 'string' ? v : JSON.stringify(v))

/** A two-column list of facts: [[label, value or element], ...]. Rows with no value are left out. */
function facts(pairs) {
  return h('dl', { class: 'facts' }, ...pairs.filter(([, v]) => v !== null && v !== undefined && v !== '').flatMap(([k, v]) => [h('dt', { text: k }), h('dd', {}, v instanceof Node ? v : String(v))]))
}

const section = (title, ...kids) => h('section', { class: 'args__part' }, h('h3', { class: 'args__title', text: title }), ...kids)
const code = (text) => h('pre', { class: 'code' }, h('code', { text }))

/** get_context: its search targets as a table (type, text, example values), then its scopes. */
function getContextArgs(a) {
  const out = []
  const targets = Array.isArray(a.search_targets) ? a.search_targets : []
  if (targets.length) {
    out.push(section('What it searched for',
      h('table', { class: 'dt args__table' },
        h('thead', {}, h('tr', {}, h('th', { text: 'Type' }), h('th', { text: 'Text' }), h('th', { text: 'Example values' }))),
        h('tbody', {}, ...targets.map((t) => h('tr', {},
          h('td', { text: t?.target_type ? String(t.target_type) : '–' }),
          h('td', { text: t?.search_text ? String(t.search_text) : 'Every one (no text: a listing, not a search)' }),
          h('td', { text: Array.isArray(t?.example_values) && t.example_values.length ? t.example_values.map(asText).join(', ') : '–' })))))))
  } else {
    out.push(section('What it searched for', h('p', { text: 'Nothing: with no search targets, get_context lists what is there instead of searching.' })))
  }
  const scopes = Array.isArray(a.scopes) ? a.scopes : []
  out.push(section('Where it looked', scopes.length
    ? h('ul', { class: 'args__list' }, ...scopes.map((sc) => h('li', { text: [sc?.environment, sc?.package, sc?.model_path, sc?.source, sc?.entity_name].filter(Boolean).join(' / ') + (sc?.version ? ` (version ${sc.version})` : '') })))
    : h('p', { text: a.environment ? `The ${a.environment} environment, no package named.` : 'No scope named: the whole server.' })))
  // Targets and scopes, drawn above, are left out here unless they were not lists, which the sections above cannot show.
  const rest = Object.entries(a).filter(([k, v]) => !(['search_targets', 'scopes'].includes(k) && Array.isArray(v)))
  if (rest.length) out.push(section('Other settings', facts(rest.map(([k, v]) => [k, asText(v)]))))
  return out
}

/** execute_query: where it ran (environment, package, model), then the Malloy it sent or the view it named. */
function executeQueryArgs(a) {
  const out = []
  out.push(section('Where it ran', facts([
    ['Environment', a.environmentName],
    ['Package', a.packageName],
    ['Model', a.modelPath],
    ['Version', a.versionId],
  ])))
  if (typeof a.query === 'string' && a.query.trim()) out.push(section('The Malloy it ran', code(a.query)))
  else if (a.queryName) out.push(section('The view it ran', h('p', {}, a.sourceName ? `${a.sourceName} -> ` : '', h('code', { text: String(a.queryName) }))))
  else out.push(section('What it ran', h('p', { text: 'Neither a query nor a view name was sent.' })))
  if (a.givens && typeof a.givens === 'object' && Object.keys(a.givens).length) {
    out.push(section('Givens it sent', h('p', { class: 'muted', text: 'Values are stored as ? so the log never keeps them.' }), facts(Object.entries(a.givens).map(([k, v]) => [k, asText(v)]))))
  }
  const rest = Object.entries(a).filter(([k]) => !['environmentName', 'packageName', 'modelPath', 'versionId', 'query', 'queryName', 'sourceName', 'givens'].includes(k))
  if (rest.length) out.push(section('Other settings', facts(rest.map(([k, v]) => [k, asText(v)]))))
  return out
}

/** Any other tool: each argument with its value. */
const otherArgs = (a) => (Object.keys(a).length ? [section('What it sent', facts(Object.entries(a).map(([k, v]) => [k, asText(v)])))] : [section('What it sent', h('p', { text: 'No arguments.' }))])

/** The request as the agent sent it: the stored arguments as formatted JSON, the same text the block's (i) shows in
 *  its rows. Null when there are none, or when they are not JSON, which argumentsView already shows as stored. A long
 *  request starts folded, so the readable sections under it stay in reach. */
const REQUEST_OPEN_LINES = 60
function requestView(row) {
  const a = parseArgs(row.arguments)
  if (!a) return null
  const json = JSON.stringify(a, null, 2)
  const lines = json.split('\n').length
  const note = json.includes('"?"') ? h('p', { class: 'muted', text: 'Given and filter values are stored as ?, so they show as ? here.' }) : null
  const body = lines > REQUEST_OPEN_LINES
    ? h('details', { class: 'request' }, h('summary', { text: `Show all ${F.format('number', lines)} lines` }), code(json))
    : code(json)
  return section('The request, as sent', note, body)
}

function argumentsView(row) {
  if (row.arguments === null || row.arguments === undefined) {
    return [section('What it sent', h('p', { text: 'Not kept: this server stores tool calls without their arguments (PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED is off).' }))]
  }
  const a = parseArgs(row.arguments)
  if (!a) {
    const why = row.arguments_clipped ? 'The arguments were longer than 16,000 characters and were cut, so they are shown as stored.' : 'The arguments are not a JSON object, so they are shown as stored.'
    return [section('What it sent', h('p', { class: 'muted', text: why }), code(String(row.arguments)))]
  }
  if (row.tool === 'get_context') return getContextArgs(a)
  if (row.tool === 'execute_query') return executeQueryArgs(a)
  return otherArgs(a)
}

// ---- A call's page ----

const callQuery = (id) => `run: tool_calls -> call_detail + { where: event_id = ${S.lit(id)} }`
const queriesQuery = (id) => `run: queries -> for_call + { where: tool_call.event_id = ${S.lit(id)} }`

function callHead() {
  const back = S.config.pages.find((p) => p.id === store.cameFrom && !p.entity) || S.config.pages[0]
  return h('header', { class: 'entity', 'data-redraw': `call|${store.state.id}` },
    h('p', { class: 'crumbs' }, h('a', { href: store.linkTo(back.id), text: back.title }), h('span', { 'aria-hidden': 'true', text: ' / ' }), 'Tool call'),
    h('h1', { class: 'entity__name', text: 'One tool call' }))
}

function theCall() {
  return block({
    key: 'call', kicker: 'What the agent asked for', span: 12, reserve: 320, period: false, allowEmpty: true,
    what: 'One MCP tool call as it was stored: when, which tool, who called, how long it took, how it ended, and what it sent, first as the JSON request and then in readable form. Given and filter values are stored as ?.',
    queries: (s) => [callQuery(s.id)],
    draw: ([[row]], body) => {
      if (!row) {
        body.append(h('p', { class: 'state', text: 'No tool call with this id is in the logs store. It may be older than the retention period, or the link may be wrong.' }))
        return
      }
      body.append(
        facts([
          ['When', when(row.recorded_at)],
          ['Tool', row.tool],
          ['Caller', hasCaller(row.caller) ? String(row.caller) : null],
          ['Took', ms(row.duration_ms)],
          ['Outcome', outcomeWords(row.outcome)],
          ['Answer length', row.result_chars === null || row.result_chars === undefined ? null : `${F.format('number', row.result_chars)} characters`],
          ['Client tool-use id', row.client_tool_use_id],
        ]),
        h('div', { class: 'args' }, requestView(row), ...argumentsView(row)),
      )
    },
    headline: ([[row]]) => !row ? null : [{ b: String(row.tool) }, hasCaller(row.caller) ? ` by ${row.caller}` : '', `, ${when(row.recorded_at)}: `, row.outcome === 'ok' ? 'answered ok' : { b: `ended ${outcomeWords(row.outcome)}` }, ` in ${ms(row.duration_ms)}.`],
  })
}

function itsQueries() {
  const columns = [
    { key: 'recorded_at', label: 'Time', format: when },
    { key: 'source_name', label: 'Source', format: (v) => (v ? String(v) : '–') },
    { key: 'model_path', label: 'Model', format: (v) => (v ? String(v) : '–') },
    { key: 'query_name', label: 'View', format: (v) => (v ? String(v) : 'Written by the agent') },
    { key: 'duration_ms', label: 'Took', format: ms, align: 'right' },
    { key: 'answered_from', label: 'Served from', format: (v) => (v ? String(v) : '–') },
    { key: 'row_count', label: 'Rows', format: 'number' },
    { key: 'outcome', label: 'Outcome', format: outcomeWords },
    { key: 'error', label: 'Error code', format: (v) => (v ? String(v) : '–') },
  ]
  return block({
    key: 'call-queries', kicker: 'The queries it ran', span: 12, reserve: 120, period: false, allowEmpty: true,
    what: 'Every query this call ran, from its access record: the rows of queries that share the call’s span_id. A search (get_context) usually runs none; execute_query runs one.',
    queries: (s) => [queriesQuery(s.id)],
    draw: ([rows], body) => {
      if (!rows.length) body.append(h('p', { class: 'state', text: 'This call ran no queries.' }))
      else plainTable(body, rows, columns)
    },
    headline: ([rows]) => {
      if (!rows.length) return null
      const failed = rows.filter((r) => r.outcome !== 'ok').length
      const n = rows.length === 1 ? 'one query' : `${rows.length} queries`
      return [`It ran ${n}`, failed ? [', ', { b: `${failed} of them not ok` }] : '', '.'].flat()
    },
  })
}

function call() {
  return [callHead(), blocks(theCall(), itsQueries())]
}

// ---- The list pages ----

const callColumns = [
  { key: 'recorded_at', label: 'Time', format: when },
  { key: 'tool', label: 'Tool' },
  { key: 'caller', label: 'Caller', format: callerName },
  { key: 'duration_ms', label: 'Took', format: ms, align: 'right' },
  { key: 'outcome', label: 'Outcome', format: outcomeWords },
  { key: 'event_id', label: 'Details', format: () => 'Open' },
]

/** A table of calls that open their page, with the Caller column only when some row has a caller. */
function callTable({ kicker, what, view, sort = null }) {
  return block({
    key: `calls|${view}`, kicker, headline: null, span: 12, reserve: 44 + 34 * 12, what,
    queries: (s) => [S.run(view, s)],
    draw: ([rows], body) => dataTable(body, rows, {
      columns: rows.some((r) => hasCaller(r.caller)) ? callColumns : callColumns.filter((c) => c.key !== 'caller'),
      open: { entity: 'call', key: 'event_id' },
      sort,
    }),
  })
}

function calls() {
  return [
    pageHead('Tool calls', 'Every MCP tool call this server answered in the period, newest first. Click one to see what it asked for and the queries it ran.'),
    blocks(
      callTable({
        kicker: 'Tool calls, newest first',
        what: 'The 500 most recent MCP tool calls in the period, under its filters (logs.malloy, tool_calls -> call_list). Click a row to open the call. The Caller column shows only when a call has one: the x-publisher-caller header, which a gateway sets.',
        view: 'call_list',
      }),
    ),
  ]
}

/** Queries by source: a block of its own, because it reads the queries source rather than the app's tool_calls. */
function queriesBySource() {
  const columns = [
    { key: 'environment', label: 'Environment' },
    { key: 'package', label: 'Package' },
    { key: 'source_name', label: 'Source', format: (v) => (v ? String(v) : '–') },
    { key: 'query_count', label: 'Queries', format: 'number' },
    { key: 'mean_duration_ms', label: 'Mean', format: ms, align: 'right' },
    { key: 'max_duration_ms', label: 'Longest', format: ms, align: 'right' },
    { key: 'failed_count', label: 'Not ok', format: 'number' },
  ]
  return block({
    key: 'queries-by-source', kicker: 'Queries by source', span: 12, reserve: 220, ignore: ['tool', 'outcome', 'caller'],
    what: 'Every query this server answered in the period, over REST or MCP, by the source it read, slowest mean first (logs.malloy, queries -> latency_by_source). The page’s periods are counted from its tool calls, so All time here is every query, REST ones from before the first tool call or after the last included. The tool, outcome and caller filters are for tool calls and do not apply here. Queries this app sends to the logs environment are left out.',
    queries: (s) => {
      // All time is every query, not the tool calls' first to last day: a REST query outside those days counts too.
      const r = s.period.preset === 'all' ? null : S.range(s)
      return [`run: queries -> latency_by_source${r ? ` + { where: query_day >= @${r.from} and query_day < @${r.to} }` : ''}`]
    },
    draw: ([rows], body) => plainTable(body, rows, columns),
    headline: ([rows]) => {
      const total = rows.reduce((t, r) => t + (r.query_count || 0), 0)
      return [{ b: F.format('number', total) }, ` ${total === 1 ? 'query' : 'queries'} over ${rows.length} ${rows.length === 1 ? 'source' : 'sources'}; `, { b: String(rows[0].source_name ?? 'one with no source') }, ` was the slowest on average, at ${ms(rows[0].mean_duration_ms)}.`]
    },
  })
}

/** A plain table of rows, every column formatted by its spec: for a block that reads a source other than the app's. */
function plainTable(body, rows, columns) {
  const num = (c) => c.align === 'right' || c.format === 'number'
  body.append(h('div', { class: 'dt__scroll' }, h('table', { class: 'dt' },
    h('thead', {}, h('tr', {}, ...columns.map((c) => h('th', { class: num(c) ? 'num' : null, text: c.label })))),
    h('tbody', {}, ...rows.map((r) => h('tr', {}, ...columns.map((c) => h('td', { class: num(c) ? 'num' : null, text: typeof c.format === 'function' ? c.format(r[c.key]) : c.format ? F.format(c.format, r[c.key]) : String(r[c.key] ?? '–') }))))))))
}

function summary() {
  return [
    pageHead('Summary', 'How many calls each tool took, which sources the queries read, and which calls were slowest.'),
    blocks(
      rank({ field: 'tool', metric: 'call_count', top: 15, extra: ['failed_count', 'mean_duration_ms'], kicker: 'Calls by tool' }),
      share({ field: 'outcome', metric: 'call_count', kicker: 'Calls by outcome' }),
      queriesBySource(),
      callTable({
        kicker: 'The slowest calls',
        what: 'The ten slowest MCP tool calls in the period, under its filters (logs.malloy, tool_calls -> slowest). Click a row to open the call.',
        view: 'slowest',
        sort: { key: 'duration_ms', desc: true },
      }),
    ),
  ]
}

function about() {
  return aboutPage({
    lede: 'What this server did, read from its own logs store. Publisher writes one row per MCP tool call and one per query within a few seconds of it.',
    notes: [
      { title: 'What is kept', text: 'For each tool call: when, the tool, the caller (the x-publisher-caller header, which a gateway sets; a client talking to Publisher directly sends none, and its name is not kept), how long it took, how it ended, and what it sent. For each query: its source, model, how long it took, where it was answered from, and its error code when it failed, never the error message.' },
      { title: 'What is hidden', text: 'Given and filter values in a call’s arguments are stored as ?. Arguments longer than 16,000 characters are cut. Values of #(secure) givens are never stored.' },
      { title: 'How a call and its queries meet', text: 'A query an MCP tool ran was written inside that call’s span, so it carries the call’s span_id. A call’s page lists the queries with its span_id.' },
      { title: 'How long it is kept', text: 'Rows older than PUBLISHER_LOGS_RETENTION_DAYS (30 by default) are deleted.' },
      { title: 'Read only', text: 'The logs environment cannot be written to over the API, and this page only reads.' },
    ],
  })
}

// ---- The app ----

dataApp({
  title: 'What this server did',
  sub: 'Publisher logs',
  theme: 'terminal',
  model: MODEL,
  source: 'tool_calls',
  date: { field: 'call_day', label: 'Day of the call' },
  recordNoun: 'tool calls',
  metrics: {
    call_count: { label: 'Calls', format: 'number', good: null },
    failed_count: { label: 'Not ok', format: 'number', good: 'down', doc: 'Calls that did not answer ok: an error answer, an exception or a cancel.' },
    mean_duration_ms: { label: 'Mean time', format: { unit: 'ms' }, good: 'down' },
    max_duration_ms: { label: 'Longest', format: { unit: 'ms' }, good: 'down' },
  },
  filters: [
    { key: 'tool', field: 'tool', label: 'Tool', plural: 'tools' },
    { key: 'outcome', field: 'outcome', label: 'Outcome', plural: 'outcomes' },
    { key: 'caller', field: 'caller', label: 'Caller', plural: 'callers' },
  ],
  entities: {
    call: { field: 'event_id', label: 'Tool call', plural: 'tool calls', name: () => 'Tool call' },
  },
  defaults: { period: 'last_7', compare: 'none' },
  sources: {
    logs: { name: 'The logs store', by: 'This Publisher server', what: 'Its own record of the MCP tool calls it answered and the queries it ran (publisher_data/logs/logs.duckdb).' },
  },
  glossary: [
    { term: 'Tool call', match: ['tool call', 'tool calls'], plain: 'One request an agent made to this server over MCP, such as get_context (a search) or execute_query (a query).' },
    { term: 'Span', match: ['span_id', 'span'], plain: 'The id Publisher gives the work one request does; a call and the queries it ran share it.' },
  ],
  pages: [
    { id: 'calls', title: 'Calls', render: calls },
    { id: 'summary', title: 'Summary', render: summary },
    { id: 'about', title: 'About', period: false, filters: false, render: about },
    { id: 'call', title: 'Tool call', entity: 'call', period: false, filters: false, render: call },
  ],
  footer: 'Read from this server’s logs store. Given and filter values are stored as ?.',
})
