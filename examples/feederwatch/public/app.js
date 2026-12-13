// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// Backyard birds: Project FeederWatch's winter counts, 2020-21 to 2023-24, for someone curious about the birds at
// their own feeder. Built on the data app kit in ./kit (copied whole from the malloy-html-data-apps skill, never edited).
//
// Brief: the reader wants to know which birds come to feeders, where, and when, and what changes the count: the
// season, the place, the habitat around the yard. Checklists lead, because a bird count only means something next to
// how many counts were made. Seasons are named by the year they start (2023-24 is season 2023) and are the one shared
// filter, kept in the address with every page.
// Pages: Overview (four seasons, the common birds, where the counters are, the irruptions), States, Species, Sites
// (habitat and the site table), About. A page for each state or province, species and site, reached by clicking it
// anywhere it appears. A species clicked on a state's page opens filtered to that state.
//
// The fields below come from the model in index.malloy (observations, joined to species and sites). The `extend`
// adds what only this app needs; every number on the page is still worked out by the model.
import { dataApp, rank, share, table, entityHead, pageHead, aboutPage, blocks, block, figure, h, store, S, F, C } from './kit/kit.js'

// ---- Words for values ----

const seasonLabel = (v) => `${v}-${String((Number(v) + 1) % 100).padStart(2, '0')}`
const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December']
const monthLabel = (v) => MONTHS[Number(v) - 1] || String(v)
const WINTER = [11, 12, 1, 2, 3, 4] // the FeederWatch season, November to April, in order
const US_NAME = Object.fromEntries(Object.entries(C.ABBR).map(([name, code]) => [`US-${code}`, name]))
const OTHER_NAME = {
  'CA-AB': 'Alberta', 'CA-BC': 'British Columbia', 'CA-MB': 'Manitoba', 'CA-NB': 'New Brunswick', 'CA-NL': 'Newfoundland and Labrador',
  'CA-NS': 'Nova Scotia', 'CA-NT': 'Northwest Territories', 'CA-NU': 'Nunavut', 'CA-ON': 'Ontario', 'CA-PE': 'Prince Edward Island',
  'CA-QC': 'Quebec', 'CA-SK': 'Saskatchewan', 'CA-YT': 'Yukon', 'US-HI': 'Hawaii', 'PM-': 'Saint Pierre and Miquelon', 'XX-': 'Location not given',
}
const placeName = (code) => US_NAME[code] || OTHER_NAME[code] || String(code)
const CODE_OF_US_NAME = Object.fromEntries(Object.entries(US_NAME).map(([code, name]) => [name, code]))

// ---- What the app adds to the model ----

const EXTEND = `
  join_one: full_species is species on full_species.species_code = species.species_level_code
  dimension:
    species_name is full_species.common_name
    housing is sites.housing_density_label
    cats is pick 'Cats reported' when sites.has_cats pick 'No cats reported' when sites.has_cats = false else null
    snow is snow_depth_cm_at_least ?
      pick 'No snow' when 0 pick 'Under 5 cm' when 0.001 pick '5 to 15 cm' when 5 pick 'Over 15 cm' when 15.001 else null
    count_month is month(observation_date)
  measure:
    species_per_checklist is count(concat(checklist_id, ':', species.species_level_code)) { where: species.species_level_code is not null } / nullif(checklist_count, 0)
    avg_feeders is sites.avg_feeders
`
const SNOW_ORDER = ['No snow', 'Under 5 cm', '5 to 15 cm', 'Over 15 cm']
const HOUSING_ORDER = ['Rural', 'Rural/suburban', 'Suburban', 'Urban']

const HEAD = ['checklist_count', 'birds_counted', 'species_richness', 'site_count', 'birds_per_checklist', 'species_per_checklist']

// ---- Blocks of this app's own ----

/** The headline figures for the page's scope, in a row. With no dates in the app there is no line under them. */
function figures({ metrics, kicker }) {
  return block({
    key: `figures|${metrics.join(',')}`, kicker, headline: null, span: 12, reserve: 110, metrics,
    what: 'The figures for everything the page covers, under its season and other filters: checklists (two-day counts), birds counted, full species, sites, and the averages per checklist.',
    queries: (s) => [S.run(`{ aggregate: ${metrics.join(', ')} }`, s)],
    draw: ([[r]], body) => body.append(h('div', { class: 'figs', style: { '--n': metrics.length } }, ...metrics.map((m) =>
      h('div', { class: 'figs__one' }, h('span', { class: 'figs__label', text: F.metric(m).label }), figure(m, r[m]))))),
  })
}

/** The seasons, as buttons: the one filter every page shares. Drawn again with each change, in place. */
function seasonStrip() {
  const s = store.state
  const picked = (s.filters.season || []).map(Number)
  const all = S.known.season || []
  const btn = (label, on, onclick) => h('button', { type: 'button', class: 'seasons__b', 'aria-pressed': String(on), onclick, text: label })
  return h('nav', { class: 'seasons', 'aria-label': 'Season', 'data-redraw': 'seasons' },
    h('span', { class: 'seasons__k', text: 'Season' }),
    btn('All four', picked.length === 0, () => store.setFilter('season', [])),
    ...[...all].sort().map((v) => btn(seasonLabel(v), picked.includes(Number(v)), () => store.setFilter('season', picked.length === 1 && picked[0] === Number(v) ? [] : [v]))))
}

const pickedSeason = (s) => ((s.filters.season || []).length === 1 ? seasonLabel(s.filters.season[0]) : null)
const toggleSeason = (label) => {
  const v = (S.known.season || []).find((x) => seasonLabel(x) === label)
  if (v !== undefined) store.toggleFilter('season', v)
}

/** A metric for each season, as columns; the season filter is set aside so every season shows, the picked one lit. */
function bySeason({ metric, kicker, what, span = 6, headline }) {
  return block({
    key: `seasons|${metric}|${kicker}`, kicker, span, reserve: 250, metrics: [metric], ignore: ['season'], period: false,
    what: what || `${F.metric(metric).label} in each season, every season shown whatever the season filter says. Click a season to filter the app to it.`,
    queries: (s) => [S.run(`{ group_by: season; aggregate: ${metric}; order_by: season }`, s, { ignore: ['season'] })],
    draw: ([rows], body, s) => C.bars(body.appendChild(document.createElement('div')), rows.map((r) => ({ label: seasonLabel(r.season), value: r[metric] })), {
      direct: true, height: 220, format: (v) => F.fmtMetric(metric, v, { compact: true }), selected: pickedSeason(s), onPick: toggleSeason, label: kicker,
    }),
    headline: headline || (([rows]) => {
      if (rows.length < 2) return null
      const hi = rows.reduce((a, b) => (b[metric] > a[metric] ? b : a))
      const lo = rows.reduce((a, b) => (b[metric] < a[metric] ? b : a))
      return [{ b: seasonLabel(hi.season) }, ` had the most, ${F.fmtMetric(metric, hi[metric], { compact: true })}; `, { b: seasonLabel(lo.season) }, ` the least, ${F.fmtMetric(metric, lo[metric], { compact: true })}.`]
    }),
  })
}

/** Birds and species per checklist by season, two lines: is a count getting busier, or more varied? */
function perChecklistBySeason({ span = 6 } = {}) {
  return block({
    key: 'per-checklist-seasons', kicker: 'Per checklist, by season', span, reserve: 250, metrics: ['birds_per_checklist', 'species_per_checklist'], ignore: ['season'], period: false,
    what: 'The average birds and the average full species one checklist recorded, each season. A checklist is one two-day count at one site, so these correct for how many counts were made.',
    queries: (s) => [S.run('{ group_by: season; aggregate: birds_per_checklist, species_per_checklist; order_by: season }', s, { ignore: ['season'] })],
    draw: ([rows], body, s) => {
      const labels = rows.map((r) => seasonLabel(r.season))
      const sel = pickedSeason(s)
      C.lines(body.appendChild(document.createElement('div')), labels, [
        { name: 'Birds', values: rows.map((r) => r.birds_per_checklist), color: '--accent' },
        { name: 'Species', values: rows.map((r) => r.species_per_checklist), color: '--c2' },
      ], { height: 220, format: (v) => F.format('decimal', v), onPick: toggleSeason, band: sel ? { from: sel, to: sel, label: sel } : null, tickFormat: (l) => l, label: 'Birds and species per checklist by season' })
    },
    headline: ([rows]) => rows.length < 2 ? null : [
      'A checklist recorded ', { b: F.format('decimal', rows[0].birds_per_checklist) }, ` birds in ${seasonLabel(rows[0].season)} and `,
      { b: F.format('decimal', rows.at(-1).birds_per_checklist) }, ` in ${seasonLabel(rows.at(-1).season)}; species went from ${F.format('decimal', rows[0].species_per_checklist)} to ${F.format('decimal', rows.at(-1).species_per_checklist)}.`,
    ],
  })
}

/** US states as a map, a metric per state. A click opens the state's page. Canada has no boundary file here. */
function stateMap({ kicker, what, metric, query, legendTitle, span = 6 }) {
  return block({
    key: `map|${kicker}`, kicker, span, reserve: 380, metrics: [metric], ignore: ['state'],
    what: `${what} The colours are fifths of the states shown. Only the US is drawn, because no open boundary file for Canada ships with the app; Canada's provinces are in the list beside it. Click a state to open its page.`,
    queries: (s) => [query(s)],
    draw: ([rows], body) => C.loadTopo('./vendor/maps/states-albers-10m.json').then((topo) => {
      const values = new Map(rows.filter((r) => US_NAME[r.state_province] && Number.isFinite(r[metric])).map((r) => [US_NAME[r.state_province], r[metric]]))
      C.choropleth(body.appendChild(document.createElement('div')), topo, values, {
        object: 'states', legendTitle, format: (v) => F.fmtMetric(metric, v), legendFormat: (v) => F.fmtMetric(metric, v, { compact: true }),
        selected: US_NAME[store.state.page === 'state' ? store.state.id : (store.state.filters.state || [])[0]] ?? null,
        onPick: (name) => CODE_OF_US_NAME[name] && store.open('state', CODE_OF_US_NAME[name]), label: kicker,
      })
    }),
    headline: ([rows]) => {
      const us = rows.filter((r) => US_NAME[r.state_province] && Number.isFinite(r[metric]))
      if (us.length < 3) return null
      const hi = us.reduce((a, b) => (b[metric] > a[metric] ? b : a))
      const lo = us.reduce((a, b) => (b[metric] < a[metric] ? b : a))
      return [{ b: placeName(hi.state_province) }, ` is highest at ${F.fmtMetric(metric, hi[metric])}, `, { b: placeName(lo.state_province) }, ` lowest at ${F.fmtMetric(metric, lo[metric])}.`]
    },
  })
}

/** The places whose checklists record the most species on average, leaving out places with few checklists. */
function mostVaried({ top = 10, min = 500 } = {}) {
  return block({
    key: `most-varied|${top}`, kicker: 'The most varied counts: species per checklist', span: 6, reserve: 30 + 26 * top, metrics: ['species_per_checklist'], ignore: ['state'],
    what: `The states and provinces whose checklists recorded the most species on average. Places with fewer than ${min} checklists are left out, since a handful of counts can land anywhere. Click one to open its page.`,
    queries: (s) => [S.run(`{ group_by: state_province; aggregate: species_per_checklist, checklist_count; having: checklist_count >= ${min}; order_by: species_per_checklist desc; limit: ${top} }`, s, { ignore: ['state'] })],
    draw: ([rows], body) => C.bars(body.appendChild(document.createElement('div')), rows.map((r) => ({ label: placeName(r.state_province), value: r.species_per_checklist, code: r.state_province })), {
      horizontal: true, direct: true, format: (v) => F.format('decimal', v), label: 'Species per checklist by state or province',
      onPick: (label) => { const r = rows.find((x) => placeName(x.state_province) === label); if (r) store.open('state', r.state_province) },
    }),
    headline: ([rows]) => rows.length ? [{ b: placeName(rows[0].state_province) }, ` leads with ${F.format('decimal', rows[0].species_per_checklist)} species per checklist.`] : null,
  })
}

/** Boom and bust: the species whose share of checklists swings most between seasons. */
function irruptions({ top = 10, span = 12 } = {}) {
  const q = (s) => `${S.run('{ group_by: species_name, season; aggregate: reported_on is checklist_count / all(checklist_count, season) }', s, { ignore: ['season'] })} -> {
    where: species_name is not null
    group_by: species_name
    aggregate: seasons is count(), high is reported_on.max(), low is reported_on.min(), swing is reported_on.max() / nullif(reported_on.min(), 0)
    nest: by_season is { group_by: season, reported_on; order_by: season }
    having: seasons = ${(S.known.season || []).length || 4} and high >= 0.01
    order_by: swing desc
    limit: ${top}
  }`
  return block({
    key: `irruptions|${top}`, kicker: 'Boom and bust: the species that swing most between seasons', span, reserve: 40 + 30 * top, metrics: ['reported_on'], ignore: ['season'], period: false,
    what: 'For each species, the share of checklists that reported it in its lowest season and its highest, over the four seasons. Only species reported in all four seasons and on at least 1% of checklists in their best one. Northern finches that leave the boreal forest when its seed crop fails ("irruptions") lead the list. A share of checklists, not a count of birds, so a season with more counts does not look like a boom. Click a species to open its page.',
    queries: (s) => [q(s)],
    draw: ([rows], body) => C.dumbbell(body.appendChild(document.createElement('div')), rows.map((r) => {
      const lo = r.by_season.find((x) => x.reported_on === r.low)
      const hi = r.by_season.find((x) => x.reported_on === r.high)
      return { id: r.species_name, label: r.species_name, a: r.low, b: r.high, lo: lo && seasonLabel(lo.season), hi: hi && seasonLabel(hi.season), swing: r.swing }
    }), {
      aName: 'Lowest season', bName: 'Highest season', format: (v) => F.format('percent', v), diffLabel: 'High ÷ low',
      diff: (r) => `${F.format('decimal', r.swing, { digits: 1 })}× (${r.hi} vs ${r.lo})`, onPick: (id) => store.open('species', id), label: 'Species share of checklists, lowest and highest season',
    }),
    headline: ([rows]) => {
      if (!rows.length) return null
      const r = rows[0]
      const hi = r.by_season.find((x) => x.reported_on === r.high)
      const lo = r.by_season.find((x) => x.reported_on === r.low)
      return [{ b: r.species_name }, ` was on ${F.format('percent', r.high)} of checklists in ${seasonLabel(hi.season)} and ${F.format('percent', r.low)} in ${seasonLabel(lo.season)}, `, { b: `${F.format('decimal', r.swing, { digits: 1 })} times` }, ' as often in its best season.']
    },
  })
}

/** The species a place reports most, as a share of its checklists. A click opens the species, filtered to the state. */
function speciesHere({ top = 15, span = 6, kicker = 'The birds on its checklists' } = {}) {
  return block({
    key: `species-here|${top}`, kicker, span, reserve: 30 + 26 * top, metrics: ['reported_on'],
    what: 'The species reported on the most of these checklists, each as a share of all of them. A share above 50% means the bird turns up on most counts. Click a species to open its page, filtered to this place.',
    queries: (s) => [`${S.run('{ group_by: species_name; aggregate: checklist_count, reported_on is checklist_count / all(checklist_count) }', s)} -> { where: species_name is not null; select: *; order_by: checklist_count desc; limit: ${top} }`],
    draw: ([rows], body, s) => C.bars(body.appendChild(document.createElement('div')), rows.map((r) => ({ label: r.species_name, value: r.reported_on })), {
      horizontal: true, direct: true, format: (v) => F.format('percent', v), label: 'Share of checklists reporting each species',
      onPick: (name) => {
        const state = S.entityOf(s)?.key === 'state' ? s.id : null
        store.go({ ...store.state, page: 'species', id: name, filters: state ? { ...store.state.filters, state: [state] } : store.state.filters }, { push: true })
      },
    }),
    headline: ([rows]) => rows.length ? [{ b: rows[0].species_name }, ` is on ${F.format('percent', rows[0].reported_on)} of these checklists${rows[1] ? `, ${rows[1].species_name} on ${F.format('percent', rows[1].reported_on)}` : ''}.`] : null,
  })
}

/**
 * How often one species is reported, split by a field: its share of the checklists in each group, with the entity
 * filter set aside and put back as a filtered measure, so each share is of all the group's checklists.
 */
function speciesShareBy({ field, kicker, what, order, name = (v) => String(v), onPick, span = 6, ignore = [] }) {
  return block({
    key: `species-share|${field}|${kicker}`, kicker, span, reserve: 250, metrics: ['reported_on'], ignore,
    what,
    queries: (s) => [S.run(`{ where: ${field} is not null; group_by: v is ${field}; aggregate: reported_on is checklist_count { where: species_name = ${S.lit(s.id)} } / nullif(checklist_count, 0), checklist_count; order_by: v }`, s, { entity: false, ignore })],
    draw: ([rows], body) => {
      const sorted = order ? order.map((o) => rows.find((r) => String(r.v) === String(o))).filter(Boolean) : rows
      C.bars(body.appendChild(document.createElement('div')), sorted.map((r) => ({ label: name(r.v), value: r.reported_on, v: r.v })), {
        direct: true, height: 220, format: (v) => F.format('percent', v), onPick: onPick ? (label) => onPick(sorted.find((r) => name(r.v) === label)?.v) : undefined, label: kicker,
      })
    },
    headline: ([rows]) => {
      const shown = order ? order.map((o) => rows.find((r) => String(r.v) === String(o))).filter(Boolean) : rows
      const ok = shown.filter((r) => Number.isFinite(r.reported_on))
      if (ok.length < 2) return null
      const hi = ok.reduce((a, b) => (b.reported_on > a.reported_on ? b : a))
      const lo = ok.reduce((a, b) => (b.reported_on < a.reported_on ? b : a))
      return ['Highest share: ', { b: name(hi.v) }, ` (${F.format('percent', hi.reported_on)} of checklists); lowest: `, { b: name(lo.v) }, ` (${F.format('percent', lo.reported_on)}).`]
    },
  })
}

/** A per-checklist rate across the buckets of one habitat field, as columns in their natural order. A click filters. */
function rateBy({ field, filterKey, metric, kicker, what, order, span = 6 }) {
  return block({
    key: `rate|${field}|${metric}`, kicker, span, reserve: 250, metrics: [metric, 'checklist_count'], ignore: [filterKey],
    what: `${what} Click a bar to filter the app to it.`,
    queries: (s) => [S.run(`{ where: ${field} is not null; group_by: v is ${field}; aggregate: ${metric}, checklist_count; order_by: v }`, s, { ignore: [filterKey] })],
    draw: ([rows], body, s) => {
      const sorted = order.map((o) => rows.find((r) => r.v === o)).filter(Boolean)
      C.bars(body.appendChild(document.createElement('div')), sorted.map((r) => ({ label: r.v, value: r[metric], checklists: r.checklist_count })), {
        direct: true, height: 220, format: (v) => F.fmtMetric(metric, v), selected: (s.filters[filterKey] || [])[0] ?? null,
        tip: (r) => [`${F.fmtMetric('checklist_count', r.checklists)} checklists`], onPick: (v) => store.toggleFilter(filterKey, v), label: kicker,
      })
    },
    headline: ([rows]) => {
      const sorted = order.map((o) => rows.find((r) => r.v === o)).filter(Boolean)
      if (sorted.length < 2) return null
      const a = sorted[0]
      const b = sorted.at(-1)
      return [`${F.metric(metric).label}: `, { b: F.fmtMetric(metric, a[metric]) }, ` at ${a.v.toLowerCase()} sites, `, { b: F.fmtMetric(metric, b[metric]) }, ` at ${b.v.toLowerCase()} ones.`]
    },
  })
}

/** Cats or no cats, inside each housing density: the comparison that holds the neighbourhood still. */
function catsByHousing({ metric = 'species_per_checklist', span = 12 } = {}) {
  return block({
    key: `cats-housing|${metric}`, kicker: `${F.metric(metric).label}, sites with and without cats, by housing density`, span, reserve: 190, metrics: [metric], ignore: ['cats', 'housing'],
    what: 'For each housing density, the average a checklist recorded at sites whose participant reported cats in the count area, and at sites whose participant reported none. Comparing inside each density keeps town and country apart, since cats are commoner in town. Sites that did not describe themselves are left out. This shows what goes together, not what causes what. Click a density to filter the app to it.',
    queries: (s) => [S.run(`{ where: housing is not null; group_by: housing; aggregate: no_cats is ${metric} { where: cats = 'No cats reported' }, with_cats is ${metric} { where: cats = 'Cats reported' }; order_by: housing }`, s, { ignore: ['cats', 'housing'] })],
    draw: ([rows], body, s) => {
      const sorted = HOUSING_ORDER.map((o) => rows.find((r) => r.housing === o)).filter(Boolean)
      C.dumbbell(body.appendChild(document.createElement('div')), sorted.map((r) => ({ id: r.housing, label: r.housing, a: r.no_cats, b: r.with_cats })), {
        aName: 'No cats reported', bName: 'Cats reported', format: (v) => F.fmtMetric(metric, v), diffLabel: 'Difference',
        diff: (r) => `${r.b >= r.a ? '+' : '−'}${F.format('decimal', Math.abs(r.b - r.a), { digits: 2 })}`,
        selected: (s.filters.housing || [])[0] ?? null, onPick: (id) => store.toggleFilter('housing', id), label: 'Cats and no cats by housing density',
      })
    },
    headline: ([rows]) => {
      const sorted = HOUSING_ORDER.map((o) => rows.find((r) => r.housing === o)).filter((r) => r && Number.isFinite(r.no_cats) && Number.isFinite(r.with_cats))
      if (!sorted.length) return null
      const more = sorted.filter((r) => r.with_cats > r.no_cats).length
      const less = sorted.filter((r) => r.with_cats < r.no_cats).length
      return more === sorted.length ? ['In ', { b: `every one of the ${sorted.length} housing densities` }, `, checklists at sites with cats recorded a little more, not less.`]
        : less === sorted.length ? ['In every housing density, checklists at sites with cats recorded ', { b: 'less' }, '.']
          : [`In ${more} of ${sorted.length} housing densities, checklists at sites with cats recorded more.`]
    },
  })
}

/** One site's own description, season by season, as the participant gave it. */
function siteDescriptions() {
  return table({
    kicker: 'How the participant described the site, each season', period: false,
    what: 'The site description filed for each season: housing density, cats, squirrels, feeders and whether the birds are fed year-round. A season with no description shows dashes.',
    query: (s) => S.run('{ group_by: season, housing, cats, squirrels is sites.has_squirrels, year_round is sites.feeds_year_round, feeders is sites.total_feeders; aggregate: checklist_count; order_by: season }', s, { ignore: ['season'] }),
    columns: [
      { key: 'season', label: 'Season', format: (v) => seasonLabel(v) }, { key: 'housing', label: 'Housing density' }, { key: 'cats', label: 'Cats' },
      { key: 'squirrels', label: 'Squirrels', format: yesNo }, { key: 'year_round', label: 'Fed year-round', format: yesNo },
      { key: 'feeders', label: 'Feeders', format: 'number' }, { key: 'checklist_count', metric: 'checklist_count' },
    ],
  })
}
const yesNo = (v) => (v === true ? 'Yes' : v === false ? 'No' : '–')

/** Sites as rows. No coordinates: a site is usually a home, so latitude is shown to the nearest degree only. */
function siteTable({ kicker = 'Sites', limit = 500 } = {}) {
  return table({
    kicker, open: { entity: 'site', key: 'site_id' }, sort: { key: 'checklist_count', desc: true },
    what: `The ${limit} sites with the most checklists under the page's filters. Latitude is rounded to the nearest degree and longitude is left out, because a site is usually someone's home. Feeders per site is the average over the site's descriptions. Click a site to open its page.`,
    query: (s) => S.run(`{ group_by: site_id, state_province; aggregate: lat is round(latitude.avg(), 0), seasons is count(season), checklist_count, species_richness, birds_per_checklist, species_per_checklist, avg_feeders; order_by: checklist_count desc; limit: ${limit} }`, s),
    columns: [
      { key: 'site_id', label: 'Site' }, { key: 'state_province', label: 'State or province', format: placeName },
      { key: 'lat', label: 'Latitude', format: (v) => (Number.isFinite(v) ? `${v}°N` : '–') }, { key: 'seasons', label: 'Seasons', format: 'number' },
      { key: 'checklist_count', metric: 'checklist_count', bar: true }, { key: 'species_richness', metric: 'species_richness' },
      { key: 'species_per_checklist', metric: 'species_per_checklist' }, { key: 'birds_per_checklist', metric: 'birds_per_checklist' },
      { key: 'avg_feeders', metric: 'avg_feeders' },
    ],
  })
}

// ---- The app ----

dataApp({
  title: 'Backyard birds',
  sub: 'Project FeederWatch, 2020-21 to 2023-24',
  theme: 'harvest',
  model: 'index.malloy',
  source: 'observations',
  extend: EXTEND,
  date: null,
  recordNoun: 'species counts',
  metrics: {
    checklist_count: { label: 'Checklists', format: 'number', good: null },
    birds_counted: { label: 'Birds counted', format: 'number', good: null },
    species_richness: { label: 'Species', format: 'number', good: null },
    site_count: { label: 'Sites', format: 'number', good: null },
    birds_per_checklist: { label: 'Birds per checklist', format: 'decimal', good: null },
    species_per_checklist: { label: 'Species per checklist', format: 'decimal', good: null, doc: 'The average number of full species one checklist recorded: distinct pairs of checklist and full species, over the checklists. Hybrids, slashes and "sp." entries are not counted.' },
    avg_feeders: { label: 'Feeders per site', format: 'decimal', good: null },
    reported_on: { label: 'Share of checklists', format: 'percent', good: null, doc: 'The share of checklists that reported the species: its checklists over all the checklists in the same group.' },
  },
  filters: [
    { key: 'season', field: 'season', label: 'Season', plural: 'seasons', sort: 'name', format: seasonLabel },
    { key: 'housing', field: 'housing', label: 'Housing density', plural: 'densities', sort: 'name' },
    { key: 'cats', field: 'cats', label: 'Cats', plural: 'answers', sort: 'name' },
    { key: 'snow', field: 'snow', label: 'Snow depth', plural: 'depths', sort: 'name' },
    { key: 'month', field: 'count_month', label: 'Month', plural: 'months', sort: 'name', format: monthLabel },
  ],
  entities: {
    state: { field: 'state_province', label: 'State or province', plural: 'states and provinces', name: placeName },
    species: { field: 'species_name', label: 'Species', plural: 'species' },
    site: { field: 'site_id', label: 'Site', plural: 'sites' },
  },
  search: 'species',
  sources: {
    pfw: {
      name: 'Project FeederWatch', by: 'Cornell Lab of Ornithology and Birds Canada', url: 'https://feederwatch.org',
      what: 'Winter counts of the birds at backyard feeders across the US and Canada, by thousands of participants. The May 2024 release, seasons 2020-21 to 2023-24, valid counts only.',
      license: 'CC0 1.0 (Mendeley Data release)',
    },
    atlas: { name: 'US state boundaries', by: 'us-atlas (US Census Bureau cartographic boundaries)', url: 'https://github.com/topojson/us-atlas', what: 'The state shapes on the maps.', license: 'ISC; boundaries public domain' },
  },
  glossary: [
    { term: 'Checklist', match: ['checklist', 'checklists'], plain: 'One two-day count at one site: the most of each species seen at once.' },
    { term: 'Season', match: ['season', 'seasons'], plain: 'November to April. A season is named by the year it starts: 2023-24 runs November 2023 to April 2024.' },
    { term: 'Species', match: ['species'], plain: 'A full species. Subspecies count as their species; hybrids, slashes such as Downy/Hairy Woodpecker and "sp." entries do not count.' },
    { term: 'Irruption', match: ['irruption', 'irruptions'], plain: 'A winter when northern birds, such as finches, move south in large numbers because the seed crop failed in the north.' },
  ],
  pages: [
    { id: 'overview', title: 'Overview', render: overview },
    { id: 'states', title: 'States', lists: 'state', render: states },
    { id: 'birds', title: 'Species', lists: 'species', render: birds },
    { id: 'sites', title: 'Sites', lists: 'site', render: sites },
    { id: 'about', title: 'About the data', filters: false, render: about },
    { id: 'state', title: 'State or province', entity: 'state', render: statePage },
    { id: 'species', title: 'Species', entity: 'species', render: speciesPage },
    { id: 'site', title: 'Site', entity: 'site', render: sitePage },
  ],
  footer: 'Valid FeederWatch counts only. A season runs November to April and is named by the year it starts.',
})

// ---- Pages ----

function overview() {
  return [
    pageHead('Four winters at the feeder', 'What tens of thousands of backyard counters across the US and Canada saw: the birds, where they counted, and the winters the finches came south.'),
    seasonStrip(),
    blocks(
      figures({ metrics: HEAD, kicker: 'All four seasons, or the one picked' }),
      bySeason({ metric: 'checklist_count', kicker: 'Checklists by season' }),
      perChecklistBySeason(),
      rank({ entity: 'species', metric: 'checklist_count', top: 10, extra: ['birds_counted'], kicker: 'The commonest feeder birds, by checklists reporting them', headline: (rows) => rows.length ? [{ b: rows[0].species_name }, ` was on ${F.fmtMetric('checklist_count', rows[0].checklist_count)} checklists, more than any other bird.`] : null }),
      rank({ entity: 'state', metric: 'checklist_count', top: 10, kicker: 'Where the counters are' }),
      stateMap({ kicker: 'Species per checklist, by US state', metric: 'species_per_checklist', legendTitle: 'Species per checklist', what: 'The average number of species one checklist recorded in each state.', query: (s) => S.run('{ group_by: state_province; aggregate: species_per_checklist, checklist_count; having: checklist_count >= 100 }', s, { ignore: ['state'] }), span: 12 }),
      irruptions(),
    ),
  ]
}

function states() {
  return [
    pageHead('States and provinces', 'Where FeederWatch counters are, and how much a count turns up in each place. Open one for its birds and its yards.'),
    seasonStrip(),
    blocks(
      rank({ entity: 'state', metric: 'checklist_count', top: 70, extra: ['species_per_checklist', 'birds_per_checklist'], span: 12, kicker: 'Every state and province, by checklists' }),
      stateMap({ kicker: 'Birds per checklist, by US state', metric: 'birds_per_checklist', legendTitle: 'Birds per checklist', what: 'The average number of birds one checklist counted in each state.', query: (s) => S.run('{ group_by: state_province; aggregate: birds_per_checklist, checklist_count; having: checklist_count >= 100 }', s, { ignore: ['state'] }) }),
      mostVaried(),
    ),
  ]
}

function birds() {
  return [
    pageHead('Species', 'Which birds come to feeders, which come and go from one winter to the next, and which turned up at just one yard.'),
    seasonStrip(),
    blocks(
      rank({ entity: 'species', metric: 'checklist_count', top: 40, extra: ['birds_counted', 'site_count'], span: 12, kicker: 'Species by checklists reporting them' }),
      irruptions({ top: 12 }),
      table({
        kicker: 'Rarities: species seen at five sites or fewer', open: { entity: 'species', key: 'species_name' }, sort: { key: 'site_count', desc: false },
        what: 'Full species reported at five sites or fewer under the page\'s filters, with where and how often. Many are escaped cage birds, birds far from home, or a local population that one participant watches all winter. Click one to open its page.',
        query: (s) => `${S.run('{ where: species_name is not null; group_by: species_name; aggregate: site_count, checklist_count, birds_counted, where_seen is state_province.min() }', s)} -> { where: site_count <= 5; select: *; order_by: site_count, checklist_count desc; limit: 200 }`,
        columns: [{ key: 'species_name', label: 'Species' }, { key: 'site_count', metric: 'site_count' }, { key: 'checklist_count', metric: 'checklist_count' }, { key: 'birds_counted', metric: 'birds_counted' }, { key: 'where_seen', label: 'First state or province (A to Z)', format: placeName }],
      }),
    ),
  ]
}

function sites() {
  return [
    pageHead('Sites and their yards', 'Each participant describes the count site every season: how built-up it is, whether there are cats, how many feeders. Here is what goes with a busier feeder, and the 500 sites with the most checklists.'),
    seasonStrip(),
    blocks(
      catsByHousing(),
      rateBy({ field: 'housing', filterKey: 'housing', metric: 'species_per_checklist', kicker: 'Species per checklist, by housing density', order: HOUSING_ORDER, what: 'The average species one checklist recorded at sites of each housing density, as the participant described it.' }),
      rateBy({ field: 'housing', filterKey: 'housing', metric: 'birds_per_checklist', kicker: 'Birds per checklist, by housing density', order: HOUSING_ORDER, what: 'The average birds one checklist counted at sites of each housing density.' }),
      rateBy({ field: 'snow', filterKey: 'snow', metric: 'birds_per_checklist', kicker: 'Birds per checklist, by snow on the ground', order: SNOW_ORDER, what: 'The average birds one checklist counted, by the snow depth the participant recorded for the count. Snow depth is reported as a bucket, so the buckets are compared, never averaged.' }),
      rateBy({ field: 'snow', filterKey: 'snow', metric: 'species_per_checklist', kicker: 'Species per checklist, by snow on the ground', order: SNOW_ORDER, what: 'The average species one checklist recorded, by the snow depth the participant recorded for the count.' }),
      siteTable({ kicker: 'The sites with the most checklists' }),
    ),
  ]
}

function about() {
  return aboutPage({
    lede: 'Project FeederWatch is a winter count of the birds at backyard feeders, run by the Cornell Lab of Ornithology and Birds Canada. Participants pick count days from November to April and record the most of each species they see at once.',
    notes: [
      { title: 'What is counted', text: 'Only rows FeederWatch marks valid: unvalidated rows hold impossible counts. A checklist with no valid row is not here.' },
      { title: 'Seasons', text: 'A season runs November to April and is named by the year it starts, so 2023-24 is season 2023.' },
      { title: 'Species', text: 'A species is a full species: subspecies and domestic types count as their species; hybrids, slashes and "sp." entries count toward birds but not toward species.' },
      { title: 'Per checklist', text: 'Counts depend on effort: more checklists find more birds. The pages lead with checklists and with averages per checklist so places and seasons can be compared. Sites still differ in how long they watch.' },
      { title: 'Habitat', text: 'Housing density, cats and feeders come from the site description a participant files each season. About one in five checklists has no description, and those are left out of habitat comparisons.' },
      { title: 'Privacy', text: 'A count site is usually someone\'s home. The app shows no coordinates: latitude only to the nearest degree, longitude not at all.' },
    ],
  })
}

function statePage() {
  return [
    entityHead({ metric: 'checklist_count' }),
    seasonStrip(),
    blocks(
      figures({ metrics: HEAD, kicker: 'Its counts' }),
      bySeason({ metric: 'checklist_count', kicker: 'Its checklists by season' }),
      perChecklistBySeason(),
      speciesHere({ top: 15 }),
      share({ field: 'housing', metric: 'checklist_count', kicker: 'Its checklists by housing density', what: 'How this place\'s checklists split by the housing density the participant described. Checklists with no site description are left out.' }),
      share({ field: 'cats', metric: 'checklist_count', kicker: 'Its checklists, by whether cats were reported' }),
      rateBy({ field: 'housing', filterKey: 'housing', metric: 'species_per_checklist', kicker: 'Species per checklist, by housing density', order: HOUSING_ORDER, what: 'The average species one checklist recorded here at sites of each housing density.' }),
      rank({ field: 'housing', metric: 'avg_feeders', top: 4, kicker: 'Feeders per site, by housing density', what: 'The average number of feeders of every kind a site description reported, by housing density. A description that left every feeder question blank counts as zero.' }),
      siteTable({ kicker: 'Its sites', limit: 200 }),
    ),
  ]
}

function speciesPage() {
  return [
    entityHead({ metric: 'checklist_count' }),
    seasonStrip(),
    blocks(
      speciesShareBy({ field: 'season', kicker: 'Share of checklists reporting it, by season', ignore: ['season'], name: seasonLabel, order: null, onPick: (v) => store.toggleFilter('season', v), what: 'The share of all checklists in each season that reported this species, every season shown whatever the season filter says. A share, not a count of birds, so a season with more counts does not look like a boom. Click a season to filter to it.' }),
      bySeason({ metric: 'birds_counted', kicker: 'Birds counted, by season' }),
      stateMap({ kicker: 'Where it is reported: share of each US state\'s checklists', metric: 'reported_on', legendTitle: 'Share of checklists', what: 'The share of all checklists in each state that reported this species. States with fewer than 100 checklists are left out.', query: (s) => S.run(`{ group_by: state_province; aggregate: reported_on is checklist_count { where: species_name = ${S.lit(s.id)} } / nullif(checklist_count, 0), checklist_count; having: checklist_count >= 100 }`, s, { entity: false, ignore: ['state'] }), span: 12 }),
      rank({ entity: 'state', metric: 'checklist_count', top: 12, extra: ['birds_counted'], kicker: 'The states and provinces with the most checklists reporting it' }),
      speciesShareBy({ field: 'count_month', kicker: 'Share of checklists reporting it, by month', ignore: ['month'], name: monthLabel, order: WINTER, onPick: (v) => v !== undefined && store.toggleFilter('month', v), what: 'The share of all checklists in each month, November to April, that reported this species. Click a month to filter to it.' }),
      speciesShareBy({ field: 'housing', kicker: 'Share of checklists reporting it, by housing density', ignore: ['housing'], order: HOUSING_ORDER, onPick: (v) => v !== undefined && store.toggleFilter('housing', v), what: 'The share of checklists at sites of each housing density that reported this species. Click a density to filter to it.' }),
      speciesShareBy({ field: 'snow', kicker: 'Share of checklists reporting it, by snow depth', ignore: ['snow'], order: SNOW_ORDER, onPick: (v) => v !== undefined && store.toggleFilter('snow', v), what: 'The share of checklists at each snow depth that reported this species. Click a depth to filter to it.' }),
      speciesShareBy({ field: 'cats', kicker: 'Share of checklists reporting it, with and without cats', ignore: ['cats'], order: ['No cats reported', 'Cats reported'], onPick: (v) => v !== undefined && store.toggleFilter('cats', v), what: 'The share of checklists that reported this species at sites whose participant reported cats, and at sites with none. What goes together, not what causes what.' }),
    ),
  ]
}

function sitePage() {
  return [
    entityHead({ metric: 'checklist_count' }),
    h('p', { class: 'site-note', text: 'A site is usually someone\'s home, so its place is shown only as its state or province.' }),
    seasonStrip(),
    blocks(
      figures({ metrics: ['checklist_count', 'species_richness', 'birds_per_checklist', 'species_per_checklist'], kicker: 'Its counts' }),
      bySeason({ metric: 'birds_per_checklist', kicker: 'Birds per checklist, by season' }),
      rank({ entity: 'state', metric: 'checklist_count', top: 1, kicker: 'Its state or province', headline: null, what: 'The state or province the site is in. Click it to open its page.' }),
      speciesHere({ top: 20, span: 12, kicker: 'The birds at this site' }),
      siteDescriptions(),
    ),
  ]
}

