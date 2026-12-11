// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// What board.js and board-pages.js share: where the package is, and small DOM and fetch helpers.
// Every value from the server is set with textContent, never innerHTML.

import { TOUR } from './board-steps.js'

const fromPath = location.pathname.match(/\/environments\/([^/]+)\/packages\/([^/]+)\//)
export const ctx = {
  environment: fromPath ? decodeURIComponent(fromPath[1]) : TOUR.environment,
  package: fromPath ? decodeURIComponent(fromPath[2]) : TOUR.package,
}
const env = encodeURIComponent(ctx.environment)
const pkg = encodeURIComponent(ctx.package)
export const pkgApi = `/api/v0/environments/${env}/packages/${pkg}`

/** Console addresses for this package, on this server. */
export const consoleUrl = {
  package: () => new URL(`/${env}/${pkg}`, location.origin).href,
  model: (model, source) => new URL(`/${env}/${pkg}/${encodePath(model)}${source ? `?source=${encodeURIComponent(source)}` : ''}`, location.origin).href,
  report: (path) => new URL(`/${env}/${pkg}/${encodePath(path)}`, location.origin).href,
  app: () => new URL(`/environments/${env}/packages/${pkg}/`, location.origin).href,
}
function encodePath(p) { return String(p).split('/').map(encodeURIComponent).join('/') }

export const $ = (id) => document.getElementById(id)

export function h(tag, props = {}, ...kids) {
  const el = document.createElement(tag)
  for (const [k, v] of Object.entries(props)) {
    if (v === null || v === undefined || v === false) continue
    if (k === 'text') el.textContent = v
    else if (k === 'class') el.className = v
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v)
    else el.setAttribute(k, v === true ? '' : v)
  }
  el.append(...kids.flat().filter((x) => x !== null && x !== undefined && x !== false))
  return el
}

export async function getJson(url) {
  try {
    const res = await fetch(url, { credentials: 'include', cache: 'no-store' })
    return res.ok ? await res.json() : null
  } catch {
    return null
  }
}

/** POST JSON. Answers { ok, status, body }, where body is the parsed reply or null; a network
 *  failure answers ok false with status 0. */
export async function postJson(url, payload) {
  try {
    const res = await fetch(url, {
      method: 'POST', credentials: 'include', cache: 'no-store',
      headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload),
    })
    let body = null
    try { body = await res.json() } catch { /* not JSON */ }
    return { ok: res.ok, status: res.status, body }
  } catch {
    return { ok: false, status: 0, body: null }
  }
}

/** A string, or '' for anything else. */
export const str = (v) => (typeof v === 'string' ? v : '')
