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
/** The Console's page for this package, on this server. */
export const packagePageUrl = () => new URL(`/${env}/${pkg}`, location.origin).href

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

/** A string, or '' for anything else. */
export const str = (v) => (typeof v === 'string' ? v : '')
