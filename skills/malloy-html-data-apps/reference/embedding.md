<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Embedding an HTML Data App

> `Publisher.embed(selector, { src })` drops a package page into a host page as a sandboxed, auto-resizing iframe. Same-origin embeds authenticate with the browser's cookies; cross-origin embeds need a signed token.

> **A cross-origin embed also needs the server to permit it.** Publisher sends `Content-Security-Policy: frame-ancestors 'self'` by default, so a page embedded from another origin is refused by the browser and renders blank -- with nothing logged server-side, which makes it look like a broken page rather than a policy. The deployment must set `PUBLISHER_FRAME_ANCESTORS` to the host page's origin (space-separated for several, or `*` to allow any). Check this first when an embed is blank: the browser console names `frame-ancestors`.

## The host-page pattern

```html
<script src="https://your-publisher/sdk/publisher.js"></script>
<div id="dashboard"></div>
<script>
  const handle = Publisher.embed("#dashboard", {
    src: "https://your-publisher/environments/demo/packages/sales/index.html",
  });
  // handle.destroy() removes the iframe and detaches its listeners.
</script>
```

`embed(selector, options)` returns `{ iframe, destroy(), send(type, payload), on(type, fn) }`. Options: `src` (a string or a `URL`, required, not blank, with an http(s) origin), `getToken` (a function returning the bearer token, or a promise of it, for cross-origin auth; it is called each time a token is needed, and one that has not settled in 10 seconds is dropped, so the bind goes without a token; one that throws, rejects or resolves to something that is not a non-empty string is a failed one, logged on the host, with the same result), `token` (deprecated, removed at 1.0.0: a signed token appended as `embed_token`), `height` (omit to auto-size; a number is treated as pixels), `allow` (the iframe permissions policy; `clipboard-write; fullscreen` when omitted, `""` for none) and `sandbox` (the iframe sandbox tokens, replacing the default below).

`send(type, payload)` is a request to the page that resolves with its reply; `on(type, fn)` listens for the page's events and returns an unsubscribe. `send` takes `givens.set` or an `app.*` type of your own, and `on` takes `app.*`, `query.ran`, `givens.changed`, `version.unavailable` and `handles.changed`; any other type throws a `TypeError`. A `send` waits until the page's link has seen the host's newest hello (so a send made after the iframe's load goes to the document that load made), and rejects after 5 seconds without a reply. A `givens.set`'s `givens` is an object carrying only strings, finite numbers, booleans, `null`, and dense arrays and plain objects of them; `undefined` (the page's own `setGivens` would drop it), a `Date`, `Map` or class instance, a sparse array, `NaN`, a bigint, a function, a cycle, `givens` as an array, a scalar or missing, or a `toJSON` that turns the patch into anything but an object rejects with a `TypeError` at once. The patch is copied at the `send`. The page must have registered a handler for what you send (`handle.send("givens.set", { givens })` needs the page to call `Publisher.onGivensChange`; see `reference/runtime.md`), or the reply is an `unhandled` error. The server enables the channel only for hosts named in `PUBLISHER_FRAME_ANCESTORS` as an exact origin or a leading-label wildcard (`https://*.example.com`); with `*` there is none, and the embed still sizes itself.

## Sizing and the resize contract

Omit `height` and the frame auto-sizes. The embedded page measures its real content height and posts a `publisher:resize` message to the host, which resizes the iframe and accepts that message only from the iframe it created. You write none of this; it ships in `/sdk/publisher.js`, so the embedded page only has to load that script.

Do not rely on `body { min-height: 100vh }` to drive the frame height. The runtime deliberately measures the content's bottom edge, not the viewport, to avoid a grow-forever loop.

## Inside the frame there is no viewport

The host scrolls; the frame does not. Inside an auto-sized frame `window.innerHeight` is the whole document, `window.scrollY` stays 0, and `position: fixed` means the top of the document rather than the top of the reader's screen. Two consequences, both invisible when the page is opened directly:

- **An auto-sized frame must never become scrollable.** Anything whose box reaches past the content's bottom edge (a sentinel, an absolutely positioned helper, an overlay) is scrollable overflow: the document grows past the height the host sized, and the reader's first wheel turns scroll the app inside its frame before the host moves. Keep every added element within the content, and check it with the harness rather than hiding overflow: a fixed-height frame (`height` above, or `publisher:fit`) needs the app to scroll inside it.
- **Anything that floats over the page needs placing.** A drawer, a compare tray, a toast: built with `position: fixed` it opens at the top of the document, far above the reader, and focusing it scrolls the host page up to meet it. `reference/overlays.md` is the recipe: track the slice of the page the reader can see, place one clipped layer over it, contain its scroll, and focus without scrolling.

A frame as tall as its content changes more than these two. Each is invisible standalone:

- **`100vh` is the whole frame.** Size nothing to the viewport; a block sized to `100vh` grows to the host's height cap.
- **Sticky never sticks**, because the frame never scrolls. A sticky header or scope bar is fine as long as nothing
  depends on it staying in view.
- **`scrollTo`, `scrollBy` and `scrollY` do nothing**, while `scrollIntoView` scrolls the host. To land a reader at
  the top of a new view, call `scrollIntoView({ block: 'start' })` on its header, as the kit does.
- **`IntersectionObserver` ignores `rootMargin` in a cross-origin frame**, so a lazy tile starts loading as it
  enters the screen rather than before (`reference/lazy-load.md`).
- **The runtime measures the bottoms of `body`'s children**, so a margin on the last child sits outside the
  measurement and gives the frame an inner scrollbar. Put the space inside, as padding.
- **The host may cap the frame's height**, for example at 20,000 px. A view runs taller at phone width than at
  desktop, by half again or more, so keep each view under about 5,000 px at desktop width; split a long view into two
  views rather than growing one.
- **What the frame refuses fails silently.** Publisher's frame sandbox allows scripts, same-origin requests and
  forms, so a download (a CSV button), a new tab and an `alert` do nothing inside it, though each works standalone.
  A clipboard write and full screen work in the same-origin Console, and are refused in a frame on another origin
  unless the host delegates them. A host may allow more. Check the kit's "Download CSV" and "Copy link"
  in the frame your app will live in.

Test embedded, not just standalone: the Publisher console renders a package's app at `/<env>/<package>/data-apps/<path>`, which exercises the same resize contract a host does (`reference/verification-harness.md`).

## Auth

- Same-origin or same-tenant: pass no token. The browser's cookies authenticate the iframe.
- Cross-origin: mint a short-lived signed token server-side and return it from `options.getToken`. The runtime sends it to the page in the reply that binds the page (the page's first query waits up to 5 seconds for it; a `getToken` that has not settled in 10 seconds is dropped, and the bind goes without a token) and attaches it to the page's queries; the embedded page does nothing. The host never pushes a fresh token: a query that gets a 401 asks for one with a request and retries once (a host with no `getToken` answers `unhandled` and the query fails at once), so a long-lived page pays one 401 and one token request each time its token expires; size the token's lifetime for that. Keep it short-lived and scoped to that one embed, and never put a long-lived or admin token in client HTML.
- The older `options.token` appends the token to the iframe URL as `embed_token`, and the page must read it (from `location.search`) and call `Publisher.setToken(token)`. It is deprecated: a URL token lands in browser history, Referer headers, and server logs.

## Guardrails (v1)

- By default the iframe is sandboxed (`allow-scripts allow-same-origin allow-forms allow-downloads allow-popups`), with `clipboard-write` and `fullscreen` allowed. A download, a link in a new tab, a copy and full screen work; the opened tab keeps the sandbox, so its own dialogs do nothing and Chromium won't show a PDF in it: link a PDF with `download`. Top-level navigation and `alert`, `confirm`, `prompt` and `print` do not: drive dialogs in-page. A host's own `sandbox` replaces these tokens.
- Every embed adds a random `#publisher-nonce=` fragment to `src`. The page reads it once, removes it from its URL, and proves it once per host, on the port of the newest hello it has from that host; the host sends nothing on a port until the nonce checks out. Do not strip or reuse it. A reload of the page keeps it (the runtime holds it in the history entry's state) as long as the page passes `history.state` through when it calls `pushState` (the kit and the examples do), and loses it at a hash change, which starts an entry with no state; a router that owns `history.state` (React Router, for one) loses it; to reload a frame from the host, embed it again, since setting the same `src` again only scrolls. A host that owns its own iframe uses `createDataAppBridge` with one bridge per iframe, and passes the same `nonce` when it creates the bridge again. A page that replaces its history entry's state (`history.replaceState(null, …)`) drops the nonce for its next reload, so it should pass `history.state` through.
- The page's `query.ran` event hands the host the text and givens of every query the page runs. Any host `frameAncestors` allows receives them, so embed a page only in a host you would show those to.
- Embedded author JavaScript runs with the viewing user's data authority, so treat everything under `public/` as strictly first-party code: do not load untrusted third-party scripts, and do not move query results off to other hosts. Tighter per-embed isolation is planned.
