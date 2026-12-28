# runtime

## Purpose

The browser runtime for in-package HTML data apps:
[`publisher.js`](publisher.js), served at `/sdk/publisher.js`. A page in a
package's `public/` directory loads it with
`<script src="/sdk/publisher.js">` and gets `window.Publisher`, which runs
Malloy queries against the page's own package over the REST API. The spec
files pin its contracts with the Console and with the server.

It is hand-written vanilla JavaScript with no build step and no imports.
It does not serve itself: `routes/data_apps.ts` does. It holds no
drawing code: the data app kit (a copy is in
[`logs-package/public/kit/`](../logs-package/public/kit/kit.js)) builds
on it. Data apps are described in
[html-data-apps.md](../../../../docs/html-data-apps.md); the full runtime
reference is the `malloy-html-data-apps` skill's
[`reference/runtime.md`](../../../../skills/malloy-html-data-apps/reference/runtime.md).

## Interface

`window.Publisher`, as listed in the header of [`publisher.js`](publisher.js):

- `query(model, malloy, opts?)`: compact rows. `queryFull(...)`: the full
  result, for `<malloy-render>`. Both `POST
/api/v0/environments/<env>/packages/<pkg>/models/<path>/query`; `opts`
  takes `environment`, `package`, `sourceName`, `queryName`, `givens`,
  `versionId`, the legacy `filterParams` and `bypassFilters`, and a `meta`
  object filled with `servedFrom`, `path`, `executionTimeMs` and `versionId`.
- `model(modelPath, opts?)`: the model's sources and their docs.
- `packageResource(name, opts?)`: `build-plan` or `materializations`.
- `embed(selector, { src, height?, token? })`: frame a data app in a host
  page and resize it from the frame's size messages.
- `colorScheme`, `onColorScheme(fn)`, `colorSchemeApplied(mode)`: the
  reader's light or dark mode, from the host.
- `context` (`{ environment, package }` read from the URL) and
  `setToken(token)` (a bearer token in place of cookies).

Who loads it: `routes/data_apps.ts` answers `/sdk/publisher.js` from the
path `boot/main_server.ts` resolves (`dataAppRuntimePath`): `dist/runtime/`
in a build, which `build.ts` copies from here, or this directory from
source. Its callers are pages: package `public/` apps such as
[`logs-package/public/`](../logs-package/README.md).

Tests: the four `*.spec.ts` files run with the server's unit tests
(`bun run test:unit`). Three evaluate `publisher.js` in a `vm` sandbox
standing in for a window; `publisher_embed.spec.ts` reads the frame
`embed` builds on a host page.

## Domain model

It owns no server-side records. In the page it keeps the inferred context
(environment and package), an optional bearer token, the version the page is
pinned to, and the current colour scheme.

## Architecture

One immediately invoked function that works out its context and pinned
version, sets `window.Publisher`, and then starts three behaviours (framing,
colour scheme, live reload), each a no-op when it does not apply:

- **Context.** The environment and package come from the URL:
  `/environments/<env>/packages/<pkg>/…` (the Console's viewer) or
  `/apps/<env>/<pkg>/…` (a hosted embed surface).
- **Version pinning.** A page opened with `?versionId=` keeps querying its
  own package at that version when the package has it, and otherwise at the
  latest (`publisher.pin.spec.ts`).
- **Live reload.** Only on the viewer URL: it subscribes to the package's
  `…/events` Server-Sent Events stream and reloads the page when the model
  or a file it loaded changes (`publisher.liveReload.spec.ts`).
- **Framing.** Inside an iframe it posts its size to the parent
  (`publisher:resize`) and follows the host's colour scheme
  (`publisher:color-scheme`; `publisher.colorScheme.spec.ts`). These
  message shapes must stay in sync with
  `packages/sdk/src/utils/dataAppEmbed.ts`, which the Console uses; this
  file cannot import it.

Dependencies in: the browser and the `/api/v0` REST routes. Dependencies
out: no server code imports it. ESLint counts `runtime/` as an adapter
(rule R16 in `eslint.config.mjs`).

## Where to start reading

1. The header comment of [`publisher.js`](publisher.js): the whole API.
2. `rawQuery` in [`publisher.js`](publisher.js): how a query is sent.
3. `setUpLiveReload` and `setUpEmbeddedSelfBehaviors`: the page-side behaviours.
4. [`publisher.pin.spec.ts`](publisher.pin.spec.ts): how the specs drive it.
