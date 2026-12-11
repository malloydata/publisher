<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# In-package HTML data apps

A package can ship a `public/` directory of plain web files next to its `.malloy`
files. Publisher serves that directory and exposes a small JavaScript runtime at
`/sdk/publisher.js` so the page can run Malloy queries against the package's
models and render whatever you like with the front-end tools you already know
(Chart.js, D3, plain DOM, or `<malloy-render>`). There is no build step, no npm
install, and no framework requirement. You write HTML, CSS, and JavaScript, and
Publisher serves it and answers its queries.

Ship any library you use inside the package's `public/` directory and load it
with a relative path, rather than from a CDN. The bundled examples put theirs in
`public/vendor/`. Two reasons: agent sandboxes and many corporate networks block
CDNs, and the failure is easy to miss, because the script never runs, so the page
comes up with empty charts and whatever renders after them; and a page's JavaScript runs with the viewing
user's data authority, so it is worth knowing exactly what you are loading.

> **What this is:** a self-contained dashboard written in plain HTML/CSS/JS, shipped *inside* a
> package and **served by Publisher** — no build step, no framework, no npm. It's the supported way to
> ship a custom UI. (For zero-code exploration, use the [Publisher Console](./console.md); to build
> against the data programmatically, see the [REST/MCP APIs](./api-overview.md).)

Reach for an HTML data app when you want a self-contained page of your own design that ships with the
model and needs no toolchain. A dashboard with no code is a [report](./reports.md). A page can also be *embedded* into another site as an auto-resizing iframe
with `Publisher.embed` (see [Embedding](#embedding)).

The bundled `storefront` package ships one, a four-tab Chart.js data app in
[`examples/storefront/public/index.html`](../examples/storefront/public/index.html) with its modules
in [`public/app/`](../examples/storefront/public/app/), backed by `Publisher.query` /
`Publisher.queryFull` calls against the model's views and filtered by the model's own
[givens](givens.md):

![The storefront HTML data app: a filter row, four KPI cards, revenue by month and by state, and a category performance table](screenshots/storefront-data-app.png)

Filters run new Malloy queries and repaint the KPIs, charts, and table in place — here in the bundled [`html-data-app`](../examples/html-data-app/) SaaS-subscriptions example:

![Selecting filters in an HTML data app re-queries and updates the KPIs, charts, and table live](screenshots/html-data-app-filtering.gif)

## How it fits together

```
my-package/
  publisher.json        # package manifest (name, version, description)
  subscriptions.malloy  # one or more models
  subscriptions.parquet # data the models read
  public/               # everything in here is web-served
    index.html          # can be one self-contained file, or split out css/js
    embed-test.html
    vendor/             # chart library, vendored rather than loaded from a CDN
      chart.umd.js
```

Publisher serves the contents of `public/` at:

```
/environments/<env>/packages/<pkg>/<file>
```

so `public/index.html` is the package's landing page and any other file under
`public/` loads at its relative path. That is the *latest* form; each published
version also has its own (see [URLs and versions](#urls-and-versions)). Only
`public/` is reachable over the web. The models, the data
files, and `publisher.json` live outside it and are never served; the page
reaches model data only through the query API, which goes through the same
governance (filters, `private:` fields, authorize annotations) as any other
Publisher client.

Note the `/environments/.../packages/...` prefix. The web UI opens a model at the
shorter `/<env>/<pkg>/<file>.malloy`, so that form is an easy guess for a page
too, and it is a different route. A server running the built app redirects the
guess to the URL above rather than leaving you on an app page that cannot find
the file, once that environment and package are loaded; before that, and during a
cold start, you get a 404 page naming the URL, and following it loads them.
Running the Vite dev server instead, every unmatched path is handed to Vite, so
there you get the app shell and a page naming the URL to use.

A package becomes a data app simply by having a `public/` directory. There is no
flag to set in `publisher.json`.

## Quick start

Copy the worked example and run it with live reload:

```bash
mkdir -p /tmp/publisher-demo
cp -R examples/html-data-app /tmp/publisher-demo/
cat > /tmp/publisher-demo/publisher.config.json <<'JSON'
{
  "frozenConfig": false,
  "environments": [
    {
      "name": "demo",
      "packages": [{ "name": "html-data-app", "location": "./html-data-app" }],
      "connections": []
    }
  ]
}
JSON

PUBLISHER_ROOT=/tmp/publisher-demo \
  bun run packages/server/src/server.ts --watch-env demo
```

Open `http://localhost:4000/environments/demo/packages/html-data-app/`. Edit a
file under `public/` and the open page reloads on its own; edit the `.malloy`
model and the package recompiles. The `--watch-env` part is what enables that
loop (see [Live reload](#live-reload) below).

The smallest page that talks to a model is:

```html
<!doctype html>
<title>Subscriptions</title>
<pre id="out"></pre>
<script src="/sdk/publisher.js"></script>
<script>
  Publisher.query("subscriptions.malloy", "run: subscriptions -> plan_mix").then((rows) => {
    document.getElementById("out").textContent = JSON.stringify(rows, null, 2);
  });
</script>
```

## The runtime

Load the runtime once per page with a root-relative script tag, so it resolves
through Publisher no matter which environment or package the page is served
under:

```html
<script src="/sdk/publisher.js"></script>
```

It attaches a single global, `window.Publisher`. The script has no dependencies
and adds nothing to the page's markup.

| Member | Signature | Returns |
|---|---|---|
| `Publisher.query` | `(modelPath, malloy?, opts?)` | `Promise<Array>` of row objects |
| `Publisher.queryFull` | `(modelPath, malloy?, opts?)` | `Promise<MalloyResult>` (full envelope) |
| `Publisher.embed` | `(selector, options)` | `{ iframe, destroy(), send(type, payload), on(type, fn) }` |
| `Publisher.context` | property | `{ environment, package }` inferred from the URL, else taken from the injected [page context](#page-context) |
| `Publisher.setToken` | `(token \| null)` | `undefined`; the token then applies to all later queries on the page |
| `Publisher.on` | `(type, fn)` | an unsubscribe function; `fn(payload, meta)` handles a message from the host (`app.*` only; any other type throws a `TypeError`, and a host's givens arrive through `onGivensChange`), and what it returns answers a request |
| `Publisher.emit` | `(type, payload?)` | `true` if the event was posted or queued, `false` if the bus is off, no host can bind, the queue (100 events) is full, or the payload cannot be cloned; `type` must be `app.*`, else a `TypeError` |
| `Publisher.givens` | property | a copy of the page's givens store |
| `Publisher.setGivens` | `(givens)` | `undefined`; merges `givens` into the store, notifies `onGivensChange` listeners; a bound host hears the store as `givens.changed` (see [Talking to the host](#talking-to-the-host)). Does nothing when the store would not change |
| `Publisher.onGivensChange` | `(fn)` | an unsubscribe function; `fn(givens)` runs after a `setGivens` that changes the store, and during the `onGivensChange` call itself when a seed is held and applying it changes the store (see [Talking to the host](#talking-to-the-host)) |
| `Publisher.model` | `(modelPath, opts?)` | `Promise<Model>`: the model's sources, fields and their annotations |
| `Publisher.packageResource` | `("build-plan" \| "materializations", opts?)` | `Promise<JSON>`: what Publisher builds for the package, and its runs, newest first (`opts.limit` reads only the newest) |
| `Publisher.colorScheme` | property | `"light"`, `"dark"`, or `null` until the framing page sends one |
| `Publisher.onColorScheme` | `(fn)` | a function that stops `fn`; `fn` is called with each mode, at once if one is known |
| `Publisher.colorSchemeApplied` | `(mode)` | `undefined`; tells the framing page the page has drawn `mode` |

`on`, `emit` and the givens members are the page's side of the [host
bus](#talking-to-the-host). `on` handles nothing and `emit` returns `false` on a page that nobody
embeds; the givens store (`setGivens`, `givens`, `onGivensChange`) works with or
without a host.

`query` and `queryFull` take `opts.meta`, an object the runtime fills with `servedFrom`, `path` (the table that
served the answer and the ones considered), `executionTimeMs` and `versionId` (the version the query was pinned to,
or `null`). `model` and `packageResource` read the same pinned version as the page's queries.

A page in a frame hears the reader's light or dark mode as `publisher:color-scheme` (`{ type, mode }`), asks for it
with `publisher:color-scheme-request`, and answers `publisher:color-scheme-applied` once it has drawn it. The
Publisher console's viewer sends the mode; the runtime takes it from whatever window framed the page, since it only
changes how the page looks.

### Querying

`Publisher.query(modelPath, malloy, opts)` runs a Malloy query against one model
in the current package and resolves to an array of plain row objects, ready to
feed a chart or a table.

```js
// Run a named view defined in the model.
const rows = await Publisher.query("subscriptions.malloy", "run: subscriptions -> plan_mix");
// rows -> [{ plan: "Pro", account_count: 272 }, { plan: "Starter", account_count: 255 }, ...]
```

`modelPath` is the model file's path within the package, with `/` separators
(here `"subscriptions.malloy"`; a nested model would be `"models/events.malloy"`). The
second argument is any Malloy query string. Build the model's queries the way you
would anywhere else: run a pre-built view, refine it, or write an ad-hoc query.

```js
// Refine a view with a filter at call time.
await Publisher.query("subscriptions.malloy", "run: subscriptions -> plan_mix + { where: plan = 'Pro' }");

// A single-row KPI view: read element [0].
const [kpis] = await Publisher.query("subscriptions.malloy", "run: subscriptions -> kpis");
document.getElementById("mrr").textContent = kpis.active_mrr;
```

Defining frontend-friendly views in the model (pre-aggregated, pre-sorted, one
per tile) keeps the page's query strings short and the work on the server. The
example's `subscriptions.malloy` does exactly this with `kpis`, `mrr_by_month`,
`plan_mix`, and `accounts`.

A dashboard usually issues several queries at once and renders them together:

```js
const [kpisRows, byMonth, planMix, accounts] = await Promise.all([
  Publisher.query("subscriptions.malloy", "run: subscriptions -> kpis"),
  Publisher.query("subscriptions.malloy", "run: subscriptions -> mrr_by_month"),
  Publisher.query("subscriptions.malloy", "run: subscriptions -> plan_mix"),
  Publisher.query("subscriptions.malloy", "run: subscriptions -> accounts"),
]);
```

> **See it working.** The example's
> [`public/index.html`](../examples/html-data-app/public/index.html) does exactly this in its
> `refresh()` — four `Publisher.query` calls fanned out with `Promise.all`, driving two Chart.js
> charts, a KPI row, and a filterable table, all from the views in
> [`subscriptions.malloy`](../examples/html-data-app/subscriptions.malloy).

The third argument, `opts`, is optional:

| Option | Type | Effect |
|---|---|---|
| `sourceName` | string | The source a `queryName` view hangs off. Not valid alone: `sourceName` without `queryName` is a 400 |
| `queryName` | string | Run a saved query or view by name. Pair with `sourceName` for a view on a source; alone it runs a model-level query |
| `environment`, `package` | string | Override the environment or package the query targets, for pages not served under `/environments/<env>/packages/<pkg>/` or `/apps/<env>/<pkg>/` |
| `givens` | object | A name→value map bound as Malloy [`given:`](./givens.md) runtime parameters for this query. Merged over the page's givens store (`Publisher.setGivens`), so a key set here wins |
| `versionId` | string | Query this published version of the package instead of its `latest` (see [package versions](./package-versions.md)). A page served at a version already queries that version of its own package |

**Versions.** A page is served from one
[package version](./package-versions.md), `latest` at the short URL, and pins every query it
makes to its own package to that version (see [URLs and versions](#urls-and-versions)). A query that
sets `opts.package` to another package gets that package's `latest`, and
`opts.versionId` pins a single query. A page whose HTML predates the injected
context (a cached copy, or one served through a proxy that rewrites it away)
falls back to `?versionId=` in its URL: the runtime reads the package at that
version once, and pins only if the package has it. An answer that the package
cannot serve that version (`400`, `404` or `410`) is remembered as "no"; any other
status (a `401` or `403` a token can change, `408`, `429`, a `5xx`) or no answer is
not, so the call whose check failed runs unpinned and the next call asks again.

A query takes its options when it is called, not when it goes out: a page that
reuses one `opts` object and changes it while the query waits for the bind sends
what `opts` held at the call, its `givens` and `filterParams` copied then, so even
a change made in place does not reach it. The held givens are the exception: each
attempt reads them as it is built, after the wait for the bind and the version check,
so the host's givens ride the first query and a retry after a `401` reads them again.
`query.ran` and `meta` describe the attempt that ran. A key
of `opts.givens` set to `undefined` stays a key: it hides the held given of that
name for that query, which then goes out without it, and its `query.ran` reports the
givens the request sent, without it. A function or a symbol is dropped, as a copy
through JSON drops it, and hides nothing; a key named `__proto__` is an ordinary given.

**Givens and the page's store.** A page that holds filter state can keep it in
the runtime: `Publisher.setGivens({ region: "EMEA" })` merges into a store that
every later `query` and `queryFull` reads, under whatever `opts.givens` carries.
It re-runs nothing itself: the page subscribes with
`Publisher.onGivensChange(fn)` and re-queries there, so a click on the page and
a command from the host (`givens.set`, below) take one path. The store rides
along only once it is non-empty, so a page that never calls `setGivens` sends
exactly the request it always did, and only on queries to the page's own
package: a query aimed at another package carries just its own `opts.givens`.
A page served from outside any package (its `Publisher.context` is empty, so
its queries name `opts.environment` and `opts.package`) has no own package, so
it never sends the store: it must pass `opts.givens` on every query, and
`setGivens` on such a page logs a one-time console warning.
Publisher rejects a given name a model does not declare, so **every model of
the page's own package that the page queries must declare every given the store
holds**; a model that does not answers `400`. Keep a given a model does not
declare out of the store and pass it in that query's `opts.givens` instead.

`queryName` (with `sourceName` for a view on a source) is the alternative to
passing a `run:` string as the second argument; use one path or the other, and
note `sourceName` on its own is a 400. For parameterized results, pass `givens`
alongside a model-defined view or query rather than assembling a `run:` string
on the page: Publisher binds those values as typed parameters server-side, so
they are never concatenated into query text.

**Do not interpolate free-text or otherwise untrusted input into the query
string.** Route it through `givens` instead. Two limits on that, both of which
matter:

- A `filter<T>`-typed given takes Malloy filter syntax _as its value_, so
  validate it against a known set like any other input. Scalar givens carry no
  syntax at all.
- `givens` is safe **parameterization**, not an authorization boundary. A
  client-supplied given is client-trusted unless a trusted tier upstream sets it
  from verified identity. Publisher has no per-package control that strips or
  finalizes one: identity-bound givens are a planned milestone, not a shipped
  feature. See [row-level-access.md](./row-level-access.md) and
  [authorize.md](./authorize.md).

Where you must build query text from input, constrain it to a known set and
escape it, or keep the filtering in model-defined views. The
`malloy-html-data-apps` skill (its `reference/runtime.md`) covers the same ground for an agent
writing the page.

`Publisher.queryFull(...)` takes the same arguments but resolves to the full
Malloy result envelope rather than just the rows. Use it when you want to hand
the result to `<malloy-render>` and let Malloy draw the chart; use `query` when
you want the raw rows to drive your own rendering.

On a failed query the returned promise rejects with an `Error` whose message is
prefixed `Publisher.query:`. The error carries `error.status` (the HTTP status)
and `error.response` (the parsed JSON body), so you can branch on a missing
filter, a compile error, or a permission failure.

### URLs and versions

A package with [published versions](./package-versions.md) serves each one's
`public/` at its own URL:

```
/environments/<env>/packages/<pkg>/versions/<version>/public/<file>
```

The page and every relative URL in it (`./app.js`, a stylesheet's `url()`, an
image) resolve under that path, so a page opened at a version loads that
version's assets too, not `latest`'s. The rules:

- **The short URL serves `latest` directly.** A GET to
  `/environments/<env>/packages/<pkg>/<file>` answers `200` from the package's
  current version, never a redirect, so a bookmark keeps following `latest`. An
  `.html` or `.htm` file (or a directory's `index.html`) carries the
  [page context](#page-context) whose `versionId` names that version, which
  pins the page's queries. Its relative assets resolve at the short URL, so each
  comes from whatever `latest` names when it is fetched: a page left open across a
  publish can mix newer assets with queries pinned to the version it opened at.
  A URL with an explicit version id (the listing's link, `packageFileUrl`) keeps them
  together; `versions/latest/…` follows `latest` and can cross a publish too.
- **`?versionId=` on the short URL redirects.** A page opened at
  `…/index.html?versionId=1.2.0` answers `302` to version 1.2.0's URL
  (`no-store`, the rest of the query kept) when the package has that version, so
  its relative assets load from 1.2.0 too. A `versionId` that names no version of
  the package serves `latest`, with no redirect. Assets at the short URL are
  served directly, from `latest` or from the version `?versionId=` names.
- **`latest` in the path** (`…/versions/latest/public/…`) serves the version
  `latest` names now, directly, whatever `?versionId=` says. A package with no
  version records, such as one watch mode mounts in place, has no versioned
  URLs: this one answers it with the static 404, and the short URL serves it.
- **Every response revalidates.** Each data-app file response, a page or an
  asset, at the short URL or under a version, is `Cache-Control: private,
  no-cache` with an `ETag` (the `302` above is `no-store`), and none is `immutable`: the injected context follows the server's configuration, the short URL follows `latest`, and a deleted version's id can be published again (until the catalog keeps a tombstone, per the v1 plan).
- **The path wins.** On a versioned URL `?versionId=` is ignored, because a
  proxy that resolves a version appends its own to every request and the path is
  what names it.
- **Unknown or archived.** A version the package does not have gets the static
  404 page, which names both URL forms; an archived version answers `410`.
  `…/versions/<v>/public` without the trailing slash redirects (`308`) to the
  slash form.

A page can be opened at a versioned URL directly. The [data-app
listing](#listing-a-packages-data-apps) of a versioned package links
`…/versions/<version>/public/<file>` itself, so a page opened from it keeps its
relative assets inside that version.

Relative links that stay inside `public/` work the same at both URLs. One that
climbs out of `public/` (`../..` above the package root) lands somewhere else under
`/versions/<v>/public/`, which sits three segments deeper than the short URL, so keep
a page's links inside `public/`.

### Page context

Every HTML file Publisher serves from `public/` (`.html` and `.htm`, including a
directory's index) has a JSON block spliced into it when it is loaded as a page,
so the runtime reads where it is instead of guessing from the URL. The request
decides: the block is added when its `Sec-Fetch-Dest` header is `document`,
`iframe` or `frame`, or is absent; for any other destination (a `fetch("./card.html")`
says `empty`) the file is sent unchanged. Responses carry `Vary: Sec-Fetch-Dest`.

```html
<script type="application/json" id="publisher-context">
{"v":1,"environment":"demo","package":"html-data-app","versionId":"1.2.0","apiBase":"/api/v0","hostOrigins":["'self'"]}
</script>
```

| Field | Meaning |
|---|---|
| `v` | Context format, `1` |
| `environment`, `package` | The names the page was served under. The runtime uses them only when its URL has none of the shapes it knows (below): a gateway may have renamed the path, and a name parsed from the URL is the one the API behind that gateway answers to |
| `versionId` | The version the page was served from, or `null` for a package with no version records. When set, every query to the page's own package is pinned to it, the `?versionId=` probe is skipped, and [live reload](#live-reload) is off: a version never changes |
| `apiBase` | The path the runtime calls the API under, `/api/v0` by default. Only a path on the page's own origin is honored; anything else is ignored |
| `hostOrigins` | Who may embed the page and talk to it over the [bus](#talking-to-the-host): the usable sources of `frameAncestors` (below) |

`hostOrigins` is built from the same `frameAncestors` setting that sets the CSP,
so there is one list. `'self'` (the default) stays as `'self'` and the runtime
reads it as the page's own origin. An exact origin (`https://app.example.com`)
and a wildcard host (`https://*.example.com`: that scheme, that port, any host
ending in `.example.com`) are kept. `*`, a scheme alone (`https:`), a wildcard
anywhere but the leading label, a source with a path, and a source with a `\` or
a `%` in it are dropped, because none can name a window to post to (a browser
drops such a CSP source, so a parser that read it would name another origin than
the browser enforces), and the server logs a warning at startup naming
each source it drops. So is a source with no scheme
(`app.example.com`), which is valid CSP but names no origin to post to: write
`https://app.example.com`. If nothing usable is left the bus is off and
the page keeps only the legacy size message.

The block is ASCII only (`<`, `>`, `&`, U+2028/9 and every non-ASCII character
are written as `\uXXXX`), so no name can close the element, and the page's bytes
are never decoded: the page's charset does not matter. The block goes after
the doctype, so the page stays out of quirks mode, then after a leading
`<html …>` and a leading `<head …>` when the page has them, so their attributes
survive (a script placed before an authored `<head>` would make the parser open a
head of its own and drop the authored tag's attributes). Only a byte-order mark,
whitespace and comments (within the first 64 KiB) may come before them for them
to be found. A page with no doctype, `<html>` or `<head>`, a fragment included,
gets the block at its start, past a UTF-8 byte-order mark. A UTF-16 page and one
over 2 MiB are sent unchanged (the runtime still pins the version from the
versioned path). An HTML response carries a weak `ETag`
(a hash of the file's size and modification time, a format version and the
injected block, so a matching `If-None-Match` is answered `304` after a `stat`,
without reading the file; replicas copy a package without keeping its
timestamps, so a request that lands on another replica is just a `200`, and, as
with `express.static`, a same-size file swapped in with its old modification
time can get a stale `304` in watch mode) and `Cache-Control: private, no-cache`
so every load revalidates; a `Range` request gets the whole page, since byte
offsets into a rewritten body mean nothing. Other files are sent as they are,
with the same `Cache-Control` and Express's own `ETag`.

**Serving Publisher behind a gateway.** A gateway that exposes Publisher under
other names or another path can set the context itself. With the
`trustPageContextHeader` setting on (`PUBLISHER_TRUST_PAGE_CONTEXT_HEADER=true`
or `--trust-page-context-header`; default off), the request header
`x-publisher-page-context`, a JSON object with any of `environment`, `package`
and `apiBase`, overrides those fields in the injected block. It cannot override
`hostOrigins`: those come from `frameAncestors` alone, so one setting decides
both the CSP and who the bus talks to.
Each value is validated: a name is a string of 1 to 256 characters that is not only
whitespace, is well-formed text (no lone surrogate, which would make the runtime's
URL encoding throw), has no control character, and is not `.` or `..` (a gateway may
serve Publisher under names of its own, spaces and accents included; those two would
climb out of the path the runtime builds), and `apiBase`
is a path starting with a single `/` (no scheme, `//`, backslash, `?`, `#`, `..`
segment or control character). One bad field makes
the whole header invalid: it is ignored, a warning is logged, and the page is
served with its real context. Every HTML
response served with the setting on carries `Vary: x-publisher-page-context`,
so a cache keeps the variants apart.

**The gateway must strip `x-publisher-page-context` from client requests**
before adding its own. With the setting on, whoever can set the header chooses
the names and API base of the page they are sent, which is a
gateway's decision and not a client's. Leave the setting off unless a trusted
tier sits in front of Publisher; with it off the header is never read.

**The URL's names win.** Two shapes are recognized: the in-app viewer's
`/environments/<env>/packages/<pkg>/...` (also at `/versions/<v>/public/`), and
`/apps/<env>/<pkg>/...`, which a host that embeds the app on a third-party site
may serve it from. When the page's URL has one of them, `Publisher.context` and
every default query target take the names from the URL, not from the injected
block: behind a gateway that renames paths (a worker that sees
`org___env`) the URL holds the names the client addressed, and the block holds
the internal ones. The block still supplies `versionId`, `apiBase` and
`hostOrigins`, and its names are used when the URL matches neither shape.

A page with no block at all (one over 2 MiB or in UTF-16, which the server sends
unchanged, one fetched by script, a copy cached before the server injected it, or
one served through something that rewrites it away) uses the URL alone. Served from
`/versions/<v>/public/`, it still pins `<v>` for every query to its own package
and never live-reloads (`latest` and `live` there name no version, so they pin
nothing and live reload stays on). Under either shape `query` and `queryFull` use the names
automatically, so a page served from inside its package does not need to name
its environment or package anywhere. If you serve the page from somewhere else
(for example a host page on another path that calls the API directly), pass
`environment` and `package` in `opts`.

### Auth

By default the runtime sends the browser's cookies with every request
(`credentials: "include"`) and adds no `Authorization` header, so a page served
to a logged-in user authenticates as that user with no extra code.

To authenticate with a bearer token instead, a host hands the page one over the
[bus](#talking-to-the-host): `Publisher.embed(..., { getToken })` puts it in the
reply that binds the page, and gives it again when the page asks. The host never
pushes a token: a token reaches the page only in that bind reply and in the
reply to the page's `auth.token.request`, and an identity switch reloads the
frame. A query waits for the bind first, so the first request already carries the
token. When a query gets a `401`:

- while its link is unbound, it waits for that link to settle, at most 15 seconds
  from that link's proof, not from the query: a bind with a new token retries at
  once, a replacement link is waited on the same way from its own proof, and a
  link whose wait runs out fails the query with its `401`;
- if the page already holds a newer token than the request carried, it retries at
  once;
- otherwise it sends the request `auth.token.request` once, waits up to 10 seconds
  for the host's `{ token }`, and retries once; a request still out when its link
  is replaced stops its 10 seconds, and is posted again at the new link's bind with
  10 seconds from that post, or fails the query with its `401` if that link's 15
  seconds from its proof run out first.

A `getToken` that has not settled in 10 seconds is dropped: the bind goes
without a token, a late result is ignored, and the next request asks again, so a
host whose tokens take longer than that to mint should cache them. A `getToken`
that throws, rejects, does not settle in 10 seconds or resolves to something that
is not a non-empty string is a failed one: at the bind it is logged on the host with
`console.error` and the bind goes without a token, and at a token request it is
logged and answered `handler_error` with `getToken failed`. A host with no
`getToken` answers `unhandled`, and the query fails with its `401` at once. Several queries that fail together share one request, and a retry
is never retried. A long-lived page therefore pays one `401` and one token
request each time its token expires; size token lifetimes for that. A page with
no nonce, so no host to ask (cookie auth, nothing embedding it), fails at once. A
page whose host never binds waits 5 seconds from the runtime's start for the
first query, then runs without the host.
`Publisher.setToken(token)` still works for a page that has a token from
elsewhere; pass `null` to clear it and fall back to cookies.

The older route, the `token` option of `Publisher.embed`, appends the token to
the iframe URL as `embed_token` for the page to read and hand to `setToken`. It
is **deprecated** and is removed at 1.0.0: a token in a URL lands in browser
history, `Referer` headers and server logs, where one delivered over the bus
does not. Either way the token is held in the page's JavaScript, so any script
the page loads can read it (see [Security model](#security-model)). A token
travels as the page's transport does, so serve Publisher and the host over https.

What the Publisher server enforces on these routes is the package's own model
governance: filter and runtime-parameter (given) rules, `private:` fields, and
`#(access_filter)` annotations are applied when the query compiles and runs. The static file, data-app-listing, and
events routes themselves are open; treat anything you put under `public/` as
world-readable to anyone who can reach the server, and keep secrets in the models
and the database, behind the query API, not in the page.

## Embedding

A page can be embedded in another page as an auto-resizing iframe with
`Publisher.embed`:

```html
<script src="https://your-publisher/sdk/publisher.js"></script>
<div id="dashboard"></div>
<script>
  Publisher.embed("#dashboard", {
    src: "https://your-publisher/environments/demo/packages/html-data-app/index.html",
  });
</script>
```

`embed(selector, options)` mounts an iframe into the element matched by
`selector` (a CSS string or an element) and returns
`{ iframe, destroy(), send(type, payload), on(type, fn) }`. Call `destroy()` to
remove it and detach its listeners; calling `embed` again lets you remount,
which is handy when the host swaps dashboards. `send` and `on` are the host's
half of the [bus](#talking-to-the-host).

Options:

| Option | Type | Effect |
|---|---|---|
| `src` | string or `URL` (required) | URL of the page to embed; a blank one is refused |
| `getToken` | `() => string \| Promise<string>` | The page's bearer token, sent in the bind reply and again when the page asks. Called each time a token is needed, so it may mint a fresh one. One that has not settled in 10 seconds is dropped: the bind goes without a token and a late result is ignored. Preferred over `token` |
| `token` | string | **Deprecated, removed at 1.0.0.** Appended to `src` as an `embed_token` query parameter for the embedded page to read |
| `height` | number or string | Fixed height (`number` is treated as pixels). Omit it to auto-size. |
| `allow` | string | Value for the iframe's `allow` attribute (permissions policy). Defaults to `clipboard-write; fullscreen`; pass `""` for none |
| `sandbox` | string | Value for the iframe's `sandbox` attribute. It replaces the whole default below, so keep `allow-scripts` (without it the frame is blank) and `allow-same-origin` (without it cookie auth fails). Pass `allow-scripts allow-same-origin allow-forms` to turn off downloads and new tabs. Do not add `allow-popups-to-escape-sandbox` or `allow-top-navigation`: either lets the page, or a tab it opens, redirect the host page |

By default the iframe is sandboxed with `allow-scripts allow-same-origin allow-forms
allow-downloads allow-popups`: the embedded page can save a file, open a link in
a new tab, and through the default `allow` copy text and go full screen. A tab it
opens keeps the sandbox, so the opened site's own dialogs do nothing; in Firefox
a tab that escaped it could redirect your page. Served from another origin
than your page, it cannot navigate your page or open a dialog over it; from the
same origin the sandbox is no boundary, since the page can reach your document.
Every embed also adds a random `#publisher-nonce=<n>` fragment to `src`, which
the bus uses to tell the page you embedded from anything that navigates into the
frame later. `src` must have an http(s) origin: every post the host makes names
that exact origin. When you omit `height`, the embedded page measures its own content and posts its
height to the host, which resizes the iframe to match; the host only accepts
those messages from the iframe it created. You do not write any of that wiring,
it ships in the runtime. `Publisher.embed` does not send the host's light or dark mode, so an embedded page keeps
its own. If your embedded page sets `body { min-height: 100vh }`
or similar, the runtime still measures the real content height rather than the
viewport, so the frame does not grow without bound.

For a same-origin or same-tenant embed, the browser's cookies authenticate the
iframe and you pass no token. For a cross-origin embed (your customer's app on a
different domain), mint a short-lived signed token on your server and return it from `getToken`; the
runtime attaches it to the page's queries. Mint the token server-side with
the same signing key the server verifies; never put a long-lived or admin token in client HTML.
A React host that owns its own `<iframe>` uses `createDataAppBridge` from
`@malloy-publisher/sdk` for the same exchange (see [Talking to the
host](#talking-to-the-host)).

**A cross-origin embed also needs the server to permit the framing itself**, which
is separate from authenticating it. Publisher sends `frame-ancestors 'self'` by
default, so the browser refuses a frame from another origin before any token is
read: the iframe renders blank, and nothing is logged server-side, which makes it
look like a broken page rather than a policy. Set `PUBLISHER_FRAME_ANCESTORS` to
the host page's origin on the deployment being embedded. If an embed is blank,
check the browser console first -- it names `frame-ancestors`.

## Talking to the host

An embedded page and the page that embeds it can exchange messages: the page
reports what it did (a query ran, a filter changed), and the host drives it (set
a filter, hand over a token). This is the **host bus**, a `postMessage` protocol
the runtime speaks for you. A page that nobody embeds never sends anything.

**Envelope.** Every message, in both directions, is

```json
{ "protocol": "publisher", "v": 1, "type": "givens.set", "id": "h1", "payload": { "givens": { "region": "EMEA" } } }
```

An `id` makes it a request. The answer repeats the `type` and `id` and adds
`"reply": true` with either a `payload` or `"error": { "code", "message" }`. A
request nobody handles is answered with error code `unhandled` (a handler that
throws gives `handler_error`; so does a handler whose reply cannot be cloned, with
the message `The host's reply could not be sent` from a host and `The page's reply
could not be sent` from a page, and a `getToken` that fails, with `getToken failed`.
Each is logged with `console.error` where it happened, and a getToken's cause is
never sent to the page); an event nobody handles is dropped,
and a handler that throws on an event is logged with `console.error`, on a page
and in a host.
Readers are tolerant: an unknown event is ignored, an unknown request gets
`unhandled`, unknown fields are ignored, and an error code a reader does not know
counts as a generic failure. A reply to a proof of a kind the page does not know
is ignored (see Handshake, step 4). A message with another
`protocol`, a `v` other than `1` (the major version of the bus), or a missing
`type` is ignored.

**Handshake.** Two channels carry the bus. Window messages, always posted to one
exact origin and never to `*`, carry only the handshake. Everything after it
travels on a `MessagePort`.

1. **Offer.** When its script runs, the page posts `offer` (no payload) to its
   parent's origin when it knows it (read from `location.ancestorOrigins`, else
   from the referrer; a parent of `"null"`, which Chrome reports for an iframe with
   `referrerpolicy="no-referrer"`, counts as unknown) and that origin matches a
   pattern in `hostOrigins`, which is how a wildcard host such as
   `https://*.example.com` hears it. Only when the parent is unknown does it offer
   to each exact origin in `hostOrigins` (never a wildcard), since a post with the
   wrong target origin is silently dropped and reaches only the right one. A known
   parent that matches no pattern is offered nothing. A page with no nonce neither
   offers nor accepts a hello.
2. **Hello.** The host answers every offer, and every `load` of its iframe, with
   `hello` `{ host, n }`, transferring a fresh port: `host` is an id the host
   makes at random per embed or bridge instance, and `n` counts the hellos that
   host has posted, this one included. `createDataAppBridge` also says hello when
   it is created, which covers an iframe that has already loaded
   (`Publisher.embed` makes its own iframe, so it has no such case). A hello
   carries one port, and the page uses the first and ignores any others. The page
   takes a `hello` only from `window.parent` at one of its `hostOrigins`. It keeps
   one link, to one host: a hello from another host replaces it.
3. **Proof.** On the link's port, which is the port of the newest hello it has
   from that host, the page sends the request `hello` with `{ nonce, handles, n }`:
   the nonce from its URL (below), the event types it handles, and the number of
   the newest hello it has seen from that host. It goes out at `DOMContentLoaded`
   or at the page's first query, whichever comes first, so a deferred script has
   registered its handlers before the host reads `handles`. **A page proves once
   per host.** A later hello from the same host is answered at once, even before
   the bind, with the event `hello.seen` `{ n }` on the link's port, and the page
   closes the port that hello carried; a later hello that arrives before the proof
   has gone out moves the link to its newer port instead. A host keeps at most 4
   candidate ports whose proof has not arrived, closing the oldest first; on a
   proof carrying `n` it closes every other candidate numbered `n` or lower, and
   it ignores a `hello.seen` that arrives off the link's port or names a hello it
   has not posted.
4. **Bind.** The host's one reply to the proof is the bind,
   `{ kind: "bind", token?, givens }`, sent after `getToken` settles (a host
   answers a proof within 10 seconds of receiving it, since `getToken` is bounded
   at 10 seconds): `token` (bare, with no `Bearer `) when the host has one, and
   `givens`, the host's held givens, which is `{}` when it holds none. A link
   binds once, and **a page binds only on `kind: "bind"`**: a reply of any other
   kind, with no `kind`, or that is not an object is ignored. **A host sends
   nothing on a port until the nonce checks out**, so a document that navigated
   into the frame, and never saw the nonce, gets nothing.

On the bind the page takes the token, posts the events it queued, tells the host
its handles if they changed since the proof, applies the host's givens through
the givens store, so they win over defaults the page set at startup (a
page with no `onGivensChange` listener keeps them in its seed, below), and releases its waiting queries.
A bind whose givens cannot be copied as JSON (a bigint, a cycle) still binds: the
token applies, the givens are dropped and logged with `console.error`, and the
queries are released.
`handles.changed` and `givens.changed` are snapshots, not events: they go only
on a bound link, and only when they differ from what that link was last told,
the baseline being the proof's handles and the bind's givens. `givens.changed`
is never sent for a store the page has not set.

**Only events queue.** What the page sends before its link binds
(`Publisher.emit`, `query.ran`, `version.unavailable`) is queued, up to 100, and
posted in order at the bind; at the cap `Publisher.emit` returns `false` and the
oldest are kept. Two waits bound the queue. The 5 second wait from the runtime's
start releases queries and, while no hello has arrived, also drops the queued
events, after which `emit` returns `false` until a hello arrives. Once a hello is
in, the link's own wait owns the queue: 15 seconds from the proof, which outlasts
the 10 a host may take. With no bind by then the page drops the queued events and
`emit` returns `false`. A late bind still binds, and the same host's next hello
is proved afresh. `Publisher.emit` returns `true` when the event was posted or
queued, and `false` when the bus is off, no host has said hello in time, the
link's wait has run out, the queue is full, or the payload cannot be cloned.

**Queries wait for the bind**, up to 5 seconds from the runtime's start, so the
host's token rides the first request, and its givens too when the page takes
`givens.set` by then. There is no wait on a page with no nonce, with the bus
off, or whose parent's origin is known and matches no `hostOrigins` pattern. If
no host binds, the query goes ahead without one.

**A reload keeps the givens.** A reloaded page starts with an empty givens
store. The host holds what the page last reported, plus its own `givens.set` sends still pending over it, in send order; until the page first reports on a link, the givens that link's bind carried stand in for its report, and sends merged before that bind are part of them. The host rebuilds this when the page reports, when it answers a `givens.set` successfully, and when the link starts taking `givens.set` (until then only the host's own sends change it); a `givens.set` that fails (an error, `unhandled`) or times out stays held until the next rebuild. A given the host removes returns to the page's default
after a reload. The host puts what it holds in every bind. A `givens.set` patch is an
object that holds only what JSON carries as it is: strings, finite numbers, booleans,
`null`, and dense arrays and plain objects of them. Anything else (`undefined`, a
`Date`, `Map`, class instance or any other object that is not a plain object or an
array, a sparse array, `NaN`, `Infinity`, a bigint, a function, a cycle, `givens`
itself an array or a scalar or missing, a payload that is not an object, or any value
with a `toJSON`, at any level of the patch) is refused before anything
is held: the `send` rejects
with a `TypeError` at once, and the next bind carries what was held before. A host's
`{ region: undefined }` is refused, where the page's own `setGivens` drops the key.
The patch is copied at the `send`, so a change made to it afterwards reaches neither
what is held nor the message posted. A report from a page that
does not handle `givens.set` yet is kept as that page's last report and becomes
held when its handles first list it; a page that never handles it never changes
what the host holds, since what it reports is only its startup defaults. Held
carries to the next document. `Publisher.embed` and `createDataAppBridge` both do
this.

**The page keeps what it is given until it can apply it.** A page with no
`onGivensChange` listener keeps every
givens patch it receives, the bind's and each `givens.set` (still answered
`unhandled`), in one seed, merged in arrival order, with a `null` kept as a
removal. The seed is never dropped while the document lives. It applies when the
page first takes `givens.set`: through the listeners first, then a
`givens.changed` if the store differs from what the host was told, then
`handles.changed`. **A listener registered while a seed is held can run before
`onGivensChange` returns**, when applying the seed changes the store. So a
listener must not rely on the unsubscribe function that call returns. The page's own `setGivens` applies when
made; made before registration, it loses to the seed on the seed's keys.

**The nonce.** The host puts a random `#publisher-nonce=<n>` in the iframe's
URL fragment (a fragment, so it never reaches a log or a `Referer`; `embed` does it
for you; with `createDataAppBridge` you load the frame from
`withDataAppNonce(src, nonce)`). The page reads it once at load, removes it
from its own URL with `history.replaceState` (any other fragment content, such as a hash router's route, is left exactly as it was), keeps it in memory and in
that history entry's state, and sends it in each proof. A reload of the entry keeps its state, so a
page that reloads itself, or the browser's "Reload frame", proves itself again; a document that navigates
into the frame starts a new entry and never sees it. A page that moves to another entry with
`history.pushState` keeps the nonce only if it passes `history.state` through, as
the kit and the examples do; a hash change starts an entry with no state, and
comes back from a reload without the nonce, so its bus stays off. So does a page
that replaces its history entry's state (`history.replaceState(null, …)`): that
drops the nonce for the next reload, so pass `history.state` through instead. A
router that owns `history.state` (React Router, for one) cannot, and loses the
bus when the frame reloads. The runtime's own live reload puts the nonce
back in the URL first, so it keeps the bus either way. To
reload a frame from the host, embed it again: setting the same `src` again changes only the fragment, which
the browser treats as a scroll, not a reload. **The host never sends the nonce**, and once the proof
checks out the port is the capability: only the document that took the port can
read it, so a token or a reply goes nowhere if that document has navigated away.

**Names.** Everything outside `app.*` belongs to Publisher, and a host and its
pages agree on their own types under `app.*` (there is no vendor prefix). A local
call that names anything else throws a `TypeError`:

| Call | Takes |
|---|---|
| `Publisher.on` | `app.*` |
| `Publisher.emit` | `app.*` |
| host `on` | `app.*`, `query.ran`, `givens.changed`, `version.unavailable`, `handles.changed` |
| host `send` | `app.*`, `givens.set` |

`Publisher.on("givens.set", fn)` throws a `TypeError` that points at `onGivensChange`.

**Events and requests.**

| Type | Direction | Payload | Notes |
|---|---|---|---|
| `offer` | page → host | none | Window message; the page's offer of a handshake |
| `hello` | host → page | `{ host, n }` | Window message carrying one port |
| `hello` | page → host | `{ nonce, handles, n }` | Request on the link's port, the proof |
| `hello` (reply, the bind) | host → page | `{ kind: "bind", token?, givens }` | The one reply to the proof; `token` is bare, with no `Bearer `, and `givens` is `{}` when the host holds none |
| `hello.seen` | page → host | `{ n }` | Event on the link's port, to a later hello from the linked host; `n` is the newest hello the page has seen |
| `handles.changed` | page → host | `{ handles }` | The set of types the page handles changed (once per task however many change) |
| `givens.set` | host → page | `{ givens: { name: value } }` | Merges into the givens store and notifies `onGivensChange` listeners; a `null` value removes that key. The host's `send` refuses givens that are not a plain JSON object (a value that is `undefined`, a `Date`, `NaN`, a bigint, a function or a cycle, among others, `givens` itself an array, a scalar or missing, or a `toJSON` at any level of the patch) with a `TypeError`, and copies the patch at the call. Reply `{ applied: true, givens }` (the whole store), posted after the `givens.changed` the patch caused. Until the page has called `onGivensChange` it is answered `unhandled`, kept, and applied when the page first takes `givens.set` |
| `givens.changed` | page → host | `{ givens }` | The whole store, once the page has set it, when it differs from what the link was last told (the bind's givens are the baseline); never for a store the page has not set |
| `query.ran` | page → host | `{ environment, package, modelPath, sourceName?, queryName?, query?, givens, versionId, rowCount, elapsedMs }` | After a successful query that runs while a host is linked. `query` is the first 2000 characters of the Malloy text; `rowCount` is `null` when the result shape is unknown; `versionId` is `null` when unpinned |
| `version.unavailable` | page → host | `{ versionId, reason }` | Once, when a query at the page's own version answers `VERSION_NOT_FOUND` or `VERSION_ARCHIVED`; sent again if the queued one was dropped before a host heard it. The query still rejects as usual |
| `auth.token.request` | page → host | none | Request, posted only on a bound link: a query got `401`. A host with `getToken` replies `{ token }`; one without replies `unhandled`, which fails the query at once. The runtime waits up to 10 seconds |
| `app.*` | either | yours | Custom types a host and its pages agree on |

**`query.ran` sends the text of every query the page runs, and the givens they
ran with, to the host.** That is the point (a host can show or log what the
viewer is looking at), and it is why the host must be one the deployment trusts:
a host that `frameAncestors` allows receives them with no further check or
per-query consent, and `hostOrigins` is the list of who that is.

**Capabilities are the handlers a page registers.** The proof's `handles` and
each `handles.changed` list the types the page has a handler for, so a host, or
an agent acting through it, offers only what the page will act on. A page adds
one with `Publisher.on(type, fn)`: `fn(payload, meta)` may return a value (or a
promise), which becomes the reply to a request. A page takes
`givens.set` exactly when it has called `Publisher.onGivensChange`: the runtime
merges each `givens.set` into the givens store and advertises the command only
then, so a host is never offered a filter command the page would ignore.
`Publisher.on("givens.set", fn)` throws a `TypeError` that points at
`onGivensChange`; a listener runs inside `setGivens`, so it can still normalise or
drop keys. A listener of
`onGivensChange` that throws is logged with `console.error`, and the others still
run. This is how a host drives a page's filters:

```js
// in the page: apply filters, whether the viewer clicked or the host asked
Publisher.onGivensChange((givens) => refresh(givens));
filterSelect.onchange = () => Publisher.setGivens({ region: filterSelect.value });

// in the host
const app = Publisher.embed("#dashboard", { src, getToken });
await app.send("givens.set", { givens: { region: "EMEA" } });
app.on("query.ran", (ran) => console.log(ran.modelPath, ran.rowCount, ran.elapsedMs));
```

`setGivens({ region: null })` removes the key `region` from the store (a `null` value
is how a filter is cleared); the store is a JSON copy, so an `undefined` value is
dropped and removes nothing.

`embed`'s `on(type, fn)` handles the page's events and requests and returns an
unsubscribe; `send(type, payload)` resolves with the reply's payload and rejects
with an `Error` (carrying `.code`) for an error reply or a timeout, and rejects
if the payload cannot be cloned; a `givens.set` whose givens are not a plain JSON
object (strings, finite numbers, booleans, `null`, and dense arrays and plain objects
of them: not `undefined`, a `Date`, `Map` or class instance, a sparse array, `NaN`, a
bigint, a function, a cycle, an array or scalar in place of the object, no `givens`
at all, or a `toJSON` at any level of the patch) rejects
with a `TypeError` at once; the patch is copied at the call. A `send` waits until the page's link has seen the
host's newest hello, so a send made after the iframe's load goes to the document
that load made: queued sends flush once the link has seen that hello, at the proof
when the proof names it, ahead of the bind, and otherwise at the page's
`hello.seen` for it, which may follow the bind; a send with no reply 5 seconds
after it was made rejects.

**React hosts.** `createDataAppBridge` in `@malloy-publisher/sdk` is the same
host side for an `<iframe>` you render yourself:
`createDataAppBridge(iframe, { src, getToken, nonce? })` (`src` is a string or a `URL`;
`origin` may replace it; a blank one is refused, and so is a blank or non-string `nonce`) returns `{ nonce, send, on, ready, handles(),
destroy() }`. The page proves the nonce that is in the URL it loaded, so make the
nonce first (`createDataAppNonce()`), build the iframe's `src` with
`withDataAppNonce(src, nonce)`, and pass the same `nonce` to the bridge; see
[embedded-data-apps.md](embedded-data-apps.md#hosting-an-html-data-app-from-react)
for the effect. A bridge says hello when it is created, which covers an iframe
that has already loaded, and again on each offer and `load`;
`Publisher.embed` makes its own iframe, so it says hello on load and on the page's
offer. Use one bridge per iframe at a time: destroy the old one first, and pass
the same `nonce` on a remount. `getToken` is called again each time a token is
needed, so a React host reads it through a ref. The SDK also exports the types of
the envelope, of each event payload above and of each reply (`PublisherEnvelope`,
`PublisherPayloads`, `PublisherReplyPayloads`, `PublisherQueryRan`). It and `Publisher.embed` implement one
protocol and are tested against one shared fixture of messages.

**Resize and color scheme are separate.** The size message (`{ type:
"publisher:resize", height }`) and the `publisher:color-scheme*` messages are plain
window messages, not envelopes, and work with or without the bus, including when
`hostOrigins` is empty. Once a host has said `hello`, the page posts its resize to
that host's origin rather than to `*`.

## Live reload

When the server runs with `--watch-env <env>` (or `PUBLISHER_WATCH_ENVIRONMENTS=<env>`),
Publisher mounts that environment's local-directory packages in place and watches
them. Editing a `.malloy` file recompiles the package and refreshes every open page;
editing a file under `public/` refreshes only the open pages that loaded it, so a page
keeps its filters when some other file in `public/` changes. The runtime subscribes to a
server-sent-events stream and reloads the page when a change concerns it; this is automatic for any
page that loads `publisher.js` from inside its package at the in-app URL
(`/environments/<env>/packages/<pkg>/...`). A page served at `/apps/<env>/<pkg>/...`
infers the same context but never subscribes: that URL is for embedding on
someone else's site, where a reload on publish would discard the visitor's state.
A page served at a versioned URL (`…/versions/<v>/public/…`, or whose context
names a `versionId`) never subscribes either: a published version does not
change, so there is nothing to reload.

The stream is `GET /api/v0/environments/<env>/packages/<pkg>/events`. It emits a
`hello` event on connection, a `mode` event reporting whether watch mode is on, a
`changed` event on each package change, whose data names the changed file by its path in
the package (`{"paths":["public/app.js"]}`), and a periodic heartbeat. The `hello` and
`changed` events carry an SSE event id: the number of changes the package has sent since the
server started. Without `--watch-env`, the stream
connects and reports `mode: disabled`, and no reloads fire, which is the expected
production posture.

A hidden page (a background tab, or a frame inside one) closes its stream and opens a new one when it is shown again, because a browser allows only six connections to one server across all its tabs. When it comes back, it compares the count on the new `hello` with the last one it saw. If the count moved, something was saved while it was hidden, and it reloads. It cannot tell which files changed, so any change in the package reloads it then, even a file in `public/` it never loaded. A server restart starts the count again, so a page open across one reloads once when it reconnects.

The runtime works out which package files a page loaded from the browser's list of the requests
the page made. Chrome keeps only 250 entries in that list by default, so after many queries, a
package file the page fetched later may not reload the page when it changes; its `<script>` and
`<link>` files always do. The list also leaves out what a frame inside the page loaded.

One consequence for headless verification: because the runtime holds that stream open, a served
page never reaches network idle, so a Playwright or Puppeteer check that waits for `networkidle`
hangs. Wait on `load` plus a content selector instead. This holds with watch mode off too, since
the stream still connects to hear `mode: disabled`.

## Full-screen apps in the data app viewer

When you open a data app from inside the Publisher Console (the package's Data
Apps list), it is shown in an iframe wrapped in light chrome (a title and an
"open standalone" link). By default that iframe is sized to the page's content
height: the page's runtime measures how tall its content actually is and the
viewer matches it, so an ordinary dashboard never gets a nested scrollbar.

A full-screen app, such as a slide deck that sizes itself to `100vh`, has no
content height to measure, so the default sizing would clip it. Declare that the
page should fill the viewer instead with a single meta tag in the `<head>`:

```html
<meta name="publisher:fit" content="viewport" />
```

The viewer then makes the iframe fill the available height, so the page's own
`100vh` resolves against the real viewport and looks the same as it does opened
standalone. Because the viewer reads this tag from the page's markup, it works
even for a page that does not load `publisher.js`. The tag must sit near the top
of `<head>` (within the first 4KB, the same window the title is read from). Apps
without it keep content-height sizing, so marking one app full-screen does not
affect any other page, and opening a page directly at
`/environments/<env>/packages/<pkg>/<file>` is unaffected either way.

## Listing a package's data apps

`GET /api/v0/environments/<env>/packages/<pkg>/data-apps` returns the package's
HTML data apps, which the Publisher Console uses to show what a package offers.
Each entry is:

```json
{
  "resource": "/environments/examples/packages/html-data-app/index.html",
  "packageName": "html-data-app",
  "path": "index.html",
  "title": "SaaS Subscriptions"
}
```

`resource` is the root-relative URL to open the page (note it is not under
`/api/v0`), `path` is the file's path within `public/`, and `title` is taken from
the page's `<title>` tag, falling back to `path`. An entry also carries
`fit: "viewport"` when the page opts into filling the viewer with
`<meta name="publisher:fit" content="viewport">` (see
[Full-screen apps in the data app viewer](#full-screen-apps-in-the-data-app-viewer)), and
omits the field otherwise. `resource` is `…/versions/<version>/public/<file>` for a package with versions, and the short form for one without (see [URLs and versions](#urls-and-versions)). The listing covers `.html` and `.htm` files up to
three directories deep and is empty for a package with no `public/` directory.

## The package manifest

`publisher.json` sits at the package root and is not web-served. No field in it is
data-app-specific (a package becomes a data app by having a `public/` directory);
the manifest field reference is [packages.md](packages.md).

```json
{
  "name": "html-data-app",
  "version": "0.0.1",
  "description": "SaaS subscriptions dashboard built as an in-package HTML data app."
}
```

## Security model

- Only `public/` is served. Requests are confined to that directory: path
  traversal (`..`) and names that resolve outside the package are rejected, and a
  symlink under `public/` that points outside it returns 403. Models, data, and
  `publisher.json` are never reachable over the web.
- Every document carries `Content-Security-Policy: frame-ancestors 'self'` by
  default, so a page is framable only from its own origin. To embed one
  elsewhere, set `PUBLISHER_FRAME_ANCESTORS` to the embedding origins (for
  example `https://app.example.com`, space-separated for several). The value is
  a CSP source list, and `*` restores framing from anywhere. The policy covers
  the Console as well as `public/` files, so setting the variable is the whole
  configuration rather than part of it. All responses carry
  `X-Content-Type-Options: nosniff`.
- The query API applies the model's governance (filters, `private:` fields,
  authorize annotations). The static, data-apps, and events routes do not add
  their own auth, so do not place anything sensitive under `public/`.
- **The host bus is fail-closed and bound to one origin.** It is off unless
  `frameAncestors` names a usable origin. A page takes a `hello` only from
  `window.parent` at an allowed origin, carrying a port (the first, if it is
  sent several), and posts the handshake only to such an origin, never `*`. The host accepts a proof only from
  a port it transferred to the iframe it made, at the page's origin, carrying the
  page's nonce, which the host itself never sends. The check is on origin, not on
  who is trusted: anything on an allowed origin that can frame the page can drive
  its filters, and **it receives the text and givens of every query the page
  runs** in `query.ran`, so list only origins you would give the viewer's data to.
- **A token on the bus is still visible to the page's scripts.** Moving it out
  of the URL keeps it from history, `Referer` and logs, but the runtime holds it
  in JavaScript and every script the page loads can read it. The host never
  pushes a token, so a page holds the one from its bind reply or its last
  `auth.token.request`; keep tokens short-lived and scoped to the embed, and load
  only first-party code.
- **Every host post names an exact origin.** The host never posts to `*`, so the
  bus does not work with a frame whose origin is opaque (sandboxed without
  `allow-same-origin`): its origin cannot be named, and a stock Publisher rejects
  its requests anyway (CORS refuses `Origin: null`). The embed's sandbox is
  `allow-scripts allow-same-origin allow-forms allow-downloads allow-popups`. Containing a page's own
  JavaScript from the rest of its origin is the per-package-origin design in
  [security-posture.md](security-posture.md#known-gaps), not an option of the bus.
- **A navigated document gets nothing.** The host sends nothing on a port until
  the nonce checks out, and only the document that took the port can read it, so a
  document that navigates into the frame after the page loaded has no port to
  read, however soon it arrives and wherever it is served from. It cannot prove
  the nonce either: the host never sends it. A token or reply posted to a port whose document is gone goes
  nowhere. Per-package origins would still keep such a document from reading the
  page's cookies and storage, which the bus does not address.
- **`x-publisher-page-context` is a trust boundary.** With
  `trustPageContextHeader` on, the header decides a page's names and API base. It
  cannot change the embedding hosts, which come from `frameAncestors`. Turn it on
  only behind a gateway that strips it from client requests.

## Reference

Endpoints used by an HTML data app:

| Method and path | Purpose |
|---|---|
| `GET /environments/<env>/packages/<pkg>/<file>` | Serve a file from `public/`, from `latest`; `?versionId=<a version of the package>` on an HTML page redirects (`302`) to the next row |
| `GET /environments/<env>/packages/<pkg>/versions/<version>/public/<file>` | Serve a file from one version's `public/` (`latest` serves the resolved version, with no redirect) |
| `GET /sdk/publisher.js` | The page runtime |
| `POST /api/v0/environments/<env>/packages/<pkg>/models/<model>/query` | Run a query (used by `Publisher.query`) |
| `GET /api/v0/environments/<env>/packages/<pkg>/data-apps` | List the package's data apps |
| `GET /api/v0/environments/<env>/packages/<pkg>/events` | Live-reload stream |

See also:

- `examples/html-data-app/` for a complete worked package (filters, charts, KPIs,
  and an embed demo).
- [Givens (runtime parameters)](./givens.md) for declaring model parameters.
- [The React SDK](./embedded-data-apps.md) — advanced/internal, if you specifically need React components.
