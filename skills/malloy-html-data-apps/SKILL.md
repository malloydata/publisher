---
name: malloy-html-data-apps
description: "Build or modify an in-package HTML data app for a Malloy Publisher package (a public/ directory the package serves): design it, write its Publisher.query code, embed it. Hand-authored, no build step."
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# In-Package HTML Data Apps

> A package becomes a web app by adding a `public/` directory. Publisher serves those files and gives the page `Publisher.query(...)` to run Malloy against the package's models. No build step, no npm, no framework.

## When this is the right tool

| The user wants | Use |
|---|---|
| A dashboard, a notebook, a report or a data story | a Malloy report (`<slug>.malloy` at the package root, `layout="grid"` for a dashboard, `layout="linear"` for a story; the `malloy-reports` skill) |
| An app or a page of its own: several pages a reader moves between, a page for each thing they open, its own design, HTML and JavaScript with no toolchain | this skill (an HTML data app) |
| A React app with managed components | the Publisher React SDK (out of scope here) |
| Point-and-click exploration, no code | the Publisher Explorer |

**A dashboard and a data app are different things in Publisher.** A dashboard is a report: Malloy and layout tags,
no code, filters drawn from givens. A data app is a page you write in `public/`. When the user asks for a
dashboard, build a report. Build a data app when they ask for an app or a page, or when what they want is beyond a
report: pages that link to a page per entity, a chart form the renderer does not have, a design of its own. When you
build a data app for a request that said "dashboard", say in one line that it is a data app and why.
`docs/choosing-a-surface.md` has the full comparison.

## Package anatomy

```
my-package/
  publisher.json        # name, version, description
  subscriptions.malloy  # the model(s), stays private
  subscriptions.parquet # data, stays private
  public/               # ONLY this directory is web-served
    index.html
    app.js
    vendor/             # chart library, vendored rather than loaded from a CDN
      chart.umd.js
```

Only `public/` is reachable over the web, at `/environments/<env>/packages/<pkg>/<file>`. Models, data, and `publisher.json` are private and reached only through the query API, which still applies the model's filters, `private:` fields, and authorize rules. There is no flag to set: a `public/` directory is what makes a package an app.

## Build sequence

The agent orchestrates these. Each query and chart step hands off to a focused skill.

1. DESIGN IT FIRST. Read `reference/data-app-design.md`, then `reference/design.md`: who opens it, the subject that leads, the archetype, the entities a reader opens one at a time, the pages and the paths between them. Skipping this is what produces an app that enumerates the model - a KPI row and a chart grid, whatever the domain - instead of one that answers a question. Decide, do not stop to ask: write the plan at the top of `app.js` and in your hand-over, where the user can correct it in one reply. Mark each guess in it "(assumed)" ("last full month vs the same month last year (assumed)"), so they can see what to correct.
2. READ THE MODEL. Get the model's real source and view names, through your environment's context tool if it has one, or by opening the `.malloy` file directly. Never guess field or view names.
3. SCAFFOLD the package from this skill's `assets/data-app/`: the data app kit (blocks for the subject, ranked lists, shares, lines over time, tables, grids, watchlists and entity pages, drawn to one design) and a worked example app. `reference/app-frame.md` says what to copy and how to write the config and pages. Set the app's own title first (the config's `title` in `app.js` and the `<title>` in `index.html`; both read "Your app’s name" until you do). Every card that shows data is a kit block (`block()` or one built on it), never a card drawn from `query()` by hand: a block's info mark shows each of its queries' Malloy and the SQL it ran, and a card that skips it leaves a reader no way to check the number. Only when `assets/` is not on disk because the skill reached you only as text, use the minimal scaffold below, to the same design.
4. WRITE THE QUERIES. Read `reference/runtime.md`. Validate each before pasting it into the page, using whatever query tool your environment provides or a running Publisher (see `reference/runtime.md`). Malloy syntax questions go to `skill:malloy-queries`.
5. CHOOSE CHARTS with `skill:malloy-charts` when rendering through `<malloy-render>`; otherwise it is your own chart library drawing the returned rows. Vendor any chart library into `public/` and load it locally, not from a CDN. Two reasons: embedded author JavaScript runs with the viewing user's data authority, and a blocked CDN (agent sandboxes and many corporate networks block them) is easy to miss, because the script never runs and the charts come up empty. The `storefront` example ships its chart library in `public/vendor/` and loads it from `public/index.html` as `./vendor/chart.umd.js`. Copy its vendoring, not its loading (it uses a plain `<script>`, which the next sentences rule out), and resolve the path against the page's own directory: a page in a subdirectory (`public/reports/index.html`) needs `../vendor/chart.umd.js`. A wrong relative path 404s and leaves the charts blank, which is the failure you are trying to avoid. Load it off the critical path (`<link rel="preload">`, then injected on the first chart), not as a plain `<script>` ahead of the app: it is usually most of the page's weight and would hold every query until it has parsed (`reference/performance.md`). With the kit from step 3, the chart library is d3 inside the kit, which it loads beside its first queries; the kit's blocks draw the common forms and `charts.js` the rest (`reference/charts.md`, maps in `reference/maps.md`).
6. EMBED (optional). Read `reference/embedding.md`.
7. PREVIEW with the local authoring loop (below).
8. VERIFY before you call it done (see "What 'done' means" below). This step is not optional.

The scaffold in step 3 only proves the wiring. It is the start, not the deliverable. What you ship is a production app that meets the recipe below.

## What "done" means (production recipe)

A data app you can defend has all of these. Build to this list, not to the scaffold.

- **Real names, never guessed.** Every source, view, and field name comes from the model you read in step 2. A name you derived or assumed is a bug waiting to surface as an empty tile.
- **A real name is not the same as a correct measure.** Using the model's declared measures is right by default, but a wrong one fails far more quietly than a wrong name: an empty tile is obvious, a plausible wrong number is not. Before a measure reaches a headline, confirm it against the raw column values (`reference/design.md` step 2 of the inventory). The case that bites is a predicate like `!= null` over a column whose "absent" value is a sentinel string - measured on a real build, that reported 95.6% of police cases cleared where the true figure was 16.6%, and every check in this skill still passed.
- **DOM-only - never `innerHTML` with interpolated values.** Build every element with `createElement` + `textContent`; do not assign `innerHTML` (or `insertAdjacentHTML`, `document.write`) with any string that contains a model value. Query results render any markup they contain - an XSS vector, and blocked outright under a Trusted-Types CSP. This is a hard build rule, not a lint suggestion: an app that interpolates a model value into `innerHTML` is not done.
- **Modular, not one inline blob.** Split the page into modules per `reference/runtime.md` (pure formatting helpers, a chart layer, your tile/query definitions as data, a thin entry point). One source of truth for each tile's model/source/view, no parallel maps that drift.
- **Every tile handles loading, empty, and error on its own.** One failing query must not blank the page. (`reference/runtime.md`.)
- **Defensible numbers.** Missing ≠ zero (omit the point, don't plot a fake 0); show the latest non-null value for "current"; guard division with `nullif`; convert units explicitly. (`reference/runtime.md`.)
- **Visible assumptions.** When you assume something (two sources joined by month, an in-month proxy that differs from a certified definition) or a metric is incomplete, say so *in the app*: a caption, a footnote, a placeholder card with the reason. The non-technical user cannot see your reasoning; bury a caveat and you have misled them. Don't silently drop a metric you couldn't model. Show a placeholder that names what's missing and why.
- **Several pages, with paths between them.** Never one long page. A first page that answers the first question, a page per area the reader works in, and a page per entity, reached by clicking it anywhere it appears, at least two levels deep for the main entity (`reference/data-app-design.md`).
- **Every chart does something when clicked, and every section explains itself.** A click opens an entity's page, filters the app, or zooms the period; "How it's made" says what the section shows, what it covers, what each number means and the query. The kit's blocks do both; a block of your own must too.
- **Built to the design brief, not to the model's shape.** The app matches the archetype, forms, and depth plan from step 1 (`reference/design.md`), carries a real token contract (surfaces, text ramp, semantic colors, a categorical chart palette) that the chart code reads at runtime rather than hardcoding, and puts visible weight on the two or three numbers that lead. A uniform grid of same-size cards, or a tile per view, means the brief was skipped.
- **No sentence is typed.** A finding, a verdict, a count or a superlative on the page comes from the rows, and a claim the rows do not support is left out. No number goes in a static caption, sub-line or legend, where the next refresh would leave it wrong. Each finding is also a sentence, for readers who cannot see the chart. A change is coloured by what it means to the reader (a falling price is good for a buyer), not by its direction.
- **Colours from the kit.** The kit's paper, ink, accent and good and bad colours are checked for contrast in both modes. Choose the accent from the subject; never put a hex in a chart. A colour an app adds (a party's colour) must hold 4.5:1 as text and 3:1 as a mark, in light and dark.
- **Vendored libraries.** Chart and helper libraries live in `public/`, loaded locally (step 5). When a package workflow builds apps, every file it copies into one (a vendored library for `public/vendor/`, its own components, a template) lives in its skill's `assets/` and is copied from there, never pasted into the skill's Markdown (`skill:malloy-define-workflow`).
- **Light, and nothing waits on the chart library.** Pages that draw charts preload the library and load it on first use; a page that draws none never loads it. The kit loads d3 once, beside its first queries, on every page. Trim a library of your own to the series types the app draws once it is big enough to matter (not the kit, which is copied whole so a fix can be copied over it), and verify a trimmed build by reading pixels, because a missing type draws an empty box without an error. One query text per resource, so any cache or prefetch actually hits. (`reference/performance.md`, which also has two opt-in recipes, answering from the last visit and starting a drawer's queries on intent, each with the conditions it needs.)
- **Holds still while it loads.** Script-filled blocks reserve their final size in the HTML, skeletons are sized from what is coming, settled tile heights are remembered for the next visit (the kit reserves each block's drawn height instead), and a tile re-running for a new filter keeps its last answer dimmed instead of collapsing. Target: layout shift under 0.1 on a first visit and 0 on a repeat, embedded as well as standalone. (`reference/performance.md`.)
- **Works embedded.** Inside an auto-sized frame there is no viewport: the frame never scrolls, nothing extends past the content, and anything that floats (a drawer, a tray) is placed over the slice of the page the reader can see, keeps its scroll to itself, and returns the reader exactly where they were. A drawer built the standalone way opens at the top of the document and drags the host page up to meet it. (`reference/embedding.md`, `reference/overlays.md`.) The kit avoids the problem: each page and entity is a page at its own address, with nothing that floats but its menus.
- **Lazy-load below the fold, once the page has more than about eight query-backed tiles.** ("Many" is not decidable; that is the threshold.) Tiles sitting below the fold is *why* the technique works, not a second trigger for it - almost every real data app scrolls, so reading it as one makes the rule "always" and contradicts the count. Under that threshold, firing every tile at once is cheaper than the machinery. Don't fire every tile's query on load. The kit's blocks already do this. `reference/lazy-load.md` is the recipe: `IntersectionObserver` (rootMargin ~240px) + a small concurrency cap + reserve each tile's height so lazy tiles don't reflow. Includes the verification trap - on a short/tall-default viewport all tiles intersect at once and you get a false "everything deferred" pass, so test on a deliberately small viewport.

### Verify before you call it done

You are building for someone who cannot tell a correct dashboard from a broken one. Verification is your job, not theirs.

- **Validate every query against the model before wiring it in** (step 4): confirm it compiles and that the column names match what your render code reads.
- **Load the finished page and confirm every tile shows real numbers**: not stuck on "Loading…", not an error, not an empty state you didn't intend. In a headless browser, wait on `load` plus a content selector, not network idle (`publisher.js` holds an SSE stream open; see `reference/runtime.md`). Don't hand-roll this each time - `reference/verification-harness.md` is a copy-adaptable recipe: a mock `sdk/publisher.js` returning canned rows keyed by `(model, query)`, a `python3 -m http.server` webroot, and Playwright assertions (KPIs non-null, no `.is-error`, no stuck `.kit-skeleton`, a chart/table present). It also documents the false-"stuck skeleton" trap (assert after the mock's async delay, never on `networkidle`).
- **Check it embedded, for stability, and through its drawers.** Load each page inside the Publisher console (`/<env>/<package>/data-apps/<path>`) as well as on its own, measure layout shift on a first and a repeat visit, confirm the app never scrolls inside its frame, and open a drawer from well down the page after scrolling the host with real wheel events: the page behind must not move, the drawer must span exactly the visible area, and its scroll must stay in it. `reference/verification-harness.md` section 4 has the checks. A tile check alone passed on a build where every one of these was broken.
- **When the package materializes anything, replay the app's own queries before publishing.** List every query the app sends: each `Publisher.query(model, query)` call and each query text in its tile definitions, with the filter values a reader picks most and the givens a real reader's request carries (a gated source answers differently without them). Run each with `execute_query` on the local Publisher in simulation (`skill:malloy-materialization`, "Validate before publish") and write down its path report, one line per query: the table that would answer it (`path.servedBy`, with its `mode`), or for a live answer why its table was skipped (`path.firstSkip`, with its `reason`). A query the author expects a table to answer that comes back live is a finding to fix before publishing, unless its reason is one that is live by design: `ROW_LEVEL_GATE` or `UNREACHABLE`, or `SERVED_COPY` where the package's `served-copy-not-served` warning gives `inherited_gate`. Never weaken an `#(access_filter)`, an `#(authorize)` or a given to make a query serve from a table; report it instead. Simulation answers every query from live rows, so it tells you which table would answer, never how fast: a table's read time can only be measured after a real build. Each replayed query is a live query against the very sources the package materializes because they are expensive, so run each once, at the filter values that matter, not in a loop.
- **Unit-test any non-trivial pure logic** (a month-join, a de-cumulation, a unit conversion). Keep that logic in DOM-free helpers so `node --test` can cover it, and run it.

## Minimal scaffold

`publisher.json` at the package root:

```json
{ "name": "my-package", "version": "0.0.1", "description": "..." }
```

`public/index.html` is a NEW file you create (make the `public/` directory if it does not exist). Load the runtime root-relative, then query. The examples below assume a `subscriptions.malloy` model with a `subscriptions` source; the names are illustrative, so swap in your own model and a view it defines.

Start with the smallest page that proves the wiring, dumping the rows:

```html
<!doctype html>
<title>My dashboard</title>
<pre id="out"></pre>
<script src="/sdk/publisher.js"></script>
<script>
  Publisher.query("subscriptions.malloy", "run: subscriptions -> plan_mix").then((rows) => {
    document.getElementById("out").textContent = JSON.stringify(rows, null, 2);
  });
</script>
```

Then render the rows. This page builds a table from whatever columns the view returns, so it does not depend on the exact field names:

```html
<!doctype html>
<title>Account mix by plan</title>
<table id="t"><thead></thead><tbody></tbody></table>
<script src="/sdk/publisher.js"></script>
<script>
  Publisher.query("subscriptions.malloy", "run: subscriptions -> plan_mix").then((rows) => {
    const t = document.getElementById("t");
    if (!rows.length) { t.textContent = "No rows."; return; }
    const cols = Object.keys(rows[0]);
    const headRow = t.tHead.insertRow();
    for (const c of cols) {
      const th = document.createElement("th");
      th.textContent = c;
      headRow.appendChild(th);
    }
    for (const r of rows) {
      const tr = t.tBodies[0].insertRow();
      for (const c of cols) tr.insertCell().textContent = r[c];
    }
  });
</script>
```

Build row content with `textContent`, not `innerHTML` with model values: an `innerHTML` table renders any markup a value contains. This is the HTML-output side of the don't-trust-interpolated-values rule that `reference/runtime.md` applies to Malloy query strings.

Two invariants break a page most often:

- **The file must live under `public/`.** Publisher serves only `public/`, so a page written anywhere else (for example `/tmp`) is never reachable at `/environments/<env>/packages/<pkg>/<file>`.
- **The script src must be the root-relative `/sdk/publisher.js`**, not a relative path.

A third gotcha: the first argument to `Publisher.query` is the model FILE path (`"subscriptions.malloy"`), not the source name.

## Authoring loop and publishing

Authoring happens locally, then you publish. These are two stages.

### Author locally (with live reload)

Run a local Publisher from the directory that holds your `publisher.config.json` and package folder(s):

```sh
npx @malloy-publisher/server --root . --port 4000 --watch-env <env>
```

**`--watch-env` is not optional if you are adding `public/` to a package that is already loaded.** Without it the server publishes each package at load time as an immutable version under `publisher_data/<env>/<pkg>/<version>/` and serves static files from that version, so a `public/` directory you create afterwards is never seen: every file in it 404s while the rest of the app serves normally. This is the most expensive mistake in this skill, because it looks like your page is broken rather than like the server is stale.

If you did not start the server (someone handed you a running one), **probe before you build**: write a throwaway file into the package's `public/`, request it, and see whether you get 200 or 404. If it 404s, either restart with `--watch-env <env>`, or ship your files as a new version: bump the `version` in `publisher.json` and publish the package again. Never write into `publisher_data/`, which holds the published versions.

`--watch-env <env>` (or `PUBLISHER_WATCH_ENVIRONMENTS=<env>`) serves that environment's local-dir packages from their source directories, where they are (not a copy), and watches them: editing a `.malloy` recompiles the package, and editing a `public/` file live-reloads each open page that loaded it over an SSE stream. Nothing to wire in the page. The app is served at `http://localhost:4000/environments/<env>/packages/<pkg>/index.html`.

`publisher.config.json` (at `--root`) declares the environment, its packages, and its connections:

```json
{
  "frozenConfig": false,
  "environments": [
    {
      "name": "<env>",
      "packages": [{ "name": "<pkg>", "location": "./<pkg>" }],
      "connections": []
    }
  ]
}
```

A local package uses a filesystem `location` (`"./<pkg>"`, relative to the directory holding `publisher.config.json`); a remote one uses a GitHub `tree` URL. If one model in the package fails to compile, the **whole package** fails to load, so a stray notebook/model error blanks every tile. (Common one: a report that imports `x.malloy` more than once compiles as one batch, so the repeated import errors `Cannot redefine 'x'`. Import once, at the top.)

### Publishing

Publishing an app is publishing its package: get the package into publishable shape and hand it to your host's publishing workflow. A deployed package serves its `public/` app the same way a local one does, at `/environments/<env>/packages/<pkg>/<file>`. A deployed environment has no `--watch-env` live reload, so the loop there is author, publish, then view.
