<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Development

> What this is: how to build, run, and hack on Publisher from a clone. For deploying a built server
> (Docker, config, tuning), see [deployment.md](deployment.md) and [configuration.md](configuration.md).

## Prerequisites

| Tool | Version | Required for |
| --- | --- | --- |
| [Bun](https://bun.sh/) | ≥ 1.4.4 | Primary runtime + package manager |
| [Node.js](https://nodejs.org/) | ≥ 20 | DuckDB postinstall scripts and the `npx @malloy-publisher/server` bin shebang |
| [Python](https://www.python.org/) | ≥ 3.12 | Only to run the skills' Python tests (`bun run test:skills-python`) |
| Java | ≥ 21 (Corretto recommended) | Only if you regenerate API clients via `bun run generate-api-types` |

The repo ships a `.tool-versions` file compatible with [mise](https://mise.jdx.dev/) and
[asdf](https://asdf-vm.com/), so `mise install` (or `asdf install`) provisions all four versions at
once.

Sample packages are read from [`publisher.config.json`](../packages/server/publisher.config.json), so
no submodule checkout is needed. From a clone, that config points at the local [`examples/`](../examples)
directories, which are DuckDB-backed (`storefront`, `governed-analytics`, `html-data-app`) and need no
cloud credentials. Nothing is fetched on first boot. (The published `npx` build has no repo to read, so
its bundled default fetches the same packages from GitHub instead.) To enable the BigQuery-required
samples, see [configuration.md](configuration.md#bring-your-own-config).

> **Editing the examples locally.** Because the config points at `examples/`, the server already serves
> your working copy, not the committed versions on `main`. To have edits hot-reload, start in watch mode:
>
> ```bash
> bun run build && bun run start -- --watch-env examples
> ```
>
> (or set `PUBLISHER_WATCH_ENVIRONMENTS=examples`). Watch mode mounts the packages in place as symlinks, which happens
> when the environment is first loaded: on a fresh server root, or on any boot with `--init`. If you
> already started the env without `--watch-env`, its packages were copied into `publisher_data/` and
> edits to `examples/` will not show up, so run once with both flags together, `--watch-env examples
> --init`, to re-mount them. The `governed-analytics` and `html-data-app` READMEs also have a
> self-contained "Run it standalone" recipe that mounts just that package from a `/tmp` workspace. After
> changing an example's data generator, re-run `bun run generate:example-data` to refresh the Parquet
> and CSV files.

## Makefile shortcuts

A top-level `Makefile` wraps the common workflows so you don't have to remember script names or `cd`
into individual packages. Run `make help` for the full list. The most useful targets:

| Target | What it does |
| --- | --- |
| `make install` | `bun install` at the repo root |
| `make build` | Production build: SDK → app → server bundle |
| `make start` / `make start-init` | Run the built server (`--init` clears persisted storage on boot) |
| `make stop` | Kill anything on ports `:4000` or `:4040` |
| `make dev` | **Express + Vite together** in one terminal with prefixed `[server]`/`[react]` logs (Ctrl+C kills both) |
| `make dev-server` / `make dev-react` | Same dev workflow, split into two terminals |
| `make status` / `make environments` / `make packages` | Quick API smoke checks |
| `make test` / `make lint` / `make typecheck` / `make format` | Quality gates |
| `make regen-api` | Rebuild `api-doc.yaml` from `api-doc/` and regenerate the server and SDK clients (needs Java) |

## Production build

One command builds the SDK, app, and server bundle in order:

```bash
make install
make build
make start                # Run the built server (REST on :4000, MCP on :4040)
```

Or run the underlying `bun` scripts directly: `bun install && bun run build && bun run start`
(`bun run build:server-deploy` is the same build with the app bundle produced by the server's
build pipeline — `make build` uses it).

## Dev mode

Express and Vite run as separate processes. Express on `:4000` proxies non-API traffic to Vite on
`:5173` when `NODE_ENV=development`, so visit `http://localhost:4000` for the full app — `:5173`
won't have API access.

**One terminal (recommended):**

```bash
make dev
```

This runs both servers with combined, color-prefixed logs (`[server]` / `[react]`). Ctrl+C stops
both cleanly.

**Two terminals (if you prefer split logs):**

```bash
make dev-server          # Express (REST :4000 + MCP :4040, watch mode)
```

```bash
make dev-react           # Vite dev server (:5173, proxied through :4000)
```

Open http://localhost:4000.

## Tests and quality gates

```bash
make test                # SDK, server (unit + integration), skills, scaffolder, hammer
make lint && make format # eslint + prettier
make typecheck           # tsc --noEmit across sdk/app/server/cli/skills/scaffolder
```

The SDK's tests include React components and hooks, which run against a DOM
registered in a Bun preload. Run them from that package (`cd packages/sdk &&
bun test`) rather than from the repo root, since Bun reads `bunfig.toml` from
the working directory. `packages/sdk/test/README.md` covers the patterns.

A change to `get_context` retrieval (`packages/server/src/retrieval/`) is checked by the retrieval
replay, which compares the whole response of a fixed set of calls with committed snapshots.
[retrieval-replay.md](retrieval-replay.md) covers running it and re-recording.

`make typecheck` (and the underlying `bun run typecheck`) depends on the SDK's emitted `.d.ts` files,
which in turn depend on the OpenAPI codegen. On a fresh clone, build first — either with `make build`
(full SDK + app + server bundle), or with the targeted minimum:

```bash
bun install
bun run generate-api-types
bun run build:sdk
bun run typecheck
```

The CLI is not part of `make build`, so `typecheck:cli` generates the CLI's API client itself before
running `tsc`. That step, like the SDK build, needs Java.

After that, `bun run typecheck` works on its own as long as the SDK build artifacts stay current:

- After editing the API spec in `api-doc/` → re-run `bun run generate-api-types && bun run build:sdk`.
- After editing SDK source → re-run `bun run build:sdk`.

## Editing the API spec

The REST API spec is kept as many small files in `api-doc/`, so that two pull requests that change
different endpoints do not conflict:

| To change | Edit |
| --- | --- |
| A path or operation | `api-doc/v0/paths/<tag>.yaml`, where `<tag>` is the operation's first tag |
| A schema | `api-doc/v0/components/schemas/<Name>.yaml` |
| A shared response or parameter | `api-doc/v0/components/responses/<Name>.yaml`, `.../parameters/<Name>.yaml` |
| The title, description, servers or tag list | `api-doc/v0/header.yaml` |

`api-doc/v1/` holds the planned v1 spec the same way, and also has `components/headers/`. A part is
written without the indent it has in the full spec: a schema file starts with `Name:` at column 0,
and its name must match the file name.

`bun install` builds `api-doc.yaml` and `api-doc.v1.yaml` from the parts, and so do
`generate-api-types` and the server's unit and integration test scripts. The built files are not
committed. Run `bun run api-doc` to rebuild them by hand, and `bun run api-doc:check` to check the
parts the way CI does. New files are picked up by name, so there is no list to update.

## Upgrading Malloy

`bun run upgrade-malloy [VERSION]` moves every `@malloydata/*` dependency to one Malloy release. At
the end it lists the `MALLOY-GAP` markers; `bun run malloy-gaps` (`node scripts/malloy-gaps.mjs`)
lists them at any time, each with its file, line and Malloy issue (`unfiled` while none is filed).
Each marker is a place where Publisher keeps its own copy of something the compiler knows, because
Malloy has no public API for it yet. When the new release adds the API a marker names, replace the
site with it and delete the marker. `--summary` gives the counts; `--json` gives one object per
marker.

Two ratchet specs keep the copies from growing: `malloy_internals_ratchet.spec.ts` counts reads of
Malloy internals, and `malloy_lexer_ratchet.spec.ts` counts the files that load Publisher's own
Malloy text readers or declare a tokenizer. Both only shrink: a new site fails, and a removed one
lowers its count in the same change.

## Contributing

See [CONTRIBUTING.md](../CONTRIBUTING.md) for committers, the Developer Certificate of Origin
sign-off, and code-review process.
