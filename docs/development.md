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
| [Python](https://www.python.org/) | ≥ 3.11 | Only to run the skills' Python tests (`bun run test:skills-python`); CI runs them on 3.11.2 |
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
> (or set `PUBLISHER_WATCH_ENVIRONMENTS=examples`). Watch mode serves the packages from `examples/`,
> where they are, on any boot: no `--init` is needed, even if an earlier boot without the flag
> published them into `publisher_data/`. The `governed-analytics` and `html-data-app` READMEs also have a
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
| `make regen-api` | Regenerate server + SDK clients from `api-doc.yaml` (needs Java) |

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

The server's, the CLI's and the scaffolder's specs ignore every `retrieval.*` variable in your shell or a `.env` file
(`EMBEDDING_API_KEY`, `LLM_API_KEY` and the rest): a preload blanks them, so that no spec, and no server it starts, calls a
model provider with your key. A spec that needs a provider sets the variables itself, with the address of a stub. No spec
calls a real one. To try a real provider, use the scripts that ask for one, outside `bun test`:
`packages/server/scripts/get_context_eval.ts` and `schema_search_eval.ts`.

When several agents, or several projects, share one machine, run each local spec command, suite,
load loop and push (it runs the pre-push suites) through
`scripts/dev/spec-slot.sh run [--exclusive] [--places 2] -- <command>`. `--exclusive` is only for a
run against the local Postgres (`PG_URL`), `--places 2` for one with containers or a JVM build. The
script queues the run, waits while the machine is busy, and stops what is left of it at its end or
time limit; `status` shows who holds what. Its header has the settings, the reasons for their
defaults, and the slot folder's format for another project's script
([decision of 2026-12-22](process-decisions/decisions/2026-12-22-local-runs-are-sized-to-memory.md)).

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

- After editing `api-doc.yaml` → re-run `bun run generate-api-types && bun run build:sdk`.
- After editing SDK source → re-run `bun run build:sdk`.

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

## Hashing

Compose every new hash, digest or identity from the hash primitives in
`packages/server/src/service/address/digest.ts`:

- a structured value as `digest([schemeTag, ...parts])`, cut with `short` for a name;
- a file or a text as `sha256Hex`;
- a file entry as `[path, size, sha256hex]`.

Never call `createHash` yourself, hand-roll a canonical JSON, or hash a `JSON.stringify` of an object.
`hash_ratchet.spec.ts` counts each of these per file and only shrinks. A deliberate exception needs three things:
an entry there with its reason, a one-line comment at its site, and a row in
[design/hashing.md](design/hashing.md#deliberate-exceptions).

Never change the value of a hash that is persisted, sent on the wire or part of a name in a refactor. Pin it
first (`hash_pins.spec.ts`). A value that must move is a scheme bump.

## Contributing

See [CONTRIBUTING.md](../CONTRIBUTING.md) for committers, the Developer Certificate of Origin
sign-off, and code-review process.
