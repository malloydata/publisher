<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Malloy Publisher CLI

Command-line interface for managing Malloy Publisher resources. The binary is `malloy-pub`.

## Installation

The CLI is published to npm as `@malloy-publisher/cli` and needs Node.js 24 or newer (no Bun). Run it
without installing:

```bash
npx @malloy-publisher/cli@latest list environment
```

or install `malloy-pub` globally:

```bash
npm i -g @malloy-publisher/cli
malloy-pub --version
```

It is released in lockstep with `@malloy-publisher/server`, so the two share a version number, and
`malloy-pub` speaks the REST API of the server released beside it. Keep the `@latest` on `npx` for the
same reason the server's docs give: `npx` reuses whatever version it cached last.

## Usage

```bash
# Set the Publisher server URL (optional, defaults to http://localhost:4000)
export MALLOY_PUBLISHER_URL=http://localhost:4000

# Environments, packages, connections
malloy-pub list environment
malloy-pub create environment my-environment
malloy-pub update environment my-environment --readme "Updated readme"
malloy-pub list package --environment my-environment
malloy-pub create connection --environment my-environment --file connections.json

# Materializations (build a package's persisted sources)
malloy-pub list materialization --environment my-environment --package my-package
malloy-pub materialize --environment my-environment --package my-package --wait
malloy-pub materialize --environment my-environment --package my-package --source orders --wait
malloy-pub get materialization <id> --environment my-environment --package my-package
malloy-pub stop-materialization <id> --environment my-environment --package my-package
malloy-pub delete materialization <id> --environment my-environment --package my-package

# Build manifest (the tables a materialization produced)
malloy-pub get manifest --environment my-environment --package my-package
malloy-pub reload-manifest --environment my-environment --package my-package

# Read-only package contents
malloy-pub list model --environment my-environment --package my-package
malloy-pub get model flights.malloy --environment my-environment --package my-package
malloy-pub list database --environment my-environment --package my-package
```

## Development

From a clone of the repository (Bun 1.3.13 or newer, as for the rest of the repo; the API client
generator also needs Java):

```bash
# Install dependencies (at the repository root)
bun install

# Generate the API client from ../../api-doc.yaml
bun run generate-api-types

# Build dist/index.js (runs generate-api-types first)
bun run build

# Run from source, or the built bundle under Node
bun run dev -- list environment --url http://localhost:4000
node dist/index.js list environment --url http://localhost:4000

# Unit tests
bun run test
```

## Commands

Resource (CRUD) verbs:

- `malloy-pub list <resource>` - List resources (environment, package, connection, materialization, model, database). `list materialization` also accepts `--limit <n>` and `--offset <n>` for pagination.
- `malloy-pub get <resource> [name]` - Get resource details (environment, package, connection, materialization, model, manifest)
- `malloy-pub create <resource> [name]` - Create a resource (environment, package, connection)
- `malloy-pub update <resource> [name]` - Update a resource (environment, package, connection)
- `malloy-pub delete <resource> [name]` - Delete a resource (environment, package, connection, materialization). `delete materialization <id>` deletes the run's record only; the tables it built stay, so drop any you no longer need through their connection after checking that no remaining run, of any version, names a table with that name in any place.

Action commands:

- `malloy-pub materialize --environment <env> --package <pkg> [--force-refresh] [--reseed] [--source <name>]... [--wait] [--timeout <seconds>] [--poll-interval <seconds>]` - Create and start a materialization build. `--source <name>` builds only that persist source; repeat it to name several (sent as the build request's `sourceNames`; omit it to build every source). Without `--wait` it returns the id so you can check status with `get materialization`. With `--wait`, it polls until the run settles, then prints the package's materialization summary as the server computes it, one line per item: what it is, where its table lives, its state, whether queries are answered from it, and the reason and fix when it is not. It exits:
  - `0`: built, every source the run built is served from its table, and none failed;
  - `2`: built but not served: the run's manifest did not load into the package, or an item the run's manifest names (narrowed to `--source` when given) is answered live for a reason that is not by design (the summary's line for it says why). `unreachable` and `row_level_gate` are by design and do not count;
  - `1`: the build failed, was cancelled or refused, or `--wait` timed out (the build keeps running). Also when the run settled but any source in it failed to build, read from the run manifest's `failures`: a named item, an item off the package's published surface, or an upstream source a `--source` run pulled in. Also when the run went without a model file that it could not use (`metadata.omittedFiles`, from server 0.33.0), which it names. Before this release such a run exited `0`. A run with a failed source exits `1` even when its manifest also did not load. A source the model refuses to materialize is not a failure here; the summary line for it says why.

  `--wait` defaults to a 900-second timeout and a 2-second poll interval; raise `--timeout` for longer builds.

- `malloy-pub stop-materialization <id> --environment <env> --package <pkg>` - Stop a pending or running materialization.
- `malloy-pub reload-manifest --environment <env> --package <pkg>` - Reload the build manifest and recompile the package's models.

Models and databases are deployed package artifacts and are read-only. Models support `list` and `get`; databases support `list` only (the API exposes no get-by-id for databases).

Common options:

- `--url <server>` - Publisher server URL (overrides `MALLOY_PUBLISHER_URL`)
- `--environment <name>` - Environment name (required for every resource except `environment` itself)
- `--package <name>` - Package name (required for materialization, model, database, and manifest)
