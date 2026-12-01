<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Deployment

> What this is: how to run a built Publisher server — via `npx`, Docker, or Docker Compose — and how
> to read its lifecycle state. For the full config/env-var reference, see
> [configuration.md](configuration.md). To build from a clone, see [development.md](development.md).

> **Operating model.** Publisher is a microservice. Run it locally with your own permissions,
> bound to loopback, or inside your existing cloud as a service reached only through the gateway
> or application that authenticates your users. It does not authenticate anyone, and its access
> controls rely on that gateway setting the givens from a verified identity. Never expose `:4000`
> or `:4040` to untrusted callers. See [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway) for what the gateway has to do.

## Run with npx

```bash
npx @malloy-publisher/server --port 4000
```

Open http://localhost:4000 to explore the bundled example packages. `storefront`,
`governed-analytics`, and `html-data-app` are cloned from GitHub on first launch — expect a short wait
before `operationalState` reports `serving`. No credentials required.

`npx` runs Publisher on your Node, which must be Node.js 24 or newer. On an older one the server
prints `PUBLISHER_UNSUPPORTED_NODE required=>=24 detected=<version>` and exits before binding a port
([startup signals](configuration.md#startup-signals)). The Docker image runs Publisher under Bun, so
the Node floor does not apply to it.

Run one first launch at a time: two `npx` first runs installing concurrently can race in the shared
npx cache and corrupt the install. If the command stops working after an interrupted or doubled-up
first run, delete the cache under `~/.npm/_npx` and run it again.

### A file appears in the directory you run from

On startup the server writes a `.mcp.json` into its **working** directory (not `--root`) so an AI
agent started there connects with no manual setup. It only ever creates, never edits, and it skips
several cases including git working trees and the home directory; see
[configuration.md](configuration.md#the-mcpjson-the-server-writes) for the rules.

For a service rather than a terminal, set `PUBLISHER_MCP_CONFIG_FILE_ENABLED=false`, which is what the Docker image
does: nothing starts an agent session in a service, so the file is pure side effect there. Two things
otherwise bite. The file outlives the process and is never corrected, so a stale one can point an agent
at whatever holds that port now. And a process manager that leaves the working directory unset lands in
`/`, which the server skips on its own.

## Verify it's working

```bash
curl -s http://localhost:4000/api/v0/status | jq .operationalState   # → "serving"
curl -s http://localhost:4000/api/v0/environments | jq '.[].name'    # → list of environments
```

`operationalState` reports the current server lifecycle:

- **`serving`** — ready to handle requests.
- **`initializing`** — loading packages and connections from `publisher.config.json`. Normal on boot,
  and especially noticeable on the first run when sample packages need to be cloned from GitHub. Wait
  for `serving`.
- **`draining`** — graceful shutdown in progress: the server is waiting for in-flight requests to
  finish before closing. Controlled by `PUBLISHER_SHUTDOWN_DRAIN_DURATION_SECONDS` and
  `PUBLISHER_SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS` (see [configuration.md](configuration.md)).
- **`throttled`** — the memory governor has hit its back-pressure limit and is rejecting new package
  loads and queries to stay under `PUBLISHER_MEMORY_MAX_BYTES`. Already-loaded packages remain
  serviceable; the control plane should treat the worker as unhealthy for new load until memory
  drops. Only reported when the memory governor is enabled (see
  [configuration.md](configuration.md#operational-tuning-oom-guards)).

### `serving` does not mean everything loaded

A package or environment that fails to load is skipped rather than fatal, so the server still reports
`serving` and simply serves whatever did load. Check `loadErrors` before you treat a `serving` server
as complete:

```bash
curl -s http://localhost:4000/api/v0/status | jq .loadErrors
```

The field is absent when everything loaded. Otherwise it lists what is missing and why:

```json
[
  {
    "environment": "local",
    "package": "sales",
    "message": "Failed to mount local directory: /home/me/my-data/sales-models"
  },
  {
    "environment": "examples",
    "package": "storefront",
    "message": "Package manifest for /publisher_data/examples/storefront does not exist."
  }
]
```

An entry with a `package` names a package that failed to load (a location that would not mount, a
missing `publisher.json`, a compile error) while its sibling packages keep serving. An entry with
no `package` means the environment itself failed to initialize, and its packages are absent with
it. Either way the fix is usually the `location` in `publisher.config.json`, or a missing
`publisher.json` in the package directory.

A probe can ask the same question: `GET /health/readiness?strict=true` answers `503`, naming each
entry's environment and package (the causes stay on `/status`), while anything is in `loadErrors`,
where plain `/health/readiness` stays `200` once the server is ready
([readiness probes](configuration.md#readiness-probes)).

## Checking packages in CI

To fail a pull request that breaks a model, run the server in [check mode](configuration.md#check-mode-for-ci):
it loads and compiles every package the config names, prints each error with its file, line and
column, and exits `1` if anything failed to load (`2` if it could not check at all), without binding
a port or writing to the server root. This workflow checks a repository that holds its
`publisher.config.json` and packages at the root, with DuckDB-backed (or credential-free)
connections:

```yaml
# .github/workflows/malloy-check.yml
name: Malloy check
on: [pull_request]
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: 24
      - name: Load and compile every package
        run: npx --yes @malloy-publisher/server@latest --check --config ./publisher.config.json
```

- Run it from the repository root, as above: on GitHub Actions each problem is also printed as an
  `::error` workflow command naming its file relative to the working directory, which is how the
  annotation lands on the file in the pull request.
- Each run reads the config and the package files as they are in the checkout; nothing carries over
  between runs.
- A connection that needs credentials reads them the way the server does, from the variables the
  config's `${VAR}` references name, so pass them as `env:` from the repository's secrets.
- Add `--check-fail-on-warnings` to fail on package warnings as well, such as a render tag the
  renderer cannot apply.
- Pin a version (`@malloy-publisher/server@0.x.y`) instead of `@latest` for a check that does not move
  under you.
- To check a running deployment instead, as a post-deploy smoke test, poll
  `GET /health/readiness?strict=true` until it answers `200`, and fail on `503`.

## Docker

Two ways to run Publisher in Docker: build the image from source, or pull the pre-built image from
Docker Hub. Either way, the container's `WORKDIR` is `/publisher` (mount your `publisher.config.json`
there), REST is on `:4000`, and MCP is on `:4040`.

Without that mount the server still starts and reports `operationalState: serving`, with no
environments and an empty catalog. That is a supported way to run, since environments can be created
over the API afterwards, so it is not treated as an error. Three places say so: a line
naming the path that was checked,

```
Serving with no environments: no publisher.config.json was found at /publisher/publisher.config.json
when the server started. Create one there (in Docker, mount it at that path) and restart, or pass
--config <path>. Environments can also be created at runtime through the API.
```

and the machine-readable readiness line on stderr, whose counts carry what `serving` alone does not:

```
PUBLISHER_READY url=http://localhost:4000 mcp=http://localhost:4040 environments=0 packages=0 load_errors=0
```

The third is `GET /api/v0/status` (and the `get_status` MCP tool), which carries the first line's
text as `emptyReason` for as long as no environment exists.

If you expected packages and see `environments=0`, the config did not reach `/publisher`.

The server runs as uid 1000, not root, so a volume or bind mount it writes to must be writable by
that uid. A new named volume is. One that an earlier image, which ran as root, wrote to needs a
one-time chown; [`packages/server/README.docker.md`](../packages/server/README.docker.md#the-server-runs-as-a-non-root-user)
has the command.

### Build from source

```bash
docker build -t malloy-publisher .
docker run -d \
  -p 4000:4000 -p 4040:4040 \
  -v $(pwd)/publisher.config.json:/publisher/publisher.config.json:ro \
  malloy-publisher
```

If you don't have a config yet, copy
[`packages/server/publisher.config.example.duckdb.json`](../packages/server/publisher.config.example.duckdb.json)
as a starting point — it loads the three DuckDB example packages the server ships with, plus
`clinical-records`, from GitHub (no credentials needed).

### Pre-built image

The official pre-built image is published to Docker Hub at
[`ms2data/malloy-publisher`](https://hub.docker.com/r/ms2data/malloy-publisher).

```bash
docker pull ms2data/malloy-publisher
docker run -d \
  -p 4000:4000 -p 4040:4040 \
  -v $(pwd)/publisher.config.json:/publisher/publisher.config.json:ro \
  ms2data/malloy-publisher
```

**Tags:**

- `:latest`: most recent stable release.
- `:X.Y.Z`: pinned to a specific release; recommended for production.

There is no pre-release channel today. The `*-dev` tags (e.g. `:0.0.198-dev`) are frozen at
0.0.198-dev6 (May 2026) and the `:next` tag has been retired. Old `*-dev` tags still resolve in the
registry, so an existing deployment pinned to one keeps working; don't use them for new deployments.

### Docker Compose

A ready-to-use Compose file lives at
[`docker-compose.example.yml`](../docker-compose.example.yml) — it runs the pre-built image with both
ports mapped, a healthcheck against `/api/v0/status`, and a named volume for `publisher_data/` so
first-boot package clones survive restarts. To use it:

1. Copy it into your project: `cp docker-compose.example.yml docker-compose.yml`.
2. Place a `publisher.config.json` next to it (or change the volume mount). No config of your own yet?
   Copy [`packages/server/publisher.config.example.duckdb.json`](../packages/server/publisher.config.example.duckdb.json) —
   DuckDB-only samples, no credentials needed.
3. `docker compose up -d`

For env-var configuration, persistent `publisher_data/` volumes, and advanced options, see
[`packages/server/README.docker.md`](../packages/server/README.docker.md).

### The native worker pool

Every blocking DuckDB call (a statement, a fetch) runs on the runtime's native worker pool, and the
pool is process-wide: storage destinations, package sandboxes, materialization builds and the
metadata store all share it. So it caps how many DuckDB statements the process runs at once. A
statement over a storage destination spends most of its time waiting (catalog round trips,
object-storage reads), so the pool, not the CPU, is usually what limits concurrent dashboard reads.

How the runtime sizes it, and so how Publisher reads it (measured on Bun 1.4.4 under `docker --cpus`
and on macOS):

- **Under Bun** (the Docker image, a clone): `UV_THREADPOOL_SIZE` when it is an integer of at least 2,
  else `GOMAXPROCS` on the same terms, else the CPUs the process may use (the cgroup CPU limit,
  rounded down), with a floor of 2: 4 on a 4-CPU pod. A value below 2 is ignored, not applied.
- **Under Node** (`npx`): `UV_THREADPOOL_SIZE` clamped to 1–1024, else libuv's default of 4,
  whatever the CPUs. Node does not read `GOMAXPROCS`.
- **The Docker image sets `UV_THREADPOOL_SIZE=16`.**

It must be in the process environment **when the server starts**. Bun and libuv read it once, when
the pool is first used, so changing `process.env` afterwards is unreliable. In Kubernetes or
Compose, set it in the container's environment; with `npx`, export it in the shell that runs it.

Both variables are read with the same rule the runtime applies, so the size Publisher logs, reports
as `statement_usage`'s `native_pool` and plans the destination sessions with is the size the runtime
uses. `UV_THREADPOOL_SIZE` is the knob to set: a `GOMAXPROCS` meant for something else also resizes
Bun's pool. The server logs what it detected at boot (`Native worker pool: 16
(UV_THREADPOOL_SIZE=16, GOMAXPROCS=unset, Bun)`).

`PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION`, the sessions each storage destination serves reads on at
once, defaults to half this pool, and the server warns, once its boot load is done, when the sessions
of every destination added up could exceed it ([configuration.md](configuration.md#environment-variables--cli-flags)). A statement
cannot be interrupted on its own session: one its caller abandoned (a timeout) holds that session
until it finishes ([malloydata/malloy#3298](https://github.com/malloydata/malloy/issues/3298)).
