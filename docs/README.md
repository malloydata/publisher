<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Publisher documentation

> Start at the [project README](../README.md) for the 60-second quick start. This folder holds the
> deeper reference. If you're an AI agent, read [AGENTS.md](../AGENTS.md) first — it's the canonical
> guide to running Publisher and connecting over MCP.
>
> Publisher is created and maintained by [Credible](https://www.credibledata.com), the company
> behind the AI Analytics Engine. For where the open-source engine ends and Credible's hosted engine
> begins, see [credibledata.com/malloy](https://www.credibledata.com/malloy).
>
> Publisher is a microservice: run it locally with your own permissions, or inside your cloud
> behind the gateway that authenticates your users. Its access controls rely on that gateway; see
> [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).

## Examples

Three runnable packages ship in the default `examples` environment (four when serving from a clone,
which adds `clinical-records`), plus one standalone React app — every doc below points back to one
of them, and each example's README points back to the docs.

| Example                                              | What it shows                                                                                                                     |
| ---------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| [storefront](../examples/storefront)                 | A complete ecommerce model — joins, measures, `# dashboard` views, and a no-build HTML app. The flagship first-open package.      |
| [governed-analytics](../examples/governed-analytics) | Givens, `#(access_filter)`, row-level access, and discovery curation in one small package.                                        |
| [html-data-app](../examples/html-data-app)           | A no-build SaaS-subscriptions dashboard served from a package's `public/` directory.                                              |
| [clinical-records](../examples/clinical-records)     | A HIPAA access policy, classified fields, analytical domains per role, and a compliance review. Served from a clone.              |
| [data-app](../examples/data-app)                     | _Advanced/internal:_ a standalone React app built on the SDK, reading from `storefront`. Not a served package — run it with Vite. |

## Concepts

| Doc                                                | Read it when you want to…                                                                                                                      |
| -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| [architecture.md](architecture.md)                 | Understand how Malloy, Render, Publisher, and the SDK fit together.                                                                            |
| [api-overview.md](api-overview.md)                 | Understand the REST + MCP surfaces and the resource hierarchy.                                                                                 |
| [api-v1-overview.md](api-v1-overview.md)           | _Planned:_ the `/api/v1` surface the v1 plan designs; no release serves it yet.                                                                |
| [packages.md](packages.md)                         | Understand the package format: `publisher.json`, models, data files, workflows and their skills, and how a package gets served.                |
| [annotation-reference.md](annotation-reference.md) | Look up an annotation route: where it attaches, its keys, its payload, and the codes for one written wrong. Generated from the route registry. |
| [package-versions.md](package-versions.md)         | Publish immutable versions, read one by `versionId`, move `latest`, archive, and build per version.                                            |
| [scaffolding.md](scaffolding.md)                   | Scaffold a package with `npm create` — the `@latest` rule, the workspace it writes, seeding from a file.                                       |
| [dbt-roadmap.md](dbt-roadmap.md)                   | See how Malloy and dbt fit together, where the gaps are, and the plan to close them.                                                           |

## Use it

| Doc                                            | Read it when you want to…                                                                          |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| [console.md](console.md)                       | Navigate the Publisher Console, the built-in web UI, and see how constructs surface.               |
| [explorer.md](explorer.md)                     | Build queries with the no-code visual query builder.                                               |
| [choosing-a-surface.md](choosing-a-surface.md) | Pick between a report (and its layout, linear or grid) and an HTML data app.                       |
| [reports.md](reports.md)                       | Build a report, linear or grid, by dragging tiles in the Console or by writing its `.malloy` file. |
| [ai-agents.md](ai-agents.md)                   | Connect an AI agent, over MCP or (unattended) over REST, and ground it in your models.             |
| [html-data-apps.md](html-data-apps.md)         | Ship a no-build HTML data app **inside a package**, hosted by Publisher.                           |
| [embedded-data-apps.md](embedded-data-apps.md) | _Advanced/internal:_ the React SDK the Console is built from.                                      |

## Model & govern

**Runtime parameters and access control all build on one mechanism — [givens](givens.md).** Start
there for the primitive, then follow the application you need.

| Doc                                                | Read it when you want to…                                                                                                                           |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| [givens.md](givens.md)                             | Learn the base mechanism — declare runtime parameters, drive filter widgets, and reach access control.                                              |
| [row-level-access.md](row-level-access.md)         | Restrict _which rows_ a caller sees (given-scoped `where:` + `#(access_filter)`).                                                                   |
| [authorize.md](authorize.md)                       | Gate _who_ can query a source, and _which rows_ they get, with `#(access_filter)`.                                                                  |
| [discovery-and-access.md](discovery-and-access.md) | Control _what_ is discoverable and queryable (`index.malloy`) — the visibility axis.                                                                |
| [classification.md](classification.md)             | Declare _what a field is_ (`#(classification)`), in the policy's words, for agents and reviews.                                                     |
| [access-record.md](access-record.md)               | The one structured line written per query: who, which source, which gates, which fields and classes.                                                |
| [compliance-review.md](compliance-review.md)       | Check a package against a written access policy on every change, and attest to the result.                                                          |
| [security-posture.md](security-posture.md)         | Understand what Publisher does and does not defend against, before deploying it or adding a feature.                                                |
| [annotation-rules.md](annotation-rules.md)         | The rules every annotation Publisher reads follows: prefix, casing, keys and values, what a code's suffix means, line base, placement.              |
| [check-format.md](check-format.md)                 | The one format every checker (`publisher --check`, and the proposed dbt and test commands) reports findings in.                                     |
| [inputs.md](inputs.md)                             | How a version's tables are held to contracts, checked, and refused when they break (built); providers and environment bindings (partly built).      |
| [ingest-design.md](ingest-design.md)               | Proposed: pull a dlt stream into one table with `#(pipeline) dlt=`, built by a dlt child Publisher starts; the `dlt-sync` skill helps you write it. |

## Deploy & operate

| Doc                                                          | Read it when you want to…                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [deployment.md](deployment.md)                               | Run a built server via npx, Docker, or Docker Compose.                                                                                                                                                                                                                                                                      |
| [host-integration.md](host-integration.md)                   | Integrate a host (a control plane or router): the `/status` fields to rely on, how to read error statuses and reasons, what not to do, and what happens while the host is absent.                                                                                                                                           |
| [local-state.md](local-state.md)                             | What a server keeps on disk, and what a crash or restart does.                                                                                                                                                                                                                                                              |
| [connections.md](connections.md)                             | Connect BigQuery, Snowflake, Postgres, DuckDB, and more.                                                                                                                                                                                                                                                                    |
| [materialization.md](materialization.md)                     | Persist Malloy sources into tables — the publish-gate rules, on-demand + scheduled builds, the `malloy-pub` CLI, and standalone-vs-hosted behavior.                                                                                                                                                                         |
| [extracts.md](extracts.md)                                   | A query's rows copied into a managed database and read in place of the origin, never live; how readers bind and how tables are named.                                                                                                                                                                                       |
| [materialization-v2-plan.md](materialization-v2-plan.md)     | The implementation plan for materialization v2 — `#(materialize)`, `#(rollup)`, routed views, the path report, telemetry and consistency — by phase.                                                                                                                                                                        |
| [upgrading-to-0.23.md](upgrading-to-0.23.md)                 | Upgrade to 0.23.0: what fails the load or warns, which API values changed, and what operators do, by who has to act.                                                                                                                                                                                                        |
| [upgrading-to-0.24.md](upgrading-to-0.24.md)                 | Upgrade to 0.24.0: which requests now answer 400, which response fields changed, and which configurations fail at startup, by who has to act.                                                                                                                                                                               |
| [upgrading-to-0.25.md](upgrading-to-0.25.md)                 | Upgrading to 0.25 (0.25.0 and the 0.25.1 patch): `#@ persist` on a source read as `#(materialize)`; what a model now builds, refuses or warns, which statuses, materialization values and response fields changed, which configurations fail at load, the DuckDB memory defaults, and what operators do, by who has to act. |
| [upgrading-to-0.26.md](upgrading-to-0.26.md)                 | Upgrade to 0.26.0: freshness v1 (what a model now warns and how it refreshes), which statuses, request shapes and response fields changed for clients and hosts, which configurations fail the load, by who has to act.                                                                                                     |
| [upgrading-to-0.27.md](upgrading-to-0.27.md)                 | Upgrade to 0.27.0: every breaking change by who has to act (package authors, API clients and hosts, operators), and what to check first.                                                                                                                                                                                    |
| [upgrading-to-0.28.md](upgrading-to-0.28.md)                 | Upgrade to 0.28.0: every breaking change by who has to act (package authors, API clients and hosts, operators), and what to check first.                                                                                                                                                                                    |
| [upgrading-to-0.29.md](upgrading-to-0.29.md)                 | Upgrade to 0.29.0: the breaking changes and additive opt-ins by who has to act (package authors, API clients and hosts, operators), and what to check first.                                                                                                                                                                |
| [upgrading/](upgrading/README.md)                            | From 0.30, the upgrade guide's entries, one file per pull request, and how to add one; `docs/upgrading-to-<minor>.md` is generated from them.                                                                                                                                                                               |
| [materialization-migration.md](materialization-migration.md) | Moving from `#@ persist` and the retired `#@ preaggregate` to v2's `#(materialize)` and `#(rollup)`: each v1 form, its v2 form, and which work today (v2 is always on).                                                                                                                                                     |
| [preaggregation.md](preaggregation.md)                       | Roll a measure up to a coarse grain with `#(rollup)` so covered queries read a small table — what can be pre-aggregated, what routes, and what it costs.                                                                                                                                                                    |
| [query-metadata.md](query-metadata.md)                       | Tag the statements Publisher sends so the backend's own reporting can attribute them — layers, the contract, and correlating an API call with a backend query. Off unless `PUBLISHER_QUERY_METADATA_ENABLED=on`.                                                                                                            |
| [database-sessions.md](database-sessions.md)                 | Database sessions per connection: a `query` and a `build` pool, a catalog connection for catalog reads, login-rate limits, a refusal breaker, and retries that back off under pressure.                                                                                                                                     |
| [ducklake.md](ducklake.md)                                   | Attach a DuckLake catalog (read-only), understand catalog-format compatibility, and run offline / air-gapped.                                                                                                                                                                                                               |
| [theming.md](theming.md)                                     | Customize colors, fonts, and light/dark mode.                                                                                                                                                                                                                                                                               |
| [configuration.md](configuration.md)                         | Look up an env var / CLI flag, or tune the OOM guards.                                                                                                                                                                                                                                                                      |
| [deprecations.md](deprecations.md)                           | Every deprecated route, field, setting and annotation: what replaces it, the release that removes it, what it waits on, and the counter that shows whether you still use it.                                                                                                                                                |

## Develop & contribute

| Doc                                                              | Read it when you want to…                                                                                                                                                                                                                                                                      |
| ---------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [development.md](development.md)                                 | Build and hack on Publisher from a clone.                                                                                                                                                                                                                                                      |
| [retrieval-replay.md](retrieval-replay.md)                       | Run, re-record and read the `get_context` replay: recorded responses over synthetic packages and a frozen storefront that every retrieval change is diffed against.                                                                                                                            |
| [performance.md](performance.md)                                 | Load-test package loads and queries: throughput, average and p95 latency, alone and concurrently.                                                                                                                                                                                              |
| [load-test.md](load-test.md)                                     | Run the fleet load test (many environments, 10 to 1,000 packages, churn), and read what the previous storage architecture did as claims it checks.                                                                                                                                             |
| [performance-profile.md](performance-profile.md)                 | Where package-load and query time goes, profiled against the baseline, and a ranked list of optimizations.                                                                                                                                                                                     |
| [release-process.md](release-process.md)                         | Plan a minor release, build it on a release branch, and ship patch fixes; the plan template is [plans/TEMPLATE-plan.md](plans/TEMPLATE-plan.md). [process-decisions.md](process-decisions.md) records each change to the process and its exceptions.                                           |
| [agents/github-apps.md](agents/github-apps.md)                   | The agents' author and reviewer GitHub Apps: permissions, keys, rulesets and DCO.                                                                                                                                                                                                              |
| [consumer-contract.md](consumer-contract.md)                     | Check a patch against what a downstream consumer reads: the API spec, error reasons, message texts and defaults.                                                                                                                                                                               |
| [agent-skills/](agent-skills/)                                   | Author or contribute the bundled agent skills.                                                                                                                                                                                                                                                 |
| [../SECURITY.md](../SECURITY.md)                                 | Report a security vulnerability, or check what's in scope.                                                                                                                                                                                                                                     |
| [publisher-v1.md](publisher-v1.md)                               | _Plan of record (proposed):_ Publisher v1, the first major release: the new API (`/api/v1`), the storage rebuilt under it, and the removal of `/api/v0` and every deprecated feature in 1.0.0, in one ordered sequence.                                                                        |
| [design/server-domain.md](design/server-domain.md)               | _Design of record, mostly planned:_ the server's domain model and locks — the aggregate tree, lock ranks and order, the decisions behind them, and the phases for 0.27.0, each marked as on `main`, planned or decided.                                                                        |
| [design/bindings.md](design/bindings.md)                         | _Design of record:_ what a source reads and who decides — the binding rule, who owns each part, and what is built. Read it before writing code over a stored table, an extract or an input.                                                                                                    |
| [design/hashing.md](design/hashing.md)                           | _Design of record:_ the server's hash primitives — one hash function and canonical encoding, the file manifest, the connection's stored identity, the text closure and the frozen type spelling — which hash composes from which, the deliberate exceptions, and the rule for adding a hash.   |
| [design/search-index.md](design/search-index.md)                 | _Design of record:_ what a ranked `get_context` call searches — how a stored row is found, the file it is kept in, and when an index is built.                                                                                                                                                 |
| [design/storage-hierarchy.md](design/storage-hierarchy.md)       | _Design of record for 0.31.0, not built yet:_ how a compiled model is made once, saved on disk and read into memory — the keys and the save file, the start, a query, a publish and a bind, the API fields, and the limits.                                                                    |
| [design/inputs-and-contracts.md](design/inputs-and-contracts.md) | _Design of record for 0.31.0, not built yet:_ how a version compiles against a written record of the tables it needs, and how Publisher checks that the real tables still match — the contract, the states of an input, the checks, the explanation, the API fields, and the limits.           |
| [malloyyo-dashboards-design.md](malloyyo-dashboards-design.md)   | _Design doc:_ the grammar and architecture behind Publisher's dashboards, now grid reports.                                                                                                                                                                                                    |
| [dashboard-builder-plan.md](dashboard-builder-plan.md)           | _Plan:_ reports and their builder — what is built, how the builder is put together, how it compares with the state of the art, and the improvements still to make, in order.                                                                                                                   |
| [reports-design.md](reports-design.md)                           | _Design doc:_ dashboards and notebooks as one document type, the report, with a linear or grid layout, anywhere in a package.                                                                                                                                                                  |
| [bi-direct-access.md](bi-direct-access.md)                       | _Design suggestion, nothing shipped:_ letting BI tools read built, table-shaped exposures (`#(expose)`) over a Postgres-wire sidecar that logs in through the host's gateway and applies Publisher's gates: the exposure rule, the mechanism, security, cleanup, phases and integration tests. |
| [testing-design.md](testing-design.md)                           | _Design proposal, nothing shipped:_ testing a Malloy package at parity with dbt — hermetic fixture tests, `#(test)` queries, field data tests, contracts — and how it lines up with the dbt roadmap and extracts.                                                                              |

## Design

Most pages open with a status line that says what is decided, what is built and what is open.

| Doc                                                                | Read it when you want to…                                                                                                                                                                                     |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [freshness.md](freshness.md)                                       | Freshness and scheduling: what 0.25.0 does, the planned freshness design v1, and where they differ.                                                                                                           |
| [build-runner.md](build-runner.md)                                 | See the proposed build runner: a Publisher started for exactly one build, which never serves queries.                                                                                                         |
| [materialization-architecture.md](materialization-architecture.md) | See the runtime contracts every built table shares (plan, instruction, run, manifest, status, serve verdict) and where today's code departs from them.                                                        |
| [binding-unification-design.md](binding-unification-design.md)     | See how stored tables and extracts converge on one binding decision at the query pin and one relation map at SQL generation, and the PR that removes each remaining duplicate.                                |
| [addressing-design.md](addressing-design.md)                       | See the 0.28.0 address flip: how a stored table's address becomes a hash of its Malloy text and its connection's own identity, the one cold rebuild it costs, its release gates G1–G3, and where each stands. |
| [design/stored-generations.md](design/stored-generations.md)       | See K-E: a stored table's build commits a generation as an extract's does, the build generation beside the serving generation, and one resolver with a serving and a build policy.                            |
| [semantic-interop.md](semantic-interop.md)                         | See how other semantic layers (MetricFlow, Apache Ossie, Snowflake semantic views, Databricks metric views) import into Malloy, reconcile, and export back.                                                   |
| [external-pipelines.md](external-pipelines.md)                     | See the contract every pipeline Publisher runs out of process shares (dlt ingest and dbt): one child process per run, its framing, secrets, identity and cancel.                                              |
| [dbt.md](dbt.md)                                                   | See how Publisher runs dbt-core as a pipeline origin beside dlt, or accepts an external dbt run: in place by default, generations opt-in.                                                                     |

## Full public docs

The complete user guide lives at
**[docs.malloydata.dev/documentation/user_guides/publishing](https://docs.malloydata.dev/documentation/user_guides/publishing/publishing)**.
