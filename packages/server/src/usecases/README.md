<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# usecases

## Purpose

The application services REST and MCP share, so the two transports cannot drift on the steps that
decide what runs and what is recorded: running a query, and editing an environment's connections.

## Interface

**Public files:** `connections.ts` and `query.ts`.

- [`query.ts`](./query.ts): `QueryUseCase`, one fixed sequence (access record, metadata parse,
  model resolution, gates, execution), called by `controller/query.controller.ts` and the MCP
  `execute_query` tool; `resolveQueryTarget` and the transport options.
- [`connections.ts`](./connections.ts): `ConnectionService`, which validates, merges and applies
  a connection update (refusing nested `syncs` and overlapping destination schemas).

[`run_model_query.ts`](./run_model_query.ts), the pipeline under `query.ts`, is reached from
outside on allowlisted edges only.

## Domain model

None of its own: a query command and its outcome (`QueryCommand`, `QueryOutcome`) wrap the
domain's `QueryRequest` and `ModelQueryResults` from `service/package/model.ts`.

## Architecture

- In the domain R1 and R4 hold (`isDomainFile` in `eslint.config.mjs`): it imports no adapter
  and nothing from `retrieval/`.
- An adapter for R16: it reaches the environment through `service/server_root/environment_ports.ts`.
- `query.ts` and `run_model_query.ts` are security paths (`scripts/release/security-paths.mjs`): they take givens. `connections.ts` is not.

## Where to start reading

1. [`query.ts`](./query.ts)
2. [`run_model_query.ts`](./run_model_query.ts)
3. [`connections.ts`](./connections.ts)
