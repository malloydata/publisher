<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# controller

## Purpose

The REST adapter: one class per resource, translating a request into use-case and domain calls and
the result into the API's shape. Routes in `routes/` call these; the MCP tools take the same
instances from `routes/app_services.ts`, never constructing their own.

## Interface

**Public files:** every file (an open library).

- [`package.controller.ts`](./package.controller.ts), [`model.controller.ts`](./model.controller.ts),
  [`query.controller.ts`](./query.controller.ts), [`compile.controller.ts`](./compile.controller.ts),
  [`report.controller.ts`](./report.controller.ts), [`connection.controller.ts`](./connection.controller.ts),
  [`database.controller.ts`](./database.controller.ts),
  [`materialization.controller.ts`](./materialization.controller.ts),
  [`version.controller.ts`](./version.controller.ts), [`skill.controller.ts`](./skill.controller.ts),
  [`theme.controller.ts`](./theme.controller.ts): one controller class each.
- [`watch-mode.controller.ts`](./watch-mode.controller.ts): watch mode's reloads and live events.

## Domain model

None of its own: controllers hold no state beyond warn-once sets, and read the domain through
`service/` and `usecases/`.

## Architecture

- An adapter (R16): the environment is reached through its ports; R13 lets a controller read
  storage only through `storage/mappers/`; R2 lets an MCP tool import a controller's type only.
- [`loaded_package.ts`](./loaded_package.ts) resolves a request's package;
  [`stream_helpers.ts`](./stream_helpers.ts) streams SQL results within a byte budget.

## Where to start reading

1. [`package.controller.ts`](./package.controller.ts)
2. [`query.controller.ts`](./query.controller.ts), then [`../usecases/query.ts`](../usecases/query.ts)
