# storage/mappers

## Purpose

Turns a stored record into the shape the API answers with, at the controller
edge only, as
[Step 3 of publisher-v1.md](../../../../../docs/publisher-v1.md#step-3-the-catalog-becomes-the-system-of-record)
puts it. Pure
functions: no store access, no domain logic. The records come from
[`../DatabaseInterface.ts`](../DatabaseInterface.ts) and
[`records/`](../records/README.md); the wire types come from the generated
`api` types.

## Interface

- [`run.ts`](run.ts):
   - `toApiRun(run)`: a `Materialization` without `version`, `trigger`, `mode` and
     `scope`, which go out in `metadata`, and without `leaseOwner`,
     `leaseExpiresAt` and `revision`, the server's own bookkeeping.
   - `toApiTarget(target)`: a `MaterializationTarget` as the API's
     `MaterializationTarget`, leaving out fields the row holds no value for.
   - Called by `controller/materialization.controller.ts`.
- [`version.ts`](version.ts): `toApiVersion(environmentName, version, latest)`,
  a `Version` as the API's `PackageVersion`, with its `resource` path and
  whether it is `latest`. Called by `controller/version.controller.ts`.

## Domain model

None of its own. It reads `Materialization`, `MaterializationTarget` and
`Version`, and returns `components["schemas"]` types from `../../api`.

## Architecture

Two small modules. Imports in: `../DatabaseInterface` (types), `../../api`
(types), and `../../constants` (`API_PREFIX`, for the version's `resource`).
Imported by `controller/` only; `../materialization_targets.spec.ts` also
tests `toApiTarget`.

Two lint rules in `packages/server/eslint.config.mjs` hold the edge: R14 keeps the rest of
`storage/` from importing `api.ts`, and R13 keeps `controller/` and `routes/`
from importing `storage/` except this directory.

## Where to start reading

1. [`run.ts`](run.ts): what a run hides from the wire.
2. [`version.ts`](version.ts): how a version becomes a `PackageVersion`.
