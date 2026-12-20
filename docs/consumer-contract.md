<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The consumer contract

A downstream consumer, such as Credible's hosted service, reads more of Publisher than its API
paths. It branches on error reasons, may classify some failures by message text, and relies on
setting defaults. A patch release must leave all of these unchanged
([release-process.md](release-process.md#limits)). This page maps where each part lives, so a patch
can be checked against it. It is a map with file pointers, not a copy: the files are the authority.

Paths are relative to the repository root. `src/` means `packages/server/src/`.

## What a patch must not change

| Surface                        | Where it lives                                                                                                                                                                                    | Pinned by                                                                                                                                                          |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| REST API spec                  | `api-doc.yaml` (served at `/api-doc.yaml`; `packages/app/public/api-doc.yaml` is an identical copy)                                                                                               | The spec file itself; any diff fails the patch gate                                                                                                                |
| Planned `/api/v1` spec         | `api-doc.v1.yaml` (no release serves it yet)                                                                                                                                                      | The spec file itself                                                                                                                                               |
| Error `reason` values          | `ErrorReason` and the other `*Reason` types in `src/errors.ts`                                                                                                                                    | `src/testdata/errors_mapping.golden.json`, via `src/errors_mapping.snapshot.spec.ts`                                                                               |
| Error response shape           | `src/errors.ts`: each error's HTTP status and its `code`, `message`, `reason`, `retry` and `scope` fields                                                                                         | `src/testdata/errors_mapping.golden.json`                                                                                                                          |
| MCP error text and suggestions | `src/mcp/error_messages.ts`, `src/mcp/malloy_error_text.ts`                                                                                                                                       | `src/testdata/errors_mapping.golden.json` (its `mcp` entries)                                                                                                      |
| MCP tool names and schemas     | `src/mcp/tools/`                                                                                                                                                                                  | `src/mcp/testdata/tools_list.golden.json`                                                                                                                          |
| Materialization reasons        | `src/materialization_metrics.ts`: `ROUTE_REASONS`, `EligibilityRefusalReason`, `EXTRACT_REFUSAL_REASONS`, `INCREMENTAL_STEP_REASONS`, `PIN_EXCLUSION_REASONS`; `SkipReason` comes from the spec   | The `*_contract.spec.ts` files under `src/`                                                                                                                        |
| Other refusal reasons          | `src/host_origin_guard.ts` (`REFUSAL_REASONS`), `src/report_metrics.ts` (`ReportWriteReason`), `src/storage/unusable_store.ts` (`UnusableStoreReason`), `src/llm_metrics.ts` (`LlmFailureReason`) | Their specs                                                                                                                                                        |
| Package warning and load codes | `load-*` codes in `src/service/package.ts` and `src/service/environment.ts`; `GATE_LOAD_WARNING_CODES` in `src/service/model_load_checks.ts`                                                      | Their specs                                                                                                                                                        |
| Setting defaults               | The settings registry, `src/settings/registry/` (each `setting({ key, default })`)                                                                                                                | `docs/configuration.md` and `publisher.config.json.example`, regenerated by `bun run generate-settings-reference`; `reference.spec.ts` fails while either is stale |
| Store schema                   | `src/storage/migrations/` (numbered migrations; `checksums.ts`)                                                                                                                                   | `store-migrations.yml` and the migration specs                                                                                                                     |
| Deprecations                   | `src/deprecations/registry.ts` and [deprecations.md](deprecations.md)                                                                                                                             | `src/deprecations/*.spec.ts`                                                                                                                                       |

Example defaults a consumer depends on: `strictPublish` is `true` (a publish whose load finds an
error is refused, with every finding), in `src/settings/registry/server.ts`. A publish that carries
a `contractLocation` is not strict unless it says `strict=true`.

## Message texts a consumer may classify

Prefer `reason` over text: it is the stable discriminator. Some failures still carry no reason, and a
consumer may match their text. Treat these as contract too:

- Log lines a rollout check counts: `Model compilation failed` (`src/service/package.ts`,
  `src/service/model_serving.ts`) and `Error loading package` (`src/service/package.ts`).
- The `message` of every entry in `src/testdata/errors_mapping.golden.json`.

TODO: the exact list of message patterns the Credible service classifies lives in the Credible
service repository. Copy the patterns here, or link a public list, so a patch can be checked
without access to that repository.

## Checking a patch

Compare the patch with the previous release tag on the surfaces above:

```bash
PREV=v0.28.0   # the previous release tag
git diff --stat "$PREV"..HEAD -- \
  api-doc.yaml api-doc.v1.yaml \
  packages/server/src/testdata/errors_mapping.golden.json \
  packages/server/src/mcp/testdata/tools_list.golden.json \
  packages/server/src/settings/registry/ \
  packages/server/src/storage/migrations/ \
  docs/configuration.md
```

An empty diff passes this part of the gate. A non-empty one fails it unless a reviewer confirms the
change is not visible to a consumer, such as a comment. Reason types, warning codes and message
texts in `src/errors.ts` and `src/service/` need a reviewer's read of the diff, because they are not
all pinned by a golden file. The consumer's own plan-diff against the patch is the last check.

TODO: a script that runs this comparison and also diffs the `*Reason` unions and `load-*` codes,
so the gate needs no reading.
