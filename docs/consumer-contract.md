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
| Other refusal reasons          | `src/routes/host_origin_guard.ts` (`REFUSAL_REASONS`), `src/service/reports/report_metrics.ts` (`ReportWriteReason`), `src/storage/unusable_store.ts` (`UnusableStoreReason`), `src/retrieval/llm/llm_metrics.ts` (`LlmFailureReason`) | Their specs                                                                                                                                                        |
| Package warning and load codes | `load-*` codes in `src/service/package/package.ts` and `src/service/environment/environment.ts`; `GATE_LOAD_WARNING_CODES` in `src/service/model/model_load_checks.ts`                                                      | Their specs                                                                                                                                                        |
| Setting defaults               | The settings registry, `src/settings/registry/` (each `setting({ key, default })`)                                                                                                                | `docs/configuration.md` and `publisher.config.json.example`, regenerated by `bun run generate-settings-reference`; `reference.spec.ts` fails while either is stale |
| Store schema                   | `src/storage/migrations/` (numbered migrations; `checksums.ts`)                                                                                                                                   | `store-migrations.yml` and the migration specs                                                                                                                     |
| Deprecations                   | `src/deprecations/registry.ts` and [deprecations.md](deprecations.md)                                                                                                                             | `src/deprecations/*.spec.ts`                                                                                                                                       |

Example defaults a consumer depends on: `strictPublish` is `true` (a publish whose load finds an
error is refused, with every finding), in `src/settings/registry/server.ts`. A publish that carries
a `contractLocation` is not strict unless it says `strict=true`.

A consumer that reconciles versions compares `contentHash` on a version's `GET /status` entry with
`PackageVersion.contentHash`, so its meaning is contract too: it is the hash of the
content that the server takes queries for, never of the version row when the two differ, and for a version that is not loaded, of the content as published (`contentHashField` in
`src/service/environment/environment.ts`, pinned by `src/service/package/status_per_version.spec.ts`).
Every route that answers a `Package` for a version, the publish included, carries the same hash (pinned
by `src/controller/package_content_hash.spec.ts`).

## Message texts a consumer may classify

Prefer `reason` over text: it is the stable discriminator. Some failures still carry no reason, and a
consumer may match their text. Treat these as contract too:

- Log lines a rollout check counts: `Model compilation failed` (`src/service/package/package.ts`,
  `src/service/query/model_serving.ts`) and `Error loading package` (`src/service/package/package.ts`).
- The `message` of every entry in `src/testdata/errors_mapping.golden.json`.

TODO: the exact list of message patterns the Credible service classifies lives in the Credible
service repository. Copy the patterns here, or link a public list, so a patch can be checked
without access to that repository.

## A breaking change goes to the consumer before the code

When the design of a breaking change is finished, and before its code is written:

1. **Send the exact old and new form** to the known consumer: the path, field, value, status, error code, log field,
   metric or file, what a reader that knows only the old form would see, and the earliest release. A detail that is
   still open is named as open.
2. **The consumer searches its code and answers within one working day:** what reads the old form, and what must
   change first.
3. **With no answer, the release can still ship.** The consumer does not move to that version until it has answered.
   This does not replace the usage scan that a removal needs.

The answer goes in the plan's part 6 ([the template](plans/TEMPLATE-plan.md#6-consumers);
[decision of 2026-12-23](process-decisions/accepted/2026-12-23-breaking-changes-go-to-the-consumer-first.md)).

## Checking a patch

Run the patch gate against the previous release tag:

```bash
node scripts/release/patch-gate.mjs v0.28.0          # the previous release tag; head defaults to HEAD
node scripts/release/patch-gate.mjs v0.28.0 <head> --allow ledger.json   # the release-state/<version> ledger
node scripts/release/patch-gate.mjs v0.28.0 --json   # for an agent or the ledger's evidence
```

It reads both trees from git, so it needs no checkout of the tag and runs from any directory of
the repository. It compares them on every surface in the table above:

- the two API specs, by operation, component and top-level key;
- `errors_mapping.golden.json` by entry and `tools_list.golden.json` by tool, naming the fields that
  changed, every `message` among them;
- the settings registry, by key: a changed type, default, kind, alias or secret fails, while a
  changed `description` or `notes` is a notice;
- `docs/configuration.md`, by table row: a changed default, variable or flag fails, while the
  Meaning column and the text outside the tables are notices;
- the store migrations, by file: a new migration, and lines added to the index and checksum files,
  are additions; any edit to a shipped migration is a change;
- the deprecation register, by entry id: a changed stage, version or counted use fails, a changed
  description is a notice;
- from the server's TypeScript (parsed, so a comment or a reformat changes nothing): every `*Reason`
  union and `*_REASONS` list, each `reason: "…"` literal and `reason` property typed as a union, the
  `load-*` codes, the `*_CODES` constants, each `code: "…"` literal, and each `ERROR_TABLE` row's
  status, reason, retry and scope;
- message texts: the two log lines above wherever they occur, and the prose templates in
  `src/errors.ts`, `src/mcp/error_messages.ts`, `src/mcp/malloy_error_text.ts`, `src/service/` and
  `src/usecases/` (with the files that left `src/service/` in 0.28.2: `src/duckdb_fatal.ts`,
  `src/http_retry.ts`), keyed by the declaration that holds them. A reworded or removed text fails, and so does a new
  counted log line. A new text, or one that only moved to another declaration, is a notice: it
  breaks no matcher of the old ones.

It prints added, removed and changed items per surface, and exits 1 when any removal or change, or
any addition not on an allow list, is found; 0 when none is; 2 when it could not run. Additions are
listed apart, because a named exception is additive. `--allow <file>` passes the
additions it names, never a removal or a change (but for an exact rewording, below), and warns about an entry that matched nothing.
`--all` lists every item rather than the first fifteen per list.

The allow file is a JSON list of ids, `{ "allow": [...] }`, a release ledger whose
`namedExceptions[].adds` are lists of ids, or plain text with one id per line. An `adds` that is
still a sentence allows nothing, and the gate warns. A ledger's named exception may also list exact
rewordings of message texts, but not of a counted log line, `rewords: [{ id, from, to }]` with the whole old
and new text: each is printed as a notice, and one that matches no change fails the gate. Which texts may be
reworded, and who is asked, is in the [patch limits](release-process.md#limits). An id is `<surface>:<item>` as the report
prints it, and `*` matches any run of characters. A new optional property inside an existing spec
item or MCP tool, or a new key of a golden entry's response, is its own addition,
`<item>#<path>`. Anything that tightens what was valid (a new `required` entry or block, `enum`,
`maxLength`, `additionalProperties: false`) is a change, which no allow file passes. One addition usually shows on several surfaces, so list them all. A new opt-in setting
with a new reason value and an optional request field, for example:

```text
settings:auth.bearerTokens
configuration-doc:Environment variables & CLI flags › `auth.bearerTokens`
reasons:ErrorReason: UNAUTHENTICATED
reasons:reason: UNAUTHENTICATED
errors-golden:UnauthenticatedError
api:components.schemas.Error#properties.auth
```

Run the gate once without `--allow` and copy the ids it prints.

What it cannot check: behavior that no listed file records (a status chosen at runtime outside the
error table, a message built far from where it is sent, a default computed in code rather than the
registry, although docs/configuration.md's Default column still shows the computed default), message
texts outside the files above (`src/mcp/tools/`, `src/controller/`) and texts shorter than twelve
characters, and the consumer's own plan-diff against the patch, which is still the last check.
