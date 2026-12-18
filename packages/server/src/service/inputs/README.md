# Inputs

A published version's **inputs**: every table, `virtual()` handle and
`.sql()` source it reads, each held to an **input contract** stored with the
version, checked against the live database by the **binding check**, and,
when the check fails, bound to the **refusal provider**, so only the sources
that read a broken input answer `409 SOURCE_REFUSED` while the rest of the
version keeps serving. The contract is
[`docs/inputs.md`](../../../../../docs/inputs.md) (its §2 contracts, §3 the
binding record, §4 the check, §5 refusal). In the server's domain model the
inputs are part of a version slot's state: its contract is on the slot's
record, its verdicts and re-checks in `VersionSlot.inputs`
([server-domain.md §1.5](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding));
the `InputsCoordinator` seam of
[§4.2](../../../../../docs/design/server-domain.md#42-seams) is planned, not
built. In code the word "binding" here means a handle's verdict, not a
materialization binding.

## The model

**Handle.** The name a read is bound by, per connection: `h` in
`conn.virtual('h')`, or the path `t` in `conn.table('t')`. A verdict is keyed
by `{connection, handle}`.

**Input contract** (`contract.ts`, `VersionContract`). For each input, the
columns the version depends on (Malloy type, number kind, native type) and,
for a table or `.sql()` read, the serialized schema Malloy compiled against.
**Inferred** at publish unless the author **declared** one (`::T`). One
capture, two forms: the machine form, plain data that crosses the
package-load worker, and the readable `contracts.malloy`. It records the
release that captured it (`capturedBy`, `release.ts`). Publisher never writes
either into the package: the store keeps it (`version_contracts`, through
`storage/`'s `VersionContractStore`), or a host keeps it at a
`contractLocation` (`contract_location.ts`) that every replica reads.
`schema_shape.ts` allowlists what a stored schema may hold, since a host
stores it; `contract_schemas.ts` (`ContractSchemas`) answers a compile's
schema fetches from it, only for exactly the read asked for, so a served
version compiles as it did at capture.

**Binding check** (`binding_check.ts`). After a version compiles, in the
package-load worker: an inferred contract is compared column by column with
the bound table's live schema (`uncached_schema_read.ts` reads past the
schema cache without writing it); a declared contract is checked by
compiling one check file (`check_file.ts`). It yields `LoadFinding`s (codes
in inputs.md Appendix A). The mode is `enforce` (an error finding refuses the
input) or `observe` (only reported), from the `refuseOnDrift` setting.

**Verdict** (`verdict.ts`, `InputVerdict`). One handle's binding: `bound` or
`refused`, with a reason (`provider`, `environment`, `refused`, `healed`,
...) and the findings that refused it. A check that could not finish never
heals a refusal and never refuses a bound handle. A host's verdict covers,
but keeps beneath it, a refusal this server's own check reached
(`coverVerdict`, `ownRefusalOf`).

**Binding record** (`binding_record.ts`). What a host pushes to a published
version: `{generation, handles}`. The generation is monotonic per version; a
push no newer than the one applied applies nothing. A handle's verdict is a
flag (refused or healed), applied with no reload and no recompile; a change
of target is refused with 400 (the re-path it needs is not built). Which
side decides is the version owner's `inputAuthority` (`versions/version_owner.ts`).

**Refusal** (`refusal.ts`). Whole-source: a query is refused when anything
it reads (its source, every source it extends or joins, a nest's or named
query's sources) reaches a refused handle. One walk over the compiled query
(`sourceIDsReached`, `relationsReached`) and one hook before the query runs
(`refusalOf`, called from `model_serving.ts`).

**Lifecycle.** Captured at publish (strict by default, the `strictPublish`
setting or a request's `strict`: an error finding rejects the version);
checked at every load; re-checked on a timer while a refusal a missing table
made stands, and when a query's warehouse rejection suggests drift
(`refusesAnyNew` decides whether a re-check found anything new); healed when a
check passes or a host's record says so. The state lives on the version
slot, written by `environment.ts` under that version's `versionSlot` lock
(SD-L3); verdicts are in memory only, retained only for the same content
hash (SD-I12). This directory holds no state of its own beyond
`verdict.ts`'s `WeakMap` of recorded verdicts and the test seams.

## Map

| File                      | Holds                                                                                     |
| ------------------------- | ----------------------------------------------------------------------------------------- |
| `contract.ts`             | `VersionContract`, `InputContract`, `buildContract`, `contractsMalloyText`, the type text |
| `contract_schemas.ts`     | `ContractSchemas`: a compile's schema answers from a stored contract                      |
| `schema_shape.ts`         | What a stored schema may hold (`schemaRefusal`, `defShape`). Pure, imports nothing        |
| `contract_location.ts`    | A host's `contractLocation`: which locations are allowed, and reading one                 |
| `release.ts`              | `currentRelease`: the release a contract records as its capturer                          |
| `binding_check.ts`        | The binding check, its findings and the `enforce`/`observe` mode                          |
| `check_file.ts`           | A declared contract's check file                                                          |
| `uncached_schema_read.ts` | The check's schema reads past a connection's cache. Imports nothing                       |
| `verdict.ts`              | `InputVerdict`, `BindingReason`, recorded and covered verdicts; a leaf                    |
| `binding_record.ts`       | `parseBindingRecord`, `recordVerdicts`: a host's pushed record                            |
| `refusal.ts`              | `verdictsOf`, `refusalOf`, `refusedSourcesOf`: the refusal provider                       |
| `inputs_metrics.ts`       | The check's and the refusal provider's metrics                                            |
| `testdata/release_skew/`  | Contracts captured by an earlier release, for the release-skew specs                      |

## Seams

- **Imports:** `governance/ir/column_reads` (the one IR reader, for which
  columns a source reads), `materialization/domain` (column contract, column
  diff, lossless widening, native synonyms), `materialization` (its entry, from
  `check_file.ts` and `contract_location.ts`), `malloy_text.ts`, `azure_blob`
  and `package_sources/https_fetch` (reading a contract location), `settings`,
  `api` types, `telemetry`.
- **Imported by:** `environment.ts` (capture, records, re-checks, the
  version slot's input state), `package.ts` (the check on load),
  `model_serving.ts` (refusal before a query), `model.ts` (the verdict type),
  `extracts/extract_binding.ts` (the check's uncached reads),
  `versions/version_service.ts` (a manifest bind's binding record),
  `version_slot.ts` (`InputVerdict`), `environment_store.ts` (metrics).
- **Rules:** `verdict.ts` imports nothing of this directory, so the slot can
  import it; `schema_shape.ts` and `uncached_schema_read.ts` import nothing.
  The pure modules (`contract.ts`, `binding_record.ts`, `refusal.ts`,
  `schema_shape.ts`, `contract_schemas.ts`) read only what they are handed.
