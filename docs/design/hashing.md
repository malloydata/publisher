<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Hashing in the server

> **Status: implemented (0.28.0).** The primitives, the pins and the ratchet are in the server. The one
> live-spelling exception, `contractDigest`, moved onto `addressSpelling/1` with the 0.28.0 address flip, which
> removed its entry: no hash spells a type with a live speller.

Every derived hash, digest and identity in Publisher's server is built from five primitives. This document names
them, gives the one canonical encoding, says which hash composes from which primitive, and lists the hashes that
deliberately keep a preimage of their own, each with its reason. `packages/server/src/hash_ratchet.spec.ts`
enforces it.

Paths below are under `packages/server/src/`, except `tests/goldens/`, which is under `packages/server/`.

## The rule for a new hash

**Compose it from the primitives.**

- A structured identity is `digest([schemeTag, ...parts])`, cut with `short(hex, n)` when it goes into a name.
- A file or a text is `sha256Hex(bytes)`.
- A file entry is `[path, size, sha256hex]`.

**An exception** is a hash that needs its own hash call, its own canonical encoder, or a preimage framed by hand,
such as NUL-joined parts or `JSON.stringify` of an object. It needs three things:

- an entry in the right list in `hash_ratchet.spec.ts`, with its reason;
- a one-line comment at its site saying why it keeps its shape;
- a row in [the exception table](#deliberate-exceptions) below.

The ratchet's counts only shrink. A hash that moves onto the primitives lowers its entry in the same change.

**A value that is persisted, sent on the wire, or part of a name never changes in a refactor.** Pin it before you
move it. `hash_pins.spec.ts` pins today's value of the hashes it lists; the stored-identity golden
(`tests/goldens/address/stored_identity.json`), the hashed-names golden (`testdata/domain_hashed_names.golden.json`),
the extract-name pins and the skill-digest fixtures pin more. Some hashes that moved onto the primitives have no
literal pin yet (among them the `extract:` connection digest, `decisionDigest`, the value-read keys, `sourceSummaryInputsDigest`, `inline_uniqueness`'s check digest, the lockdown directory digest, `catalog_admin`'s keys, and `manifest_loader.ts`'s manifest digest); each was checked value-identical by reading the old and new
code. Pin one before changing the code that computes it. A change that moves a persisted, sent or named value is a
scheme bump, never a cleanup.

## The five primitives

### 1. One hash function and one canonical encoding: `service/address/digest.ts`

| Primitive               | What it is                                                                                                                       |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `sha256Hex(value)`      | sha256 of bytes (a string as UTF-8), lowercase hex.                                                                              |
| `sha256Bytes(value)`    | The same digest as 32 raw bytes, for a constant-time compare or a base64 key.                                                    |
| `sha256Stream()`        | The same hash fed in parts (`update(part)`, then `hex()`): its value is the hash of the parts concatenated. For a file streamed. |
| `canonicalJson(value)`  | The one canonical encoding (below).                                                                                              |
| `digest([scheme, ...])` | `sha256Hex(canonicalJson(preimage))`, 64 hex characters. The preimage opens with its scheme tag (`publisher-stored/1`).          |
| `short(hex, n)`         | The first `n` characters, for a name.                                                                                            |

The module is a leaf: it imports only `crypto`, so every layer may hash with it. The import-direction rules allow it
from `materialization/domain/` and `materialization/reads/`, which import almost nothing else.

**The canonical encoding**, `canonicalJson`, is `JSON.stringify` with every object's keys sorted:

- **Key order.** By UTF-16 code unit (`a < b`), never by locale, at every depth. An object is rebuilt in that
  order, so, as with any JavaScript object, integer-like keys (`"9"`, `"10"`) come first in ascending numeric
  order.
- **Separators.** `JSON.stringify`'s: no whitespace, `,` between items, `:` between key and value.
- **Values.** `JSON.stringify`'s encoding of strings, numbers and literals. A `toJSON` is honoured, so a `Date`
  is its ISO string. An undefined object value is dropped; an undefined array element is `null`. A value with no
  JSON text at all (`undefined` at the top) is `"null"`.
- **Arrays** keep their order.
- **Text** is hashed as UTF-8.

On a value made of arrays and primitives alone it equals `JSON.stringify`, so every hash whose preimage was a
JSON array keeps its bytes. `digest.spec.ts` keeps each encoder it replaced as an oracle and checks equality on
plain data.

Malloy's `makeDigest` (`len:part` joined by `/`) stays Malloy's. It is the compiler key's contract, BuildID's.

### 2. The per-version file manifest: `versions/package_content_hash.ts`, `versions/version_file_hashes.ts`

`hashPackageTreeWithFiles` reads every file of a version once, at publish. One pass gives two values:

- `contentHash`, its own framed stream (an exception, below);
- the manifest, `path → {size, sha256}`, with each file that cannot be named by its content refused by path.

A file entry is `[path, size, sha256hex]`, exactly as an extract names a package file (`packageFilesIdentity`,
`extracts/extract_binding.ts`). `selectFiles(manifest, pattern)` answers a path, glob or directory read with the
entries it covers, sorted, through the extract's `globRe`.

**Composed from it:**

- the stored address's package files;
- the extract's package-file identity;
- `package-data-files/1` (`dataFilesDigest`), the version's files other than model text and `publisher.json`, which a stored
  value read's key carries for a source over the package's own connection;
- the skill catalog's per-file `sha256:` digests (the same sha256 of the same bytes).

### 3. The connection's stored identity: `storedIdentity/1`, `service/address/stored_identity.ts`

The data-locating and session fields of a connection's config, normalized and with defaults dropped, as
canonical JSON. A connection with neither carries `digest:` followed by the driver's secret-free digest, read
before any host fingerprint replaces it. It is frozen; the golden pins it.

There are five notions of "which data this connection reaches". Each one either reduces to `storedIdentity/1`
or must stay:

| Identity                                                                                                                                               | Where                                                                                            | Verdict                                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The stored identity                                                                                                                                    | `address/stored_identity.ts`                                                                     | **The primitive.** The stored address folds it, per connection.                                                                                                                                                             |
| The driver's secret-free digest (`driverDigestOf`)                                                                                                     | `secret_free_digest.ts`                                                                          | **Reduces:** it is the `digest:` fallback inside `storedIdentity/1`.                                                                                                                                                        |
| The driver digest (`getDigest()`), the secret-free digest, the proxied-Postgres and DuckLake digests, the extract-bound connection's `extract:` digest | Malloy's `db-*` drivers, `secret_free_digest.ts`, `connection.ts`, `extracts/extract_binding.ts` | **Stays.** They feed `getDigest()`, which Malloy's BuildID reads (`makeDigest(connDigest, sql)`): the compiler's contract, not ours.                                                                                        |
| The host fingerprint (`applyConnectionFingerprint`)                                                                                                    | `connection.ts`                                                                                  | **Stays,** as an opaque host token that replaces `getDigest()` for the compiler key only. No address reads it.                                                                                                              |
| The extract's connection identity (`connectionIdentityOf`, `urlIdentity`)                                                                              | `extracts/extract_connection_identity.ts`, `extracts/extract_url_identity.ts`                    | **Stays frozen,** so an extract's name stays byte-identical. It is a projection of the same fields; it reduces to `storedIdentity/1` only under a new extract scheme (`publisher-extract/2`), which rebuilds every extract. |

The value-read cache key (`connectionsDigest`, `retrieval/index/values_index.ts`) hashes every connection in the
environment. It is a cache key, not an identity; moving it to per-connection stored identities costs one re-read,
and is listed under [exceptions](#deliberate-exceptions) until then.

### 4. The source text closure: `storedDeclarationTexts`, `extracts/extract_scan.ts`

A declaration's text, without its own name, and each ancestor's `[name, canonical text]`, reached through extends,
joins, `import` renames, named-query heads, `%{}` and `.sql()` text and `given:` declarations. Also the givens it
reads and its compiler flags. A rollup adds its grain and measures as the plan parsed them.

One walk serves both:

- the extract address (`publisher-extract/1`, `address/extract_name.ts`);
- the stored text address (`publisher-stored/1`, `address/stored_address.ts`).

Nothing else hashes model text structurally. A file's text sha (`sha256Hex(text)`) is a different thing, the
record of what a compile read.

### 5. The frozen type spelling: `addressSpelling/1`, `service/address/address_spelling.ts`

How a stored address spells an upstream column's native type, so a release that only respells a type moves no
address. A frozen, self-contained copy; it changes only by a deliberate version bump.

There are four type spellers. None of the other three can fold into it without a value change:

| Speller                           | Where                                                                    | Verdict                                                                                                                                                                                                   |
| --------------------------------- | ------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `addressSpelling/1`               | `address/address_spelling.ts`                                            | **The primitive.** The stored text address's upstream fold.                                                                                                                                               |
| `spelledNative`                   | `materialization/domain/native_type.ts`                                  | **Stays until the flip.** Today's upstream fold (`upstreamSchemaFold`) uses it, and the flip deletes that fold.                                                                                           |
| `spelledType` / `releaseSpelling` | `materialization/domain/column_contract.ts`, `domain/native_synonyms.ts` | **Stays, value unchanged.** It is live: contracts extend it within a release. Manifest entries store its value. `contractDigest` no longer uses it: it moved onto `addressSpelling/1` at the 0.28.0 flip. |
| The raw type text                 | `retrieval/index/schema_index.ts` (`schemaFingerprint`)                  | **Stays.** It is an embedding cache key, not an identity.                                                                                                                                                 |

## Which hash composes from which primitive

Value unchanged in every row that is persisted, sent or part of a name. One in-memory key can differ: the
`get_context` page key orders integer-like keys (a given or filter parameter named `9` or `10`) numerically, as
`JSON.stringify` does, where the old encoder ordered them as text; the key lives only in a TTL-bound map, so the
worst case is one miss. "Own framing" means the hash keeps a preimage of its own, through the primitives'
hash function, and is listed under [exceptions](#deliberate-exceptions).

| Hash                                                                                                             | Composes from                                      |
| ---------------------------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| Stored text address, `publisher-stored/1` (`address/stored_address.ts`)                                          | `digest`, over primitives 2 to 5                   |
| Extract address, `publisher-extract/1` (`address/extract_name.ts`)                                               | `short(digest, 16)`, over primitives 2 and 4       |
| Readable table name, `publisher-table/1` (`materialization/domain/table_name.ts`)                                | `short(digest, 8)`                                 |
| Stored identity, `storedIdentity/1`                                                                              | `canonicalJson`                                    |
| Connection identity, `connectionIdentity/1` (`address/connection_identity.ts`)                                   | `digest`, over primitive 3's fields and the login  |
| Destination place, `destinationPlace/1` (`address/connection_identity.ts`)                                       | `digest`, over `canonicalJson` of its settings     |
| Build place, `publisher-build-place/1` (`address/connection_identity.ts`)                                        | `digest`, over the files path and its store        |
| Input key, `inputKey/1` (`address/input_key.ts`)                                                                 | `digest`                                           |
| Contract row guard, `publisher-contract-row/1` (`address/contract_row_guard.ts`)                                 | `digest`                                           |
| A whole contract's `contract_hash` (`storage/duckdb/VersionContractRepository.ts`)                               | `sha256Hex(text)`                                  |
| `sourceContentSha` (`package_revision.ts`)                                                                       | `sha256Stream`, own framing                        |
| The skill catalog's per-file digests, the bundled skills' digests                                                | `sha256Hex(bytes)` with `sha256:`                  |
| Skill set `digest`, workflow `definitionSha`, the manifest declaration sha (`canonicalSha`)                      | `sha256Hex(canonicalJson(...))`, no scheme tag     |
| `contractDigest` (`address/contract_digest.ts`)                                                                  | `short(sha256Hex(canonicalJson(...)), 32)`         |
| A saved compiled model's key, `publisher-compiled-model/1` (`address/compiled_model_key.ts`)                     | `digest`                                           |
| What the release adds to those keys, `publisher-compiler-output/1`, `publisher-version-output/1` and `publisher-written-output/1` (`address/compiler_output.ts`)                | `digest`                                           |
| A version's inputs hash, `publisher-compile-inputs/1`, and key, `publisher-compiled-version/1` (the same module) | `digest`, the key over primitive 2                 |
| `publisher-served-revision/1` (the same module); nothing sends it yet                                            | `digest`                                           |
| What a bind asks a database about its strings, `stringQuestion/1` (`materialization/serve/string_answers.ts`); in memory only | `digest` |
| LoadFinding `id` (`inputs/binding_check.ts`)                                                                     | `short(sha256Hex(canonicalJson(...)), 16)`         |
| Extract-bound connection digest, `extract:` (`extracts/extract_binding.ts`)                                      | `short(sha256Hex(canonicalJson(...)), 32)`         |
| Extract package files (`packageFilesIdentity`, `hashOf`)                                                         | `sha256Stream`, file entries                       |
| Extract text digests, the extract scan's decision digest                                                         | `sha256Hex`, `canonicalJson`                       |
| Model and notebook text shas (`fileTextDigests`, `notebookShas`), and their re-checks (`utils.ts`, `package.ts`) | `sha256Hex(text)`                                  |
| Report `expectedHash` (`controller/report.controller.ts`)                                                        | `sha256Hex(text)`                                  |
| Index fingerprint (`entities/dim_index_entity_id.ts`)                                                            | `sha256Hex(compiledSql)`                           |
| Manifest `digest` (`materialization/run/manifest_loader.ts`)                                                     | `sha256Hex(bytes)`                                 |
| Manifest bind key, binding record digest (`environment.ts`)                                                      | `canonicalJson`, `sha256Hex`                       |
| Attachment digest (`connection.ts`), DuckDB setup identity (`duckdb_lockdown.ts`)                                | `canonicalJson`, `sha256Hex`                       |
| Storage destination and connection-settings compares, query-metadata compare, contract-inputs compare            | `canonicalJson`                                    |
| `Idempotency-Key` digest and catalog advisory-lock tags (`catalog_admin.ts`)                                     | `sha256Hex`, `short`                               |
| DuckDB share-scope digest, Postgres attach secret name, CA bundle file name, location temp directory             | `sha256Hex`, `short`                               |
| Azure attachment secret name (`connection.ts`)                                                                   | `short(sha256Hex(canonicalJson(...)), 12)`, a name |
| Prompt file hash (`package_retrieval_settings.ts`), LLM cache key (`retrieval/llm/llm_cache.ts`)                 | `sha256Hex`                                        |
| `get_context` page key (`retrieval/search/pages.ts`), value-read key (`readKeyOf`)                               | `sha256Hex(canonicalJson(...))`                    |
| `storage=` generated table name, `materializeTableName`                                                          | `short(sha256Hex(name))`, a name                   |
| The authorize-bypass secret compare (`authorize_bypass_header.ts`)                                               | `sha256Bytes`; not an identity                     |

## Deliberate exceptions

A hash on this list keeps its own shape. The reason is also a one-line comment at its site and an entry in
`hash_ratchet.spec.ts`.

**Their own hash call** (`HASH_CALLS`):

| Where                                  | Why                                                                                                                                                                                                                           |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `versions/package_content_hash.ts`     | `contentHash`: persisted in publisher.db (`package_versions`, `version_contracts`), on the wire, and compared on every re-publish. Its own `kind\0path\0size\0` stream, read in one pass with the manifest's per-file sha256. |
| `storage/migrations/file_checksums.ts` | Migration checksums, kept in publisher.db forever. The module depends on nothing a refactor could move.                                                                                                                       |

**Their own canonical encoder** (`CANONICAL_ENCODERS`), neither hashed:

| Where                                      | Why                                                                                  |
| ------------------------------------------ | ------------------------------------------------------------------------------------ |
| `filter_binding_guard.ts` (`strip`)        | Scrubs a filter's IR for comparison, sorting only a record literal's argument names. |
| `materialization/plan/materialize_plan.ts` | Scrubs locations from a field's IR and names what it reads, for comparison.          |

**A live type speller in a hash** (`LIVE_SPELLINGS`):

| Where    | Why                                                                                                                             |
| -------- | ------------------------------------------------------------------------------------------------------------------------------- |
| _(none)_ | `contractDigest` (now `address/contract_digest.ts`) moved onto `addressSpelling/1` at the 0.28.0 flip, which deleted its entry. |

**Their own framing** (`OWN_FRAMING`), through the primitives' hash function:

| Where                                                                            | Why                                                                                                                                                            |
| -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `package_revision.ts` (`sourceContentSha`)                                       | The reload receipt clients compare, NUL-framed.                                                                                                                |
| `service/governance/workload_shape.ts`                                           | The workload log groups by it; its JSON is in the order it is built.                                                                                           |
| `materialization/plan/rollup_plan.ts`                                            | It names a rollup table, NUL-framed.                                                                                                                           |
| `duckdb_lockdown.ts`                                                             | It names directories on disk, NUL-framed.                                                                                                                      |
| `materialization/run/inline_uniqueness.ts`                                       | A run's metadata stores it, NUL-framed.                                                                                                                        |
| `catalog_admin.ts`                                                               | A Postgres advisory-lock tag (`arrive:<key>:<digest>`).                                                                                                        |
| `postgres_conninfo.ts`                                                           | The CA bundle's own text, naming its temp file.                                                                                                                |
| `retrieval/index/source_summaries.ts`, `retrieval/llm/prompts/source_summary.ts` | What a stored summary was made from, NUL- and line-framed. Its row's key is `address/derived_keys.ts`'s.                                                                                                               |
| `retrieval/index/schema_index.ts`                                                | The stored embedding cache's key.                                                                                                                              |
| `retrieval/index/values_index.ts`                                                | A stored value read's key, in the order the environment lists its connections.                                                                                 |
| `retrieval/model/catalog.ts`                                                     | A stored value read's key; the replacer of each part scrubs what moves on every compile.                                                                                    |
| `configured_publish_retry.ts`                                                    | A stat fingerprint (path, size, mtime), not an identity.                                                                                                       |
| `materialization/reads/stored_upstream.ts`                                       | A per-process memo key over the IR as Malloy built it.                                                                                                         |
| `materialization/serve/served_copy_serve.ts`                                     | A per-process failure memo key.                                                                                                                                |
| `model_annotation_findings.ts`                                                   | A per-process memo key.                                                                                                                                        |
| `service/package/load/package_load_worker.ts`                                    | Render-tag results as Malloy returns them, compared within one load.                                                                                           |
| `retrieval/index/vectors.ts`                                                     | The stored embedding cache's key (`content_hash`), framed by hand and hashed through `llm_cache`'s `sha256` wrapper, so the ratchet does not count it (below). |

**Documented preimages**, composed from the primitives but frozen in their shape:

- the skill set `digest` and the workflow `definitionSha`, whose preimages `docs/packages.md` documents with no
  scheme tag;
- the LoadFinding `id`, documented in `docs/inputs.md`;
- the index fingerprint, which the host recomputes;
- the report `expectedHash`, which a client computes;
- the extract address and the readable table name, which name warehouse tables (the control plane matches the
  extract's name by pattern);
- the `extract:` connection digest, which feeds Malloy's BuildID.

**Malloy's**, not ours: BuildID (`makeDigest(connDigest, sql)`), `sourceID` (`name@url`) and `modelID`. The
connection digests that feed BuildID stay `makeDigest`.

**Minted, not derived:** the boot id, event ids, statement ids, the server id, build nonces and
`correlationId` are random and not hashes. `servedRevision` was one of them before 0.31.0; it is now derived from the
version's key and the digest of its bound tables, so equal content behind equal tables has one value.

## What the ratchet counts

`hash_ratchet.spec.ts` reads the server's non-test sources (specs and `test_helpers/` aside) with the TypeScript
parser and counts four shapes per file, outside `service/address/digest.ts`:

- **a hash call:** any call of `createHash` or `createHmac`, by any route (imported, renamed, required); any call of
  a hasher `crypto` exports (the one-shot `hash`, `subtle.digest`, `webcrypto.subtle`) however it was imported,
  required, renamed, destructured or held in a `const`, or off the global `crypto` (`globalThis.crypto` too); and any Bun hasher, called or constructed (`Bun.hash`,
  `Bun.CryptoHasher` and its static `hash`, `Bun.SHA256` and the other `Bun.SHA*` and `Bun.MD*` classes);
- **a canonical-JSON encoder:** a `JSON.stringify` whose replacer, inline or a function named in the same file,
  sorts an object's keys (`sort` or `toSorted`), or a function that sorts an object's keys and recurses into the
  values;
- **a hash input framed by hand:** `sha256Hex`, `sha256Bytes` or a `sha256Stream`'s `update` given a
  `JSON.stringify`, a template, a string literal, a `+` or a `.join(...)`, directly or through a `const` in the
  same function;
- **a live type speller in a hash:** `spelledType`, `spelledNative`, `spelledNativeType` or `releaseSpelling` called
  in a function that also hashes with a primitive.

A new site, or one more in a listed file, fails. A count that drops must be lowered in the same change. The lists'
totals are pinned too, the files they name (21) and the sites they allow (31): both only fall, so a file listed
anew must take another off.

What it does not count: a hash input framed by hand and passed through a wrapper (`llm_cache`'s `sha256`, which `retrieval/index/vectors.ts` uses), a primitive imported under another name,
framing built in a helper function, a parameter, or a `let` assigned after its declaration, element access (`crypto["createHash"]`), a `hash` or `subtle.digest` called off an inline `require` or `import()` of `crypto`, a third-party hash library, and anything outside `packages/server/src`. These
are reviewers' to catch; the ratchet keeps the common shapes from coming back.

`service/address/digest.ts` itself stays a leaf by an import-direction rule (R20 in
`packages/server/eslint.config.mjs`): it imports nothing from `src/`, which is what lets
`materialization/domain/` and `materialization/reads/` import it.
