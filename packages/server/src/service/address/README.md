# address

## Purpose

The server's hash primitives, and the names and addresses derived with them
that must stay stable across releases: a stored table's text address
(`publisher-stored/1`), a connection's stored identity (`storedIdentity/1`),
an extract's physical table name, a column contract's digest, and the keys of
saved compiled models. The design
of record is [`docs/addressing-design.md`](../../../../../docs/addressing-design.md);
the hashing rules are [`docs/design/hashing.md`](../../../../../docs/design/hashing.md).

Each module is pure and frozen. A change that would move an address is a new
scheme or a new version constant (an epoch bump), never an edit in place.

It does not gather the inputs, plan tables or build them. The plan computes
each planned table's address from here in
`service/materialization/plan/text_addresses.ts`, and the package supplies the
inputs that need I/O through `service/package/stored_address_port.ts`. Extract
naming is called from `service/extracts/extract_binding.ts`
([`service/extracts/`](../extracts/README.md)).

## Interface

**Public files:** every file (an open library).

- [`digest.ts`](./digest.ts): `sha256Hex`, `sha256Bytes`, `sha256Stream`,
  `canonicalJson`, `digest([schemeTag, ...parts])`, `short`, and the
  `FileEntry` type. The one hash function and canonical encoding for the
  whole server. Imported across `service/` (connections, duckdb, extracts,
  inputs, materialization, package, versions and others), `retrieval/`,
  `storage/`, `controller/` and `routes/`.
- [`stored_address.ts`](./stored_address.ts): `storedTextAddress`,
  `storedTextKey`, `upstreamFold`, `STORED_ADDRESS_SCHEME`, `DIALECT_EPOCHS`.
  Called by `service/materialization/` (plan, run, simulated build) and
  `service/extracts/extract_scan.ts`.
- [`stored_facts.ts`](./stored_facts.ts): `StoredTableFacts` and
  `storedAddressOfFacts`, a stored table's address from what was recorded of its
  version, with no plan. Called by `materialization/plan/text_addresses.ts`.
- [`stored_identity.ts`](./stored_identity.ts): `storedIdentity`,
  `STORED_IDENTITY_VERSION`, `DIGEST_IDENTITY_PREFIX`, `UnknownConnectionKeys`.
  Called by `service/package/` (`package.ts`, `stored_address_port.ts`,
  `load/package_load_pool.ts`).
- [`connection_identity.ts`](./connection_identity.ts): `connectionIdentity`,
  where a connection points and who logs in, as one digest; `destinationPlace`
  and `sameDestination`, which settings make a storage destination the same
  one; `buildPlaceDigest`, where a build wrote its files, as one digest. `service/environment/environment.ts` calls `sameDestination` to refuse
  the move of a destination in use; nothing calls `connectionIdentity` yet.
- [`input_key.ts`](./input_key.ts): `inputKey`, the key of a model's input in
  the store. Called by `service/inputs/observations.ts`.
- [`source_column_reads.ts`](./source_column_reads.ts): `sourceColumnReads`,
  the upstream columns one compiled source reads. The IR walk is passed in
  (`SourceReadWalker`), so this module imports nothing above it. Called by
  `materialization/plan/text_addresses.ts`.
- [`annotation_key_classes.ts`](./annotation_key_classes.ts):
  `materializeContent` and the key-class tables for `#(materialize)`,
  `#@ persist` and `#(rollup)`. Called by `materialization/plan/text_addresses.ts`.
- [`extract_name.ts`](./extract_name.ts): `extractPhysicalName`
  (`<target>__x<16 hex>`). Called by `service/extracts/extract_binding.ts`.
- [`contract_digest.ts`](./contract_digest.ts): `contractDigest`, recorded
  per upstream as `builtFrom[].contractDigest`. Called by
  `materialization/run/run_instructions.ts`.
- [`compiled_model_key.ts`](./compiled_model_key.ts): `compiledModelKey`,
  `compileInputsHash`, `compiledVersionKey` and `servedRevisionKey`, the keys of
  saved compiled models ([`service/compile/saves/`](../compile/saves/README.md)).
  Called by that directory and by `service/start/`.
- [`compiler_output.ts`](./compiler_output.ts): `COMPILER_OUTPUT`, the release's
  own part in those keys: the digest of `compiler_output.json`, which names the
  versions, the patches and the changes that shape a compiled model.
  `VERSION_OUTPUT` is the release's part in a version's key: that, and what the
  same file says of the plan of stored tables. `WRITTEN_OUTPUT` is its part in the
  key of a model that Publisher writes over stored tables.
- [`address_spelling.ts`](./address_spelling.ts): `addressSpelling`, the one
  speller of a native type in every persisted hash.

The directory has no entry in `MODULE_PUBLIC`
([`module_public.mjs`](../../../module_public.mjs)).

## Domain model

- **Stored text address** (`StoredAddressInput` → 64 hex characters): a hash
  of what a table's rows are made of. Inputs are the scheme, environment and
  package names, the connection's name and stored identity, the text
  (`StoredText`: kind, body, ancestors, aliases and the rest), the table fold,
  the upstream fold (`UpstreamColumns`), package files (`PackageFileInput`),
  and a dialect epoch when it is not the default. The header of
  `stored_address.ts` lists what is hashed and what is not.
- **Stored table facts** (`StoredTableFacts`): what a stored text address reads
  of one package version, as JSON. The connection's identity, the environment and
  package names and the table fold are not in it: the caller passes today's.
- **Stored identity**: a connection's principal-free identity. Each
  `Connection` field has a class (`FieldClass`: `identity`, `session`,
  `principal`, `cost`, `metadata`, `secret`) in
  [`connection_classes.ts`](./connection_classes.ts); only `identity` and
  `session` are hashed (`HASHED_CLASSES`). Fields at their default
  ([`connection_defaults.ts`](./connection_defaults.ts),
  `connectionDefaults/1`) are dropped. A key the schema does not class is
  dropped and logged once. A connection with no identity of its own is
  identified by its driver's secret-free digest, prefixed `digest:`.
- **Connection identity** (`connectionIdentity/1`): the stored identity's fields
  and those that name the login (`principal`), as a digest. Never a secret or
  a key's id. Where only a secret says who logs in, or the stored identity is
  a `digest:` one, it holds in one process alone and is not stored.
- **Annotation key class** (`AnnotationKeyClass`: `content`, `placement`,
  `non-content`): which annotation keys an address reads. Only `content` keys
  are hashed (`MaterializeContent`).
- **Source column read** (`SourceColumnRead`): one input (`ReadKind`:
  `table`, `virtual`, `sql`) and the sorted columns read, or `all`.
- **Extract name input** (`ExtractNameInput`): the declaration, connection
  identities and package files an extract's table name hashes.
- **Version constants**: `addressSpelling/1`, `connectionDefaults/1`,
  `storedIdentity/1`, `connectionIdentity/1`, `publisher-build-place/1`,
  `publisher-stored/1`, `publisher-extract/1` (private to `extract_name.ts`), and `DIALECT_EPOCHS`.

## Architecture

- `digest.ts` is a leaf that imports only `crypto`. Lint rule R20 in
  [`eslint.config.mjs`](../../../eslint.config.mjs) keeps it that way, so
  every layer may import it.
- The other modules import only each other, plus `stored_identity.ts`'s
  imports of the API types and `pg-connection-string`. What they need from
  above (a logger port, the driver's digest, the IR walker) is passed in.
- No I/O, no locks, no persistence. The callers persist the results (plan
  entries, build records, extract bindings).
- Guards:
   - `address_guards.spec.ts` checks that only this directory builds an
     extract or text address and hashes through `digest.ts`.
   - `text_address_mutation.spec.ts` checks which edits move an address and
     which do not.
   - `connection_classes.spec.ts` and `annotation_key_classes.spec.ts` fail
     when the schema or a route gains an unclassed key.
   - Goldens in `packages/server/tests/goldens/address/` pin the spelling, the
     stored identities and the column reads.
   - `compiler_output.spec.ts` fails while `compiler_output.json` differs from
     the installed versions, our patches, or what is saved of a few fixed texts.
     The file states one release, not one machine: an npm install of the server
     can bring a newer `luxon` or `lodash`, which Malloy asks for by range, and
     the digest stays. `compile/saves/stored_tables.spec.ts` fails while it differs
     from what is planned of a few fixed packages, and `written_saves.spec.ts` beside
     it from what is written over their stored tables. A change of the plan that this
     does not show needs a sentence in `planChanges`, or versions already planned
     keep the old plan.
   - `scripts/address_golden_rule.ts` (with `address_golden_rule.spec.ts`)
     makes a pull request that changes a build golden say whether addresses
     follow.

## Where to start reading

1. [`digest.ts`](./digest.ts)
2. [`stored_address.ts`](./stored_address.ts)
3. [`stored_identity.ts`](./stored_identity.ts), with
   [`connection_classes.ts`](./connection_classes.ts)
4. [`extract_name.ts`](./extract_name.ts)
