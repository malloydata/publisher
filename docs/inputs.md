# Inputs: contracts, providers and one resolution order

> **Status: decided, and built in part.** The rule is stated in
> [bindings](design/bindings.md), with who owns each part and what is not built yet. 0.25.0 captures each published version's contract, compiles against
> it and checks its inputs (I1 to I6, I12, I14), and enforces it: an input whose check fails
> refuses the sources that read it (I7, I9, `refuseOnDrift`, on by default). Stored tables under
> the contract, the per-version push and I16's whole binding record (I8, I13, I16) ship in the same
> release; the push and the record carry refuse and heal flags, and a binding-target change waits
> on the re-path ([§3](#the-binding-record)). The
> rest is a design: every tag, code, route and event not named as built is a sketch until it is
> built. It is the one rule that the [testing design](testing-design.md), the
> [dbt roadmap](dbt-roadmap.md), [ingest](ingest-design.md) and [extracts](extracts.md) use for supplying a
> source's data, and for what happens when the data under a published version changes. Each of them
> cites this page rather than restating it. Where Publisher runs behind a host that places and
> reloads versions, this page says what Publisher does and what it asks of the host.

## 1. The rule and its terms

**The rule** ([bindings](design/bindings.md)). A model depends on contracts, not on tables. Every table a version reads is held to a
contract stored with the version, and the runtime binds every table explicitly. One resolver chooses
the relation behind each read; one check holds that relation to its contract. The model never
changes between a test, a dev environment and production. This is dependency injection, or ports
and adapters: depend on an abstraction, and supply the concrete thing at the boundary.

**What it buys.** Publishing is strict: a new version that does not fully load against the
databases as they are now is rejected on any error, with every finding; a warning never rejects
it ([§4](#4-the-binding-check), "Strict loads"). Once a version is accepted, it keeps
serving everything that still works. When a database changes under it, only the sources the change
breaks stop answering, each with an error that names the source, the finding and the fix. When the
database is put back, those sources serve again, with no republish and no reload.

| Change after publish | Before 0.25.0 | Since 0.25.0 |
| --- | --- | --- |
| A column a model reads is dropped | every file that reads it fails to compile, and the version stops serving or keeps an old model | only the sources on that table, and what depends on them, answer `409 SOURCE_REFUSED` |
| A column changes type | adopted silently | detected by the next check and refused (`load-type-field-mismatch`); a query the warehouse rejects with a type error starts that check. A widening warns (`load-type-field-widened`), as does a declared `number` over a bigint (`load-type-field-precision`) |
| A column nothing in the version depends on changes | unaffected, until an ad-hoc query names it | not drift: nothing happens |
| A column is added to a table or query the version reads | picked up by the next compile, if a source exposes it | outside the version's contract; reported as `load-input-columns-added` (info), naming the column: publish a new version to serve it |
| The column comes back | a republish | the source serves again on the next passing check. Publisher's own timer runs one (§4, "When it runs"): since 0.25.1 for a missing table, since 0.27.0 for a dropped or retyped column |
| An author's model | untouched | untouched: the contract is inferred and stored by Publisher, unless the author declares one |

**A word on "binding".** In this page "binding" is the runtime's choice of a relation for one read.
Publisher's `Binding` type and [materialization](materialization.md)'s "bound table" are another
thing: a stored table as serving sees it, which materialization owns
([two kinds of binding](design/bindings.md#two-kinds-of-binding)). What a
version reads is its **inputs**, and the read that lists them is `…/inputs` ([§7](#7-the-read)).

| Term | Meaning |
| --- | --- |
| **Handle** | the name a read is bound by, per connection: `h` in `conn.virtual('h')`, or the table path `t` in `conn.table('t')` |
| **Contract** | the fields and types a source requires of its table. **Declared** when the author wrote `::T`; otherwise **inferred** by Publisher at publish and stored in the version ([§2](#2-contracts)). The **binding contract** is the contract plus the freshness constraints of the source that reads it |
| **Input, output and column contract** | an **input contract** is this page's contract: what a source requires of a table it reads; unqualified, "contract" here means one. An **output contract** is what a build promises of the table it writes. A **column contract** ([materialization](materialization.md#the-column-contract-and-what-a-bind-checks)) is the columns a build recorded for a stored table, which a bind checks: an output contract. A **runtime contract** ([materialization architecture](materialization-architecture.md)) is an API shape, such as a plan entry or a manifest, not a table's contract |
| **Interface** | a declared contract written as a Malloy `type:`: fields and their Malloy types. A field may carry `#(column) compare=`. It never names a producer, a connection, a table or a refresh policy |
| **Injection point** | a source that names a handle and its contract: `source: orders is lake.virtual('shop.orders')::OrdersT`. Every `conn.table('t')` is one too, with handle `t` |
| **Provider** | what supplies a relation for a handle: a test fixture, the package's own `#(pipeline)` (`dlt=` or `dbt=`) or `#(extract) into=`, an environment binding, the runtime default, or the refusal provider ([§3](#3-resolution-and-binding)) |
| **Binding record** | one row per `{version, handle}`: provider, target, reason and time |
| **Refusal provider** | a provider that is not a table. A handle bound to it answers "refused, with this finding", and no statement reaches the warehouse |
| **Drift** | a bound table that no longer satisfies its binding contract |
| **Stored table or extract** | a table Publisher builds for a source: a `#(materialize)` table or a rollup, or an extract's generation. [Extracts](extracts.md) keeps "stored table" for the first two; this page says "stored table or extract" where it means all three |
| **Curated package** | a package with an `index.malloy`, whose exports are the only sources readers see |
| **Served copy** | a stored table Publisher serves in place of its source, bound under a reserved handle |
| **Degraded** | an accepted version with at least one refused source, still serving the rest |
| **Pin-time flag** | a per-handle "refused" mark a query reads when it is pinned to a version, changed without a recompile |

**Interfaces carry no producer.** Two dlt sources, a dbt model and a fixture can each implement one
`ChargesT`, so the type names none of them. Shared types live in the package's authored contracts
files, one per connection, `contracts/<connection>.malloy`: types only, each named `<Relation>T`,
with no connection and no table, which providers and readers both import (the layout
[semantic-interop](semantic-interop.md#3-every-import-emits-contracts) decides for every importer
and for hand-written models). These authored files are not the version's stored `contracts.malloy`,
the contract Publisher captures or infers at publish and keeps with the version, outside the
package ([§2](#2-contracts)). A contracts package shared across packages would be a cross-package
reference, which is on ice ([§9](#9-decided-and-open), item 3).

```malloy
// contracts/shop.malloy: every type the package reads on connection `shop`
##! experimental.virtual_source
type: OrdersT is {
  order_id :: string,
  order_total :: number,
  quantity :: number,
  ordered_at :: timestamp,
  region :: string
}
```

```malloy
// orders.malloy
##! experimental.virtual_source
import "contracts/shop.malloy"

#(pipeline) dbt="model.jaffle_shop.orders"
source: orders is shop.table('main.orders')::OrdersT extend {
  primary_key: order_id
  measure: revenue is order_total.sum()
}
```

The injection point reads through the type with `conn.table('…')::T`. For a dbt node, the literal
virtual form, `shop.virtual('model.jaffle_shop.orders')::OrdersT`, replaces it once the literal
virtual form's prerequisites hold (the dbt roadmap's
[`virtual_source` assumption](dbt-roadmap.md#the-virtual_source-assumption)); a plain table read keeps `conn.table('…')::T`
([§2](#2-contracts)).

One handle's life, in time order:

```
publish, then load ──▶ bound ──check fails──▶ refused ──check passes──▶ bound (no reload)
                         │
                         ├─ its stored table past the freshness bound ──▶ that table unbound
                         │     (load-table-expired); the source answers per §5: live or refused
                         ├─ an environment admin rebinds it ──▶ bound to the new target (recompile)
                         └─ republish ──▶ a new version, with a new contract
```

Staleness is not a handle state: a built table served past its window is marked stale on the
serve verdict, and its handle stays bound.

## 2. Contracts

**Every table read has a contract.** Every `conn.table('t')` is an input whose handle is the table
path `t`, with a contract: the type the author declared (`conn.table('t')::T`), or one Publisher
infers at publish. A `conn.virtual('<handle>')::T` injection point is the same thing with a handle
that is not a table path. There is no `virtual()` spelling for a plain table read: writing
`virtual()::T` for one waits for Malloy's number kinds
([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216),
[malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)). A declared contract is
`T` as written, even when it lists more columns than the model reads.

**An inferred contract covers what the version depends on.** At publish, in the load worker,
Publisher compiles the version against the live tables (the only compile of a served version that
fetches live schemas), then reads which columns it depends on:

- the columns the model text references: dimensions, measures, filters, join keys,
  `primary_key`, views, named queries, and the columns builds read;
- the columns each gate reads (`#(authorize)`, `#(access_filter)`), each gate compiled as a
  synthetic `where:` so its columns enter the contract precisely;
- the columns an exported source exposes after `accept:` and `except:`, since an ad-hoc query can
  use any of them. In a curated package only the exports of `index.malloy` count, and a source it
  does not export contributes only what exported things reach through it;
- the columns builds (`#(materialize)`, rollups, extracts) read from their origin.

The contract holds those columns, in the names and case the connection reports, each with its
Malloy type (number kind included: integer, float or bigint) and its **native type**
(`DECIMAL(18,2)`, `BIGINT`), since Malloy has no decimal kind and no raw type on an ordinary column.
A column outside the contract can be added, dropped or retyped without effect on what is served;
an added one is reported, as `load-input-columns-added` ([§6](#6-drift-and-recovery)).

**Two cases are opaque.** A `.sql()` source gets a whole-output input contract: its SQL's output columns
as of publish. Columns that the text uses but does not return, in a `WHERE` or a join say, are not
watched. If one changes type, the source can answer other rows and nothing reports it
([#3243](https://github.com/malloydata/publisher/issues/3243)). Cast such columns in the text. The
check compares the Malloy types of the output, not the database types, so a decimal column that
becomes a double is not reported ([#3244](https://github.com/malloydata/publisher/issues/3244)).
A table read through raw SQL expressions or a `%{}` embed widens to all of its
columns.

**One capture, stored twice.** The version stores the contract as a generated Malloy file,
`contracts.malloy`, with one `type:` per handle. It is the version's stored contract, kept with
the version outside the package, and is distinct from the authored `contracts/<connection>.malloy`
files in the package ([§1](#1-the-rule-and-its-terms)). Authors see it in the dry run and on the version,
and can copy it into their model to declare it. Where the type text loses information, a comment
says so (`id :: number  // bigint`, `amount :: number  // DECIMAL(18,2)`). Beside it, the version
stores the machine form, Malloy's serialized table schema with number kinds and native types, which
Publisher compiles and checks against. When #3216 and #3330 land, the Malloy file carries
everything and the machine form goes. Authors' files are never edited. The publish and its dry run
return the contracts as `inferredContracts` (handle, columns, types, kinds), never as findings.

**It also holds the build plan's column types** (0.30.0). The machine form's optional
`upstreamSchemas` is what the catalog said of each table the version's build plan reads: the native
types the stored tables' addresses are made from. Every plan of the version takes them from there: a
load's, one derived again after a connection edit or a bind, and a run's own. So a column widened
after the publish moves no address, and a run builds the table the server reads. An incremental
table over a retyped column is rebuilt in full ([materialization](materialization.md)). A read that
failed is never stored, nor is an earlier reading of the table in its place: the publish succeeds with
the package warning `upstream-types-unread`, which names each such table, and a stored table built
from one may be rebuilt once when a later load reads its types. A contract with no `upstreamSchemas`, or with a column whose native type its
capture could not read, is completed once: the next load on 0.30.0 reads what is missing, and
standalone, Publisher stores it. What a contract holds is never changed, and a table the load found
drifted lends its columns no type. A host's contract is completed only by its host: until it names one with
`upstreamSchemas`, each load reads the build plan's types live. Releases before 0.30.0 ignore the
field, and two contracts are compared on `inputs` alone.

**Where a contract lives.** The strict load that captures a contract returns it, in both forms: the
`contracts.malloy` text and the machine form. Publisher never writes either into the package format.

- **Behind a host,** the host stores the contract as a per-version artifact beside
  `manifestLocation`, and sends its location as `contractLocation` on the placement body, on every
  placement, bind and reload. A worker reads the contract from there in place of inferring one, so
  every replica checks against the same capture. On main a placement reads its content only from
  `location`, into the worker's own root, and nothing is written back, so a contract captured on
  one worker reaches no other replica. The placement body carries no bindings yet, so a new
  replica compiles every environment-bound handle against the runtime default until the binding
  push (I13) reaches it; I16 ([Appendix D](#appendix-d-publisher-work-and-malloy-asks)) adds the
  version's environment-binding targets beside `contractLocation`.
  A placement that names the host's build manifest (`manifestLocation`) and no
  `contractLocation` is the host's from the start: it compiles live, unchecked, and captures and
  keeps no contract of its own, as a restart of a host-owned version does, until the host runs its
  capture load and names the contract it returns. A host's version is held only to the contract its
  host keeps: a contract this server captured for it (as 0.25.x did on a host's cold placement) is
  not read. Either way every load of it (a placement, a reload, a load after an eviction, a
  restart) reports the warning `load-contract-absent` on `/status`, `detail.reason` `no_location`
  or `capture_set_aside`, until the host names a `contractLocation`. A manifest bind, or a
  placement of a version already published, that names no `contractLocation`, on a version whose
  copy is held to a contract this server captured (one published standalone, then bound), makes
  it the host's at once on the replica it reaches: it loads the version again, live, and serves
  that copy, so `capture_set_aside` is reported when it answers, and it takes as long as a
  package load. The stored capture is kept. A load that fails there (refused for memory, a model
  that no longer compiles) leaves the copy bound in place, held to the capture until its next
  load, and the bind still answers.
  A `contractLocation` must be under the environment's package storage or a
  `contractLocationRoots` root ([configuration](configuration.md)); one that is not answers
  `424 CONTRACT_LOCATION_NOT_ALLOWED` (400 before 0.30.1) and nothing is read. So does an
  `https://` link other than a plain Azure blob URL, which this release does not read. Sent with a
  `contractHash`, such a link is ignored instead: the request names no contract, a warning is
  logged, and the location recorded before stays. A `contractHash` is accepted from 0.30.1 and
  not checked yet. A read that fails for now (a timeout,
  a network error, an object store's 408, 429 or 5xx) is tried again with backoff, every try
  within the read's one 30 s deadline, before it answers 500. A location recorded earlier that the
  roots no longer admit (after the setting changed) is not refused: the version compiles live,
  unchecked, with the warning `load-contract-unreadable`, whose detail says the roots no longer
  admit it.

  When a bind or a placement names a `contractLocation` other than the one the served copy loaded
  with, and the contract there equals the copy's own, compared on its `inputs` alone (`capturedAt`
  and `formatVersion` do not count, as the host compares them), the copy adopts the location in
  place and serves on, with no load: the usual case, a host naming the contract the copy itself
  captured. Otherwise (the inputs differ, or the copy has none: a host's version loaded live, or one
  whose contract could not be read) the version loads against the new contract within the request.
  A bind never leaves the version unloaded: it loads the new copy beside the old, which serves until
  the new one takes its place, and a load that fails keeps the old copy serving and answers the
  load's error, with nothing bound. For that moment the version holds two copies in memory, so under
  memory back-pressure the bind answers 503 (`ADMISSION_REFUSED`), keeps the old copy serving, and
  puts the row back. When a bind loads a new copy, its binding record applies to that copy once it
  serves, so a bind that fails leaves the old copy's verdicts and the applied generation as they
  were; a bind that keeps the copy it serves (an equal contract, or the same location) applies its
  record before the manifest binds, and the record's flags stand if the bind then fails. A placement
  unloads the old copy before its load, so a placement whose load fails leaves the version unloaded
  until a request that needs it.
- **Standalone,** with no host, Publisher keeps the contract in its own `publisher.db`, per version.
  The contract a publish captures is written in the same transaction as the version's row, so a
  published version never serves without it (0.25.2; before, a failed write or a crash after the
  commit let the next load capture the warehouse as it was then).

**A contract is read input by input.** A release reads every `formatVersion` up to its own. An
input it cannot decode (a field or kind from a later release, a malformed entry, an input named
twice) is left out: it compiles live, unchecked, and every other input is held to the contract.
A contract whose `formatVersion` is later than its own compiles the whole version live. Either
way the load reports the warning `load-contract-unreadable`, whose detail names what was left out,
and a placement, bind or reload that names it is never refused for it, so a format change, or a
rollback across one, refuses nothing. A location that holds no contract (nothing there, over the
size limit, not JSON, JSON that is not a contract such as a build manifest, or a contract whose
declared type the check cannot declare) answers 424 `CONTRACT_UNREADABLE` (400 before 0.30.1). **"Has a
contract"** is one rule for a stored contract and a location alike: its envelope decodes in a
format this release reads, whatever inputs it leaves out. So a contract with an input left out is
the version's, answered by the capture load and never captured over; one in a later format is
none.

**A contract changes only on republish, and per draft checkpoint.** Refreshing a contract is a
republish of the same files, which makes a new version.

**A declared contract must cover what the model reads.** A declared type that omits a column the
model reads rejects the publish, with a finding naming the column.

**A version published before contracts** has its contract captured once, from the live tables.
Behind a host, the host sends a one-time **capture load** for a version that has no contract: a
reload with `strict=true`. It captures for a version with no contract, or one whose contract cannot
be read, at its recorded location or in the store (decided item 26; [§4](#4-the-binding-check)); it
answers a readable stored capture of this content as it is; and it is refused while a recorded
location reads, or when the stored contract was captured from other content (a load of the version
captures this content's in its place; a copy already loaded that captured this content's but could
not store it is not refused, since the capture load stores it then and answers it; one already
loaded that captured none loads again only after a restart or an eviction). Its answer
returns the contract, which the host stores and sends as `contractLocation` from then on; a worker
given a `contractLocation` never infers its own. Standalone, the first load on a release that has
contracts captures it into `publisher.db`. Either load counts it. A version that captured its own
this way, for this content, with no `contractLocation` that reads, answers the capture load with
the contract it stored, capturing and writing nothing (the response's metadata is the copy served, loaded as any reload loads it), so a host can still backfill it; each copy answers its own
capture (copies can differ, at least in `capturedAt`), so the host keeps one and sends it to every
copy. A recorded location that cannot be read is no contract, so the capture load runs for it: a
copy that stored its own capture of this content beside it answers that capture, unchanged, and
one with none captures it. A capture the load's own findings refused (`load-input-type-unchecked`)
answers 424 `INPUTS_REFUSED` with them: the model is the author's to fix. A dry-run publish
(`?dryRun=true`) with no `contractLocation` is another way to obtain a version's contract: it
captures one from the same files and returns it, and publishes nothing.

**Reading the contract a version holds.** `GET …/packages/{pkg}/versions/{versionId}/contract`
answers the contract this server holds for a published version, in both forms, with its `origin`:
`host` when a host recorded a `contractLocation` for this content (read now, so a changed location
answers the new contract), `captured` when it is the version's own capture, stored here, for a
version no host owns. A host's version (host-owned, or bound to a build manifest) answers `host` or
404, never a stored capture: its contract is the host's. As for the capture load, a recorded
location that holds no contract is none, so a version no host owns answers its stored capture of
this content in its place. That answer describes what is stored, not a copy already loaded: a
load that meets the same location compiles live, unchecked, while a copy loaded before keeps the
contract it loaded. A read of the location that fails otherwise (a timeout, the network)
answers 500. A location or capture stored for other content is none. With none, it answers 404
with no `reason`. It loads nothing, compiles nothing and writes nothing, so it never
captures: the capture load stays the one explicit way to capture a version's contract.

**The type binds every provider, in Malloy types alone.** A provider whose own types differ fails
the check; it does not widen the type. An ingest goes further: it passes the type's columns and
types to dlt as column hints, so the table is created in the declared types from its first run
([§9](#9-decided-and-open), item 2). A declared type states no physical type: Malloy's `type:` is
logical (`number`), and there is no `#(column) type=` (item 4).
[Appendix C](#appendix-c-what-a-declared-type-cannot-say-yet)
lists what a declared type cannot say yet.

## 3. Resolution and binding

### Providers

A provider tag sits on the injection point it provides. An extract is the one exception: its tag
sits on the query that produces it.

| Provider | Declared | Handle | Scope | Who may set it |
| --- | --- | --- | --- | --- |
| **Test fixture** | a file, `tests/fixtures/<set>/<connection>.<handle>.<ext>` | the handle it is named for | one test run | the package author. Never on a request against a production environment |
| **Package provider: ingest** | `#(pipeline) dlt=` on the injection point | `<schema>.<table>`, which is also the physical table | the package; the table is shared ([ownership](#ownership)) | whoever publishes the package |
| **Package provider: dbt** | `#(pipeline) dbt="…"` on the injection point | by [§2](#2-contracts)'s one rule: in the `conn.table()` form, the table path; only in the literal `conn.virtual()` form, the dbt `unique_id` (`model.jaffle_shop.orders`), which is unique across the project, so those handles cannot collide. A dbt model's relation is an input with a contract, whether dbt ran in Publisher's [dbt child](dbt.md) or elsewhere. Under the dbt child, the provider resolves the handle to the relation the run actually wrote (`results[].relation_name` in `run_results.json`), in place and in generations mode alike; in generations mode that is the relation in the bound generation (a snapshot's handle excepted: a snapshot is never part of a generation, so its handle binds to the relation in its own stable schema, [dbt §6](dbt.md#6-snapshots)), and a node carried forward by `dbt clone`, which has no build result, takes its relation from the run's own parse under the generated target ([dbt §4](dbt.md#4-plan-run-and-manifest)) | the package; a relation shared by packages has one owner ([ownership](#ownership)) | whoever publishes the package |
| **Package provider: extract** | `#(extract) into="<connection>.<target>"` on a query-shaped target | `<target>` on `<connection>` | the package. An extract's address includes its environment and package, so two packages may each own a target `orders` | whoever publishes the package |
| **Environment binding** | the host's environment configuration: `{connection, handle} → table path` | any handle no package provides | the environment | environment admins, as an admin-only write. Never on a query, compile, load or MCP request; a host's placement, bind and reload relay the configured targets (I16), which creates none |
| **Runtime default** | nothing | the handle, read as a table path (identity) | any handle no earlier step resolves | nobody: the runtime applies it, and records it with reason `runtime-default` |
| **Refusal provider** | nothing | any handle whose check fails | until the check passes | the runtime only ([below](#who-may-rebind)) |

**Handle rules.** A handle is unique per connection within its scope. This design introduces a
reserved prefix for served copies (on main, a served copy's handle is a bare content digest), and
handles that begin with it are reserved at every step: an author's handle with that prefix is
refused, and a served copy's handle never goes through the resolution order. An extract handle is
one identifier: `into="credible.shop.orders"` is not an extract target, because a schema-qualified
name reads the database's own schema.

### The resolution order

For each `{connection, handle}` a version reads, the first match wins:

1. **A test fixture**, in a test run only. Fixtures are all or nothing per tested source: either
   every table a tested source reads (its root and its joins) is bound to a fixture, or none is. A
   partial set is a test-setup error naming the missing fixtures; it never surfaces as Malloy's
   cross-connection join error ([§9](#9-decided-and-open), item 22). Rebinding to a fixture of
   another dialect (Snowflake to DuckDB, say) is unprobed (I15), and a source whose model uses
   dialect-specific SQL cannot run against a fixture of another dialect.
2. **The package's own provider** of that handle: its `#(pipeline)` (`dlt=` or `dbt=`) or `#(extract)`.
3. **An environment binding.**
4. **The runtime default**: the handle read as a table path. This is the runtime's explicit choice,
   written to the binding record like any other, so no handle is ever left unbound.

A package's own provider comes before the environment because it is the author's explicit choice
inside the package. The environment binds what no package provides, which is how a dev environment
swaps a production table for a sample. The two never supply one handle:

- **An environment-binding write that collides with a package's provider** fails its check before
  it applies, and is never applied.
- **A package published after such a binding** is to fail its strict load with
  `load-virtual-source-bound-twice`, naming the handle and both suppliers (not built yet: nothing
  reports this code today). The fix is to remove the
  environment binding or drop the package's provider.

**Cross-package references are not supported; they are on ice.** No step resolves a handle to
another package's provider. So publishing one package can never redirect another package's readers:
nothing reads another package's provider, and only an environment admin rebinds what readers see.

**An extract resolves to a pinned relation, not a path.** A reader of an extract reads one
generation at one snapshot ([extracts](extracts.md#readers-are-bound-at-load)). Resolving a handle
to an extract needs the resolver to hand Malloy a snapshot-pinned relation, which Malloy cannot take
today. Until it can, a package reads its own extracts as it does now, through the target's
`.table()`, which is an ordinary handle.

### Ownership

Each provider keeps its own ownership rule, defined on its own page; this page summarizes them.

- **Ingest:** one package per landing schema: standalone, the first to pull into it; behind a host, the one it names
  ([ingest](ingest-design.md#3-the-streams-table)) (proposed). A second package's publish into it
  warns, and its pull is refused.
- **Extract:** none across packages, because the address is per package. Within a package, one
  declaration per target.
- **dbt:** a relation shared by several packages has one owning package, the one whose
  [dbt child](dbt.md) runs the project that writes it, decided per environment and kept across
  restarts. When two packages' children would write overlapping relations, the package published
  first owns them; the second loads and serves, but its dbt runs do not start, with a warning naming
  the owner ([dbt §10](dbt.md#10-ownership), decided). This is not yet a single-writer guarantee:
  until the owner has run once, its names come from its committed manifest, so a later package can
  run first and write a relation the owner will write too, a window dbt §10 states. The handle is the table
  path, or in the literal `virtual()` form the `unique_id`, and either names one relation.
- **Environment binding:** stored by the host with the environment's configuration, not on a
  table.

Within one package, two providers of one handle fail the load.

### The binding record

**The runtime owns every binding.** It keeps one binding record per `{version, handle}`: the
provider, the target relation, the reason and the time. The reasons are exactly `fixture`,
`provider`, `environment`, `runtime-default`, `refused` and `healed`. Staleness is not a binding: it
belongs on the serve verdict. Expiry removes the stored table's binding: its record says
`refused`, with `load-table-expired`, and the source answers per [§5](#5-serving-and-refusal), live
or refused. (Whether the record holds stored tables is [open](design/bindings.md#open).)

- **Publisher returns its resolution** in the publish load's answer, as an `inputs` array with the
  rows `GET …/versions/{v}/inputs` serves ([§7](#7-the-read)).
- **Behind a host,** keeping the record and sending it to every replica of the version is the
  host's job in the protocol; Publisher applies what it is sent. A host that does not fan a refusal
  out leaves each replica refusing only on its own check: the query-time trigger, its own timer
  (below), or its next load. I13 ([Appendix D](#appendix-d-publisher-work-and-malloy-asks)) applies refuse, heal and a
  binding-target change without a reload; a target change then starts the recompile
  ([below](#refusal-is-a-flag-a-rebind-is-treated-like-a-republish)), which the host coordinates.
  Later writes come from a replica's reported refusal or heal, and from an admin's
  environment-binding write. The host records a replica's report before it converges anyone, and
  never reverts a refusal or heal newer than the record. With I16, a new replica's first compile
  resolves its environment-bound handles through the targets its placement carries, so it never
  compiles one against the runtime default while it waits for the push.
- **Standalone,** with no host, Publisher keeps the record itself, per version: each check
  recomputes it, and [its last verdicts](#4-the-binding-check) are kept per version since 0.30.0, so a
  restart starts from them ([§9](#9-decided-and-open), item 34).

**The push, as built in 0.25.0** (I13): `PUT …/versions/{v}/inputs` with
`{generation, handles: [{connectionName, handle, verdict, reason, target?, findings?}]}`.

- **`generation`** is the host's, a monotonic integer per version. A push whose generation is not
  newer than the one applied answers `409 INPUTS_GENERATION_STALE` with `appliedGeneration`, and
  applies nothing. The record already applied, sent again at its generation (a retry whose answer
  was lost), answers 200 and changes nothing; another record at that generation is still a 409.
- **A verdict is a flag** on the copy served: `refused` (with `reason: refused` and the
  `findings` that refused it, the first of which a refused query answers with) or `bound` again
  (`reason: healed` or `runtime-default`). Nothing reloads or recompiles. A handle the push does
  not name keeps its verdict; one the version does not read is a 400. Under observe mode the
  generation is applied and nothing is refused.
- **A binding-target change is not built yet.** A `target` other than the relation the handle
  resolves to now (a `table()` handle's own path; an `.sql()` read has none), and a `reason` only
  a provider, fixture or environment binding sets, answer 400. The re-path the recompile needs
  ([below](#refusal-is-a-flag-a-rebind-is-treated-like-a-republish)) must first reach column
  reads, the refusal walk and the binding check ([Appendix B](#appendix-b-where-bindings-and-contracts-must-reach)).
- **A local refuse or heal is reported with the applied generation.** A later load or re-check
  reads each input fresh: it decides each handle it can read, and a handle it cannot fully read
  keeps the verdict the record set. **A refusal the record set stands** over that check, on every
  later load (an eviction's reload among them) and re-check, until a newer record heals it
  (0.25.2; before, a load whose check passed healed it while the replica still reported the
  generation that refused it). A heal the record set is not applied again: a handle the load's own
  check refuses stays refused. `GET …/inputs` and `POST …/checks` answer `appliedGeneration`
  beside the rows, and `/status` carries it on each version's entry and each `degraded` entry,
  so the host records the replica's report and routes to a replica once it reports the generation
  it sent ([§9](#9-decided-and-open), item 30).
- **A compile started under a superseded generation never becomes active.** A load compares the
  generation applied when it started with the one applied when it finishes, and compiles again
  when a push landed in between. A load superseded three times in a row gives up with
  `409 COMPILE_SUPERSEDED`, and the request may be sent again.
- **The applied generation is in memory,** per version, beside the verdicts a later load keeps:
  it outlasts an eviction, and a restart starts over at none.

**The record on a placement, as built in 0.25.0** (I16, [§9](#9-decided-and-open), item 29): a
publish body (`POST …/packages`) and a manifest bind body (`PUT …/versions/{v}/manifest`) take
the same `{generation, handles}` object as `bindingRecord`, beside
`contractLocation`. It is applied as a push is, to the copy the placement serves: on a new
version right after its first load and before the publish checks, so a new replica starts
converged; on a version already published to the copy it serves; on a bind before the manifest
binds. A record no newer than the applied generation is passed over, the applied one standing,
and so is a record for a version with no contract (a host's placement that names no
`contractLocation`): there is no handle it can name, and the version serves live, its generation
not applied, with the warning `load-binding-record-passed-over` on `/status`, reported again on
each later load of the version (a reload, a load after an eviction; not after a restart) until a
record applies. One naming a handle the version does not read, or a target change, is a 400 and
publishes or binds nothing. A bind body without it leaves the record as it is. The host's reload
(`GET …?reload=true&contractLocation=…`) does not carry it in this release: a reload takes no
body, and the push after it applies the same flags with no recompile.

### Refusal is a flag; a rebind is treated like a republish

- **Refused and back is a flag.** Binding a handle to the refusal provider, or back to the target
  the resolution order chose, changes no path. It is a flag a query reads when it is pinned to the
  version, set with no reload and no recompile. Behind a host, I13
  ([Appendix D](#appendix-d-publisher-work-and-malloy-asks)), built in 0.25.0, applies refuse and
  heal without a reload ([the push](#the-binding-record)). Queries already pinned finish as they
  started.
- **A rebind is treated like a republish.** (Whether it must recompile is
  [open](design/bindings.md#open).) A `table()` path is fixed at compile, so moving a handle
  to a different target (an environment binding, a provider, a fixture) recompiles that version
  against the new target, which is checked against the same contract. I13 applies the binding-target
  change without a reload; the target change then starts this recompile, which the host coordinates
  as it coordinates a reload. Not built in 0.25.0: the push refuses a target change with 400. The stored tables, rollups and extracts over that handle are
  invalidated and rebuilt, since their input changed and so did their build identity, and the values
  index for those sources is rebuilt. Until a rebuild lands, those sources follow
  [§5](#5-serving-and-refusal)'s rule for a source no stored table satisfies, and are never served
  from the old target: a warehouse-backed source under `live` answers live with a healthy upstream,
  and otherwise the source is refused. In-flight queries finish on the snapshot they pinned.

### Who may rebind

- **The runtime,** automatically, and only to the refusal provider or back to the target the
  resolution order chose.
- **Environment admins,** through environment bindings.
- **Never a request.** No query, compile, load or MCP request accepts a binding: there is no
  `virtualMap` parameter anywhere. A host's placement, bind and reload relay the targets the
  environment configuration already holds (I16,
  [Appendix D](#appendix-d-publisher-work-and-malloy-asks)). That relays an admin's write; it is
  not a new one. Publisher cannot tell a host's call from a client's, so the gateway is the sole
  control: it admits the targets on the host's path alone. The same holds for the push,
  `PUT …/versions/{v}/inputs` (I13): it refuses and heals a version's sources, so the gateway
  admits it on the host's path only, never from a client
  ([security posture](security-posture.md)). The client reload,
  `GET …/packages/{pkg}?reload=true`, is unchanged: it carries no targets.

**Environment bindings are governance configuration.** A rebind changes which rows a source's gates
filter, so the write is admin-only at the gateway, like a connection. A binding names a path on the
same connection, so it reaches nothing that connection's credential cannot. A connection shared
across environments applies the same schema allowlist to bindings as to `table()`, and DuckDB paths
go through the same lockdown. The access record names the bound physical table. An environment
rebind runs the binding check on the new target before it applies, and refuses to apply on a
mismatch; a binding whose handle no version reads is accepted with a warning naming it, to catch
typos.

## 4. The binding check

**What it compares.** Publisher checks every handle's bound table against its contract, in a job
that compiles no model: a load compiles from the contract and says what each handle is bound to,
and the job reads those paths. It fetches each distinct bound path's live schema once, then:

- **for an inferred contract,** compares the fetched schema with the stored contract column by
  column: Malloy type, number kind and native type. This is Publisher's own comparison, since
  Malloy `type:` text cannot carry a number kind or a native type. So `DECIMAL(18,2)` becoming
  `DOUBLE` is seen, though both are Malloy `number`;
- **for a declared contract,** writes one check file per check, one
  `source: chk_<n> is <conn>.table('<bound path>')::<T_n>` per distinct bound path and `T`, and
  compiles it once against the fetched schemas. Each `T_n` is emitted as text by the served copy's
  type generator (`typeDeclaration` in `serve/served_copy.ts`), extended to emit `sql native`
  columns, which it leaves out today. One compile reports every problem at its `chk_<n>`, which
  maps back to the handles and sources behind it.

Only contract columns are compared. One thing more is reported, for an inferred contract only: the
columns the live table or `.sql()` query has that its schema did not have when the contract was
captured, `load-input-columns-added` (info), with the columns in `detail.columnsAdded`. It is
compared with the whole captured schema, not the contract's columns, so a column the table always
had and the version never read is not one. A declared contract (`virtual('h')::T`, or
`table('t')::T`) names its columns on purpose, so a column outside `T` is never reported: a source
that reads a table through `::T` is not told, though another source reading the same table plainly
is. A source that marks one of the table's own columns `internal:` (the experimental
`access_modifiers` flag) reads as `::T` too, so it is not told either: the advisory errs toward
saying less. A version compiles from its contract, whether or not drift refuses, so publishing a new
version is what serves an added column. The check reads the catalog, not the data. Its cost is one
schema fetch per distinct bound path, batched per connection (what a `table()` compile costs,
and the compile itself fetches nothing), plus one small compile per check with declared
contracts. On Snowflake each check is a `DESCRIBE` of the bound path, plus a sampling query where
the table has semi-structured columns (`VARIANT`), so a check is not free there: a re-check reads
`INFORMATION_SCHEMA` or describes the table, which can resume a suspended warehouse, and on BigQuery
a catalog read is billed. Malloy does not check a virtual source against the relation it is mapped to: it takes the
type on trust. So the check is Publisher's, until Malloy offers one
([Appendix D](#appendix-d-publisher-work-and-malloy-asks)).

**The binding contract includes freshness.** The resolver binds a table to a source only while the
table matches the type and satisfies the source's freshness annotations, and it binds such a table
whenever one exists. A table past its source's freshness bound loses its binding, with
`load-table-expired`, and the source then answers as [§5](#5-serving-and-refusal) says for a source
no stored table satisfies. The freshness keys follow the annotation pass
([freshness](freshness.md)).

**When it runs.**

- **Before a publish or a placement answers.** Drift against a contract the request names is on its
  answer.
- **After each load** of a version already published (0.30.0): a restart, a load after an eviction,
  and a manifest bind that recompiles the version. The version serves first, from what its last
  check found, and the check runs in the background: no load and no query waits for it, and a slow
  warehouse holds up neither. At most four run at once in an environment, and two of those that read
  one connection (each package's own `duckdb` aside), so a connection that does not answer does not hold up the versions on the others.
  Until it ends, drift that began while the version was not loaded can
  answer. The exception is a version published on 0.29.x or earlier that reads a
  file, or a `.sql()` query, through DuckDB with a column DuckDB 2.0 may read as another type than 1.x did. Its
  contract holds the type and no value, so the kind of file and the type say which: text and a `TIMESTAMP` in a
  JSON file; text and a `DOUBLE` in a CSV file; a `UNION` in a Parquet file; what `x'00'`, `row(1, 2)` and an
  integer literal of 39 digits or more give in `.sql()`, with `avg()` of a date and `date_part()` of a part in a
  column; every column of a table or a view read by name, which `setupSQL` or an attached database may make of a
  file; and any column of a file that is none
  of these and not Excel. The sources over such an input, and what joins or
  extends them, answer 409 `SOURCE_REFUSED` with `load-check-incomplete` and `retry: same_target`
  until a check has read it. One check reads all of the version's inputs
  and its extracts' origins, so the wait is as long as the slowest of its connections, and 3 seconds longer when
  a table is missing. A query, a value read or a build that reaches one
  while the version's first check runs waits for it, up to 5 seconds and within the query's own time limit,
  holding no query slot, and is judged again after it, so a version that reads only files
  seldom gives that answer. While no check can read it they stay
  refused, and the check runs again on the timer below. The rest of the version answers at once, and
  so does everything under `refuseOnDrift` off. The next load starts from the stored check. A version whose publish captured its contract is checked again after it too. A bind that
  names the same tables and moves only their freshness reuses the compiled models and starts no
  check.
- **On a reload** (`GET …/packages/{pkg}?reload=true`) of a published version (0.30.0): the answer
  comes after a check that started after the request, with `reloadMode: unchanged`, since a reload never changes the version's
  contract. A new column needs a new version. A version with no contract, or one that leaves an input
  out, is loaded again first, since it compiles from the warehouse.
- **After a connection edit** (0.30.0): each loaded version that reads the connection is checked in
  the background.
- **Until it finishes** (0.30.0): a check that failed or could not read everything
  (`load-check-incomplete`) runs again on the timer below, with the same backoff, until one does.
- **On a re-check** (since 0.30.0 its answer, too, comes from a check that started after the request;
  requests that arrive while one runs share the next, which a caller that goes away does not stop, and
  are refused with 404 if the environment closes first): `POST …/versions/{v}/checks`, with `mode: refused` to re-check refused
  handles, or `mode: gates` to read the collations gates compare.
- **On Publisher's own timer** (0.25.1): a loaded version holding a refusal a missing table made
  (`load-table-missing`), or, since 0.27.0, a contract column dropped or retyped
  (`load-type-field-missing`, `load-type-field-mismatch`), or, since 0.30.0, SQL DuckDB refuses
  (`load-sql-refused`), is re-checked by the same path as
  `mode: refused`, first about two minutes after the refusal, then backing off, doubling each time
  it is still refused, to every 30 minutes, each delay spread by a fifth either way; an environment
  runs at most two at once. The intervals are fixed, not settings. When the table is back, the
  version heals with no host action, and so does a column restored or typed back. The timer stops when the version heals or unloads; a version not loaded is re-checked
  by its next load. The timer follows only a refusal this server's own check found: a refusal a host's
  binding record set (I13, I16) starts none, since the host owns it and a check that does not finish
  keeps it, so the timer would only check the version until the host heals it. A handle refused
  by both keeps its timer while the server's own finding stands, and a host's heal stops it. A check
  that finishes and passes heals a handle refused by both, clearing the host's refusal too, as any
  finished check does.
- **On Publisher's own sweep** (opt-in, 0.27.1): with `inputs.recheckSweepSeconds`
  (`PUBLISHER_INPUTS_RECHECK_SWEEP_SECONDS`, `--inputs-recheck-sweep-seconds`) set above 0, every
  loaded version is re-checked by the same path as `mode: refused`, every that many seconds, so
  drift no query hit (a column retyped or dropped under a version nobody queried) is found and
  refused, and heals on a later pass. Each delay is spread by a fifth either way; an environment runs
  at most two timed re-checks at once, the sweep's and the timer's above together, and the sweep
  takes at most one of them, so it never holds a refused version's re-check back. A version holding a refusal
  the timer above follows keeps the timer's shorter backoff instead, and returns to the sweep once it
  heals. The sweep stops for a version when it unloads, and for every version when the server
  closes; a version not loaded is not swept. **It is off by default**, because each pass costs a
  schema read of every table the version reads, uncached, per version, on every interval: on
  Snowflake each is a `DESCRIBE`, which can resume a suspended warehouse and bill for it, so an
  interval shorter than the warehouse's auto-suspend keeps it running. The interval is at most
  1,700,000 seconds (about 19.7 days). Behind a host that runs its own sweep, leave it off.
- **On a periodic sweep,** behind a host: running it over degraded versions, and over every
  version with a gate for `mode: gates`, with caps per connection, is the host's job in the
  protocol; Publisher's own sweep above is opt-in and off by default. A host that runs none, with
  that sweep off, leaves each replica refusing only on its own check: the query-time trigger, the
  timer above, or its next load. Standalone, the timer above covers refused tables, and the opt-in
  sweep above every loaded version; a cron job that calls the re-check sweeps on a cadence of its
  own (below).
- **When new data arrives** ([§6](#6-drift-and-recovery)): the affected handles are checked again.
- **At query time:** a warehouse rejection that says a table or column is not there ("column does
  not exist"), or, since 0.27.0, a type error a retyped column makes (DuckDB's "No function
  matches", "Cannot compare values of type" and "Conversion Error", Postgres's SQLSTATE 42883 and
  42804, BigQuery's "No matching signature", Snowflake's "Numeric value … is not recognized"), makes
  Publisher re-check the version's inputs, at most once a minute per version. A re-check that
  refuses nothing the version did not already refuse backs that limit off, doubling to every 30
  minutes, since the rejection was the query's own mistake (a typo, a cast of a literal) and not
  drift. A query refused with 409 never
  reaches the warehouse, so it starts none; the timer above heals what it refused. A finding from
  this re-check carries `phase: query`.
- **On the clock:** at `dataAsOf + freshness.max` of each bound stored table or extract generation,
  the binding expires ([§5](#5-serving-and-refusal), "Expiry is a contract break"). Every replica
  computes the same instant from the same binding record, so expiry needs no report between
  replicas and no retry on another replica.

**Its last verdicts are kept** (0.30.0). What a check finds is stored in `publisher.db` per version,
for the content it checked, and a load starts from it, so drift already found is refused from the
first answer after a restart. An input a check could not read keeps the verdict it had. A host's
refusal is not stored: the host sends it again. A store that cannot be read or written is logged. What it
could not take is held in memory, and a load on this server starts from that; after a restart the load
starts from the last check the store has. A copy loaded with no contract reads no
input, so from 0.30.1 its check leaves what is stored of them as it is. Going back to 0.29.x leaves
the table unread, and each load checks before it answers, as before.

**An extract's origin is described by the same job** (0.30.0), and an extract's target is checked
against the contract by the generation bound to it ([extracts](extracts.md#findings)).

**A periodic check, standalone.** `POST …/checks` with `mode: refused` ships in 0.25.0. Since 0.30.0 a
re-check reads every input fresh, compiles no model and installs what it found on the copy served, so
it takes no lock and needs no memory for a second copy. It loads the version again only when the
version compiles something live: it has no contract, its contract leaves an input out or could not be
read, a model file was refused, or its build plan is missing an upstream's types. That copy loads
beside the one served, which serves on until the new copy takes its place, and one whose load fails
leaves the version served as it was. Under a memory governor that needs RSS below the low-water mark;
above it, the re-check takes the copy out of service and loads it in place, and a version whose load
fails loads on its next request. `mode: gates` is not supported yet: it answers 400 (decided
2026-12-12). A crontab
that re-checks refused handles every 15 minutes:

```
V=http://localhost:4000/api/v0/environments/<env>/packages/<pkg>/versions/<v>
*/15 * * * *  curl -s -X POST "$V/checks" -H 'content-type: application/json' -d '{"mode":"refused"}'
```

In this design the re-check route is unauthenticated, like every Publisher route, so it belongs
behind the gateway.

**The residual, plainly.** Checks read the catalog on a cadence. Between them, a column whose type
changed may serve wrong values, and a dropped column fails at the warehouse rather than as a
refusal, until the query-time re-check refuses it. The sweep's cadence bounds that window. Some
paths still read live and are outside the contract: `compile_model` at `file` and `package` scope
(at `append` it extends the version's own model, and reads live only for a file that did not
compile), schema search and the connection routes, collation probes, the upstream `DESCRIBE` of a build, the row-level probe of
`#(authorize)`, the index-reach check, notebook cells, and builds.

**A table its connection reads at another path is checked like any other** (0.26.1). A DuckLake
connection, managed or not, reads `orders` under its own catalog, as `<connection>.orders`; a
managed connection with a storage destination reads it where it moves to on that destination. The
compiled read names that path, so the contract holds the input under it, and the check reads the
table again as the model wrote it, so the connection resolves it as the compile did. A column
dropped or retyped there, or the table dropped, refuses the sources that read it (`SOURCE_REFUSED`,
with `load-type-field-*` or `load-table-missing`), and its siblings keep serving. Under enforce, such a
table compiles against the contract's schema, which answers only at the path the connection itself
reads it at (derived from the connection, never from the contract). A table that is gone from the
destination is refused as missing (`load-table-missing`), not left unchecked. An extract's target, which an extract-bound connection answers at one of its
extract addresses, is checked by the generation bound to it: a column missing or retyped there is a
`load-type-field-*` finding (0.30.0). A number's kind there is never drift: the contract
predicted it before the first build. With no generation bound it awaits its build, which is no drift,
and the extract binder answers for it (`SOURCE_REFUSED`, with its own `extract-*`
finding or `load-table-unbuilt`); its readers' schema is kept in the contract for isolation (F-58).
Before 0.26.1 every table answered at another path was taken for an extract's target and never
checked, so a drop reached callers as the warehouse's raw 400.

A query-started re-check that refuses nothing (the warehouse rejected the query, but no input
drifted) backs the query trigger off, doubling its interval up to the timed re-check's cap, as an
incomplete re-check does; one that refuses, or any other re-check that completes, resets it.

**A missing table is confirmed before it is refused** (0.25.1). A table whose read says it is not
there is read again a few seconds later, on every check alike, and refused
(`load-table-missing`) only if that second read still finds it missing. A table a deploy drops and
recreates (a dbt create-or-replace) is back by then and is checked as read the second time; any
other answer, or a check with too little time left before its deadline for the wait, leaves the
input `load-check-incomplete`, keeping its verdict. The wait is fixed, not a setting, and only a
check that reads a missing table waits. The collation rule below takes no delay.

**The collation rule (not built yet: nothing reports `load-gate-collation-unsafe` today).** A
column a gate compares must have a deterministic collation, or the gate could fail open. A column
without one is to refuse that source at once, `load-gate-collation-unsafe`,
on every load and re-check, whatever it was at publish, with no confirming delay. The rule needs no
stored baseline. Publisher reads collation per column where the warehouse exposes it (Postgres,
Snowflake) and from the dataset's catalog on BigQuery. A catalog it cannot read is
`load-table-unreadable`, not a collation change.

**Strict loads.** Every load path takes `strict`: `POST …/packages?strict=`,
`GET …/packages/{pkg}?reload=true&strict=`, and the manifest bind (`strict=false` only). A strict
load refuses only on a finding with `severity: error`, and so does a host's publish gate built on
it; a warning (`load-type-field-precision`, `load-contract-large`, and the package warnings a load
reports today) is returned with the answer and never refuses. When to load strictly:

- An explicit `strict=true` is always strict, on every load path that takes it.
- A publish and its dry run with no `contractLocation`, `manifestLocation` or `bindingRecord` and
  no `strict` follow `strictPublish` ([§8](#8-how-publisher-builds-it)), on by default. This
  includes a host's publish or re-publish of a version with none of them: it answers 424 on drift
  unless it sends `strict=false`.
- A **placement**, which here means a publish that carries a `contractLocation`, a
  `manifestLocation` or a `bindingRecord`, is not strict unless it sends `strict=true` (from
  0.25.1 for a `contractLocation`, from 0.27.0 for the other two). Its host accepted the version,
  and the worker may simply hold no row for it yet. Before 0.25.1 a fresh or replacement worker
  answered such a placement 424 over an input that had drifted since, while the workers already
  holding the version served it degraded.
- A publish with an explicit `strict=false`, and a placement with no `strict`, load the version as
  accepted ([§5](#5-serving-and-refusal), "A file is refused only for a compile failure"), from
  0.27.0: a model file that does not compile is refused, and the 200 lists every finding in
  `inputFindings`. Before 0.27.0 a worker with no row for the version failed the whole publish
  with 424.
- A manifest bind and the reload of an accepted version are not strict: an accepted version
  degrades rather than failing.

The recommended host pattern: the user's first publish strict (the default), and every placement,
host publish or re-publish and reload with `strict=false`, except the one-time capture load
(`strict=true`). The host's **capture load** ([§2](#2-contracts)) is a one-time
reload with `strict=true` of a version that has no contract yet, or none it can read, whose answer returns the contract
it captures; for a version with a readable stored capture of this content, it answers that one
as it is. A compile failure is not drift. A strict publish fails on any compile error. On a
non-strict reload of an accepted version, the file that fails to compile is refused with its
importers ([§5](#5-serving-and-refusal), "A file is refused only for a compile failure"). Since
every table read compiles against its stored contract, a change in a database never becomes one.

**What a load answers.**

| Answer | Meaning |
| --- | --- |
| 200 with findings | parts refused, the rest serves; a publish's 200 lists them in `inputFindings` |
| 200 with `load-nothing-servable` | every part refused; the version stays loaded, serving nothing |
| 422 `VERSION_LOAD_REFUSED` | refused whole: its `index.malloy` is refused (`load-curation-refused`) |
| 400 with findings | a strict publish refused because the package text is wrong: an annotation, or `publisher.json` |
| 424 with findings | a strict load refused because its inputs fail the binding check, or a capture load whose findings refused the capture: `INPUTS_REFUSED`, every finding in `inputFindings` |

A strict publish's rejection says whose problem it is: 400 when the package's own text is wrong,
424 when the text is fine and its inputs fail the binding check. Today some unusable
`publisher.json` keys answer 424 ([materialization](materialization.md#freshness-a-window-and-a-fallback),
"One grammar, checked at load"); under this design they answer 400.

**The finding shape** is the [check format](check-format.md#a-problem)'s, which owns it; `detail` is
operator-only. `message` uses model names; physical names go in `detail`, with
`detail.provider` and, on every finding about one input's contract, `detail.contractOrigin`
(`declared` or `inferred`). A finding with no single contract (`load-nothing-servable`,
`load-curation-refused`, `load-virtual-source-bound-twice`) omits it. Malloy's message goes in
`why` as written, and `why` is never parsed for a field name: a finding names a field only once
Malloy supplies it structured ([Appendix D](#appendix-d-publisher-work-and-malloy-asks), Malloy
ask 2). A grant revoked is not a refusal since 0.25.1: the read says nothing of the table, so
it is `load-check-incomplete` and the handle keeps its verdict. For a contract finding the subject is the source and the handle is
`detail.virtualName`, so a rebind to another broken table keeps the same
`id`. The `id` hash has a published test vector. Every code is in
[Appendix A](#appendix-a-codes-and-warnings).

**A provider that writes a table checks before it commits.** Ingest and extracts check the staged
data against the type and fail that build with their own code, so a mismatch never lands in a table
readers can see.

**dbt checks before it binds, not before it commits.** When Publisher runs dbt in its
[dbt child](dbt.md), each node the run built is checked against its contract as it finishes.
When serving versions' contracts differ, the running version's contract decides the node's
outcome, and every other version refuses its own handle by drift if the relation fails its
contract ([dbt §4](dbt.md#4-plan-run-and-manifest)). In
generations mode that is before the generation binds, so a node that fails its contract never
reaches a reader, except a planned snapshot: it writes outside the generation, before the build,
so its plain sources can see a changed relation until its check refuses the handle, as in place. In place, the default, dbt has already written the relation: plain sources over it see a
changed shape until the check refuses the handle, as any drift does ([§6](#6-drift-and-recovery)),
and only the stored tables over it are protected, since they are not rebuilt over it. dbt's own
enforced model contracts, checked before dbt writes, close that window only while the dbt
contract also preserves the contract every serving version holds: a new project can change a
model and its dbt contract together, and an older version still serving its previous contract
then sees the changed relation before Publisher refuses it ([dbt §3](dbt.md#3-where-the-data-lands)).
A node that dbt reports as succeeded but that fails this check is a failed node: it moves to the
run's `failed[]`, its manifest entry is a failure, no stored table over it is rebuilt, and in
generations mode the generation does not bind ([dbt §4](dbt.md#4-plan-run-and-manifest)).

**A build checks its origin first.** Before a build starts, it checks its origin against the
source's input contract. A mismatch fails the build, never the table that is serving. From 0.30.1 a
run of a published version checks the version's inputs once, before it claims or writes a table, and
every build that reads one this server's check refuses fails with `code: source_refused`
([materialization.md](materialization.md#build-failure-codes)): a table or column gone, or a column of
another type. The run's other tables build, and the table built before stays in the run's manifest
and answers as before, as old as it is. The first run after the input is repaired builds it again. An
input the check could not read keeps the answer it had, so a warehouse that cannot be reached stops no
build. Three things stop none: an input that only gained columns or widened, a refusal only a host's
binding record set, and `refuseOnDrift` off. A change made while a run builds is found by the next
one. In 0.30.0 this held for one mismatch: a column whose new type is one DuckDB 2.0 itself makes of
the type the version was published with (`TIMESTAMP` to `TIMESTAMP WITH TIME ZONE`, `DOUBLE` to
`HUGEINT`), named in the finding's `detail.retypedByRelease`, and an input still waiting for its
first check after such an upgrade ([§4](#4-the-binding-check), after each load). An extract's own
target is still held to that rule alone, since the same run may be about to build it again.

**A fixture has two checks.** `fixture-*` reports a fixture file checked against its type on its
own, when it is captured or edited and by the static check. Once a test run loads with it, its
binding check reports `load-*`, as for any provider.

## 5. Serving and refusal

Publisher routes and governs a query against the version's compiled model, then runs it. Gates
evaluate against whatever is bound: `#(authorize)`, `#(access_filter)` and `#(secure)` givens filter
the bound table's rows. A refused source runs nothing, so it cannot leak.

**Refusal is whole-source.** A failed check binds the handle to the refusal provider at once. Its
sources are refused with everything that depends on them: their views, the sources that extend or
join them, the named queries over them, and the indexes built from them. The dependency walk
follows extend, join, query base and imports across files. Each refused source reports one finding,
and one alert; the rest of the package serves. There are no field-level partial answers.
`load-virtual-source-bound-twice` (not built yet), a configuration conflict, is to be the exception:
it fails the load rather than refusing a handle.

**A file is refused only for a compile failure.** `MODEL_REFUSED` (the file, plus every file that
imports it, `load-import-refused`) applies only to a compile failure on a non-strict load of an
accepted version with no previous model (a placement, a restart, a manifest bind's load; decided
item 27): the compile error is the file's finding (`load-model-refused`), and the rest of the
package serves. Every model file refused answers 200 with `load-nothing-servable`: the version
stays loaded, serving nothing, as when every source is refused. A failed `index.malloy` refuses the
version whole (422 `VERSION_LOAD_REFUSED`, `load-curation-refused`). Only Malloy's diagnostics of the package's text count: a failure to read
what a file reads (a table's or a `.sql()` source's schema that could not be fetched, a connection
that could not be found or answered, an error with no diagnostics) fails the load as before, so the
next load tries again rather than serving a cached refusal. Malloy does not say why a `.sql()`
source's schema could not be fetched, so one whose SQL is itself wrong fails the load too. Built in 0.25.0. Since 0.30.0 a refused
file stays refused until the version loads again: a manifest bind over the loaded copy keeps the
refusal even once the file compiles, because it derives no build plan, and the one in force leaves the
file out. Once its cause is gone, `POST …/versions/{v}/checks` with `mode: refused` loads the version
again, as a restart does; Publisher's own timer does not follow a refused file. A
strict publish still fails on any compile error. Drift never refuses a file: it refuses sources,
as above.

**The 409.** A query that reaches a refused source answers **409 `SOURCE_REFUSED`** (or
`MODEL_REFUSED` for a refused model file), with the finding, its `why` and its `fix`, and MCP advice
that says the query is fine. Neither 409 is retried on another replica, with one exception: an
extract's reader answered `load-table-unbuilt` with an `extract` object in the body (MCP
`details.finding.code` and `details.extract`) is retried once on another replica, which may hold a
newer generation ([extracts.md](extracts.md#the-extract_-errors), "Retries"). Expiry
(`load-table-expired`) and a stored `refuse` table's `load-table-unbuilt` (no `extract` object)
are not.

**The invariant: no statement reaches the warehouse.** Routing and governance still generate SQL,
and the refusal is checked after the access boundary and the gates and before the query runs. So a
reader the source's gate denies gets the gate's own 403, identical to a healthy denial, and learns
nothing about a source it cannot see. One hook covers REST, MCP, the report panel's calls and value
search.

**A source is refused only when no binding satisfies its contract.** A source that serves from a
stored table keeps serving from it while that table satisfies the source's binding contract, even
when the broken binding is upstream, the input a build reads:

- **Within the bound,** the source answers from its stored table: fresh within its window, marked
  stale past it. Rebuilds over a broken upstream fail (in 0.30.0, only when
  DuckDB's release changed a type; from 0.30.1, whatever broke it), and the table keeps serving.
- **When no stored table satisfies the contract** (none built yet, past its freshness bound,
  explicit or the default of twice its declared window, or failing its check), what answers depends on where the data lives:
  - a **warehouse-backed** source (`#(materialize)`, a rollup) whose
    `freshness.fallback` is `live`, the default, answers live on the warehouse, provided its
    upstream is healthy. If the upstream is broken (it fails its own contract), the source is
    refused. Under `freshness.fallback="refuse"`, the opt-out for a source whose live query costs
    too much, it is refused, `409 SOURCE_REFUSED`, instead of running live: with
    `load-table-unbuilt` before its first build, `load-table-withdrawn` once its table is taken
    out of serving for drift, an incompatibility or an edit that points its connection elsewhere, and `load-table-expired` past its bound. The declared fallback alone decides: a fallback a host's
    manifest entry still carries is ignored (on the bind, the stored-answer retry and a covering
    rollup, view or query alike), as a window or max it carries is. A table
    several sources share takes the strictest fallback: one that declares `refuse` refuses for all
    of them. A `refuse` rollup, persisted view or named query refuses
    the queries it covers the same way, also when its table has no address: it reads a `virtual()`
    source, or the columns of a table it reads, or the type of one it reads, could not be read when the
    package loaded. A persisted view covers only a call on the source that declares it, and a named
    query only a call by its name: the view called on an extension or a renaming of that source, and
    a source built on the named query, never read the stored table and answer live. Every source that extends or joins a refused source is refused with it, at any depth, in its own file or
    another, and so is an extension that a query writes or declares. A source whose own stored table
    serves is answered from that table, and one that a query itself declares over it still answers
    live meanwhile. A query that declares or extends a source in its own text is refused by the names
    that this text holds, so also when one is only the name of a field, or of a source it does not
    read;
  - an **extract or ingest** source, whose data lives only in its copy, has no warehouse to fall
    back to, and is refused: `409 SOURCE_REFUSED` with `load-table-expired` or the finding;
  - a **dbt-provided** source (a `#(pipeline) dbt=` injection point) is refused the same way, in
    place and in generations mode alike: a pipeline output is never live, since it has no Malloy
    query behind it, only the relation the pipeline wrote, and its fallback is `refuse`, fixed
    (decided, planned; [freshness](freshness.md#5-open-decisions), Decision 13). In place this is
    new, and not built yet: when dbt in place is built, a source past its bound is refused, as in
    generations mode. A warehouse-backed stored table over a dbt output keeps its own fallback
    above, its own query reading the dbt relation.
- **A rollup** follows the same rule for the queries it covers. A query the rollup cannot answer
  (a `select:` or `index:` stage, or a `having:` that aggregates, say) falls to its base source,
  which follows the same rule under its own fallback, whether or not the rollup's table is built:
  an unbuilt or expired `refuse` rollup refuses only a query it covers.
- **A plain source with no stored table** over a broken upstream is refused, whole-source with its
  dependents.
- **During a dbt run,** [dbt roadmap S7](dbt-roadmap.md#the-open-source-primitives) applies: within
  the bound the last good table answers; past it, a warehouse-backed source under `live` answers
  live, marked `upstream_rebuilding`, and an extract, ingest or dbt-provided source is refused.

`refuse` changes only the case where no stored table satisfies the contract: within the bound,
the table still answers, marked stale past the window ([freshness](freshness.md), Decision 6).
`stale_ok` was retired in 0.25.0, read as `refuse` past the bound with a load warning, and fails
the load from 0.28.0, which names the fix: write `refuse`. Within the bound the table serves stale
anyway.

This replaced two behaviours in 0.25.0: a source whose upstream changed under its table
no longer answers live while its table is within its bound, and a stale rollup is no longer skipped while it satisfies its contract.

**Before a provider's first build,** a reader answers that provider's awaiting code
(`SOURCE_REFUSED` with `load-table-unbuilt` since 0.25.0, for an extract and, later, an ingest
source). Each answer's body
carries `{handle, provider, …}` in one shape.

**Expiry is a contract break.** Publisher tracks `dataAsOf + freshness.max` for each bound stored
table and extract generation. A stored table that declares a freshness window and no
`freshness.max` takes a default bound of twice its declared window, unless the author sets one, and is
treated past it exactly as past an explicit bound ([freshness](freshness.md), Decision 12). At that instant it removes the stored table's binding, with
`load-table-expired`. A warehouse-backed source then answers live if `live` applies and its
upstream is healthy, and is refused under `refuse`; an extract, ingest or dbt-provided source is refused, `409 SOURCE_REFUSED` with
`load-table-expired` (a dbt-provided source: planned, freshness Decision 13). The binding heals when a new build lands and passes the check. Every replica computes the instant from the same
binding record, so no replica answers differently and nothing is retried on another replica.
Staleness stays separate: past the window and within the bound, the table still serves, marked
stale on the path report's `servedBy` and in the access record (`stale: true`), and the handle stays bound ([§1](#1-the-rule-and-its-terms)). An
extract follows the same rule: in 0.25.0 its `EXTRACT_EXPIRED`, and that answer's retry on another
replica, are replaced by this refusal.

**A source heals** when the check passes again: the runtime binds the handle back to its resolved
target, the record says `healed`, and the source serves. No reload: the path is unchanged.

## 6. Drift and recovery

**What each change does.**

| Change after publish | What happens |
| --- | --- |
| A contract column is dropped or renamed | `load-type-field-missing`: the handle is refused, its sources and their dependents answer `SOURCE_REFUSED`, and the rest serves |
| A table or view is dropped | `load-table-missing`: the same, for every source on it |
| A contract column changes Malloy type | `load-type-field-mismatch`, for declared and inferred contracts alike |
| A column widens under an inferred contract (`INT` → `BIGINT`, `DECIMAL(10,2)` → `DECIMAL(18,2)`) | the warning `load-type-field-widened`; the input is accepted |
| A column narrows under an inferred contract | `load-type-field-mismatch` (`BIGINT` → `INT`, `DECIMAL(18,2)` → `DECIMAL(12,2)`), with one exception: a decimal that becomes the database's default one, and that Malloy still reads as the same kind of number (`BIGNUMERIC` → `NUMERIC` on BigQuery; `DECIMAL(20,0)` → `DECIMAL(10,0)` on Databricks; `DECIMAL(38,0)` on Trino, `DECIMAL(18,0)` on SQL Server, `DECIMAL(18,3)` on DuckDB), or a SQL Server `FLOAT` that becomes `REAL`, is accepted with the warning `load-type-field-narrowed`. A change of kind is a mismatch |
| A column reads, on a new release, as another spelling of the same type (a native-type synonym, another case, or another Malloy reading of one native type) | the warning `load-type-field-remapped`; the input is accepted ([below](#a-contract-captured-by-another-release)) |
| A column outside the contract changes | nothing |
| A column is added to a table or query an inferred contract reads | the information finding `load-input-columns-added`, naming each column in `detail.columnsAdded`. Nothing is refused: the version's contract, fixed at publish, does not hold the column. Publish a new version to serve it. Never for a declared contract (`virtual('h')::T` or `table('t')::T`), whose type names its columns on purpose |
| A field is added inside a record the contract covers | refused, until Malloy compares records by subset; not on Snowflake, where the members are sampled |
| A column a gate compares loses its deterministic collation | `load-gate-collation-unsafe` (not built yet), at once; collation is read per column where the warehouse exposes it (Postgres, Snowflake) and from the dataset's catalog on BigQuery, and an unreadable catalog is `load-table-unreadable` |
| A grant is revoked, or a table is no longer visible to the connection | `load-check-incomplete` (0.25.1): the handles keep their verdicts, and a query fails at the warehouse until the grant is back. On Postgres, whose schema read answers a missing grant as it does a missing table, it is `load-table-missing` |
| The database is briefly unreachable | retried; never refused for an outage alone |
| The upstream of a stored table breaks | the source keeps answering from its stored table, by [§5](#5-serving-and-refusal)'s rule; rebuilds fail |
| The upstream of a plain source breaks | refused whole, with its dependents |
| A managed database's tables are lost | the readers of what is lost are refused; recovery is a rebuild |
| An environment admin rebinds a handle | the version recompiles against the new target, which is checked against the same contract |

### A contract captured by another release

A contract records what the release that captured it read: each column's Malloy type, number kind
and native type, and a record's members. Since 0.26.0 it also records that release, as
`capturedBy`: `publisher`, the Publisher version, and `malloy`, the Malloy
version whose connections read the schema. `formatVersion` stays 1. A contract captured before
0.26.0 has no `capturedBy` and is read, checked and honoured exactly as one that has it; the field
is informational and never a reason to refuse a contract.

A later release, or a rollback to an earlier 0.26.0 or later one, can read an unchanged table
with another spelling (a rollback to 0.25.x has none of what follows, and refuses as 0.25.x did): a catalog reader that reports `TIMESTAMP WITH TIME ZONE` where another reported
`TIMESTAMPTZ`, BigQuery's `INT64` or its legacy `INTEGER`, Snowflake's `TEXT` or
`VARCHAR(16777216)`, `int4` or `integer`, a Malloy release that reads a `BIGINT` as an `integer`
number where another read it as `bigint`, or a nested raw type in another case. The binding check
compares such a column as this release reads both sides, and reports it, never refuses it:

- **A native-type synonym, spelling or case** on the column's dialect, when the contract and the
  read name the same dialect (across a change of dialect, only case and spacing fold): one table
  per dialect says
  which spellings name the same type (case and spacing, a synonym, a parameter list the dialect
  defaults to such as BigQuery's `NUMERIC(38,9)`, a MySQL display width, a struct member's
  quotes). A synonym is listed only where both spellings hold exactly the same values on that
  dialect: Postgres's bare `NUMERIC` is unconstrained, so it is not BigQuery's.
- **Another Malloy reading of one native type**: another number kind, `timestamp` and
  `timestamptz`, or `sql native` on one side and a type of its own on the other, in either
  direction: a Malloy release that came to understand the native type (a `HUGEINT` captured as
  `sql native` and now read as a number), or a rollback across one (the number read back as
  `sql native`). It holds when the native type on both sides is the same type, read on a dialect
  whose catalog gives the whole type: DuckDB, Postgres, BigQuery, Trino and Presto. On
  Snowflake, Databricks, MySQL (whose `data_type` drops `unsigned`, lengths and precision) and
  SQL Server, another number kind or `sql native` against a type of its
  own is a change, as before; so is any of these with no native type on either side to show the
  table did not change. A Snowflake `VARIANT`, `OBJECT` or `ARRAY` is the exception, below.
- **A record's or an array's members** read differently in the same ways, a member's
  `sql native` and a type of its own included, in either direction. The column's own native type
  shows it only when it spells its members (`STRUCT(h HUGEINT)`, `STRUCT<h INT64>`, `ROW(h
  integer)`, `INTEGER[]`; a list of a composite type such as Postgres's `address[]` does not) on
  both sides, on a dialect above. A bare `ARRAY` or `STRUCT`, which is
  all Databricks's catalog reports for a nested column, says nothing of the members: there a lost
  or retyped member refuses. On Snowflake, a table's `VARIANT`, `OBJECT` or `ARRAY` column is
  judged by that type alone, because Malloy reads its members from a sample of rows: another
  sample is no change, and gives no finding. Elsewhere, without a native type that spells them,
  each such member's raw type on both sides must show one native type.

Each is the warning `load-type-field-remapped`, naming the columns in
`detail.tableColumns`, the capturing release in `detail.capturedBy` when the contract recorded one,
and both releases in its `why`; its cause is `contract`. The contract itself is never rewritten: a
host's copy stays as the host keeps it, and the stored one is unchanged. The comparison is made in
this release's reading on every check, so a later real change from the contract still refuses.
Republish the version to capture its contract on the current release and clear the warning.

A real change still refuses: a column gone, another Malloy type family (a `number` that reads as
a `string`, a `timestamp` as a `date`), a narrowing other than those that only warn
(`load-type-field-narrowed`), or a native type that is not a synonym on
the dialect, or a reading in another type with no native type read on one side to show the table
did not change (a member's included). A widening across a synonym (`int4` to `int8`) is still `load-type-field-widened`.

A test in the repository holds this release's reader to contracts from earlier releases
(`packages/server/src/service/inputs/testdata/release_skew`). DuckDB's contracts were captured by
real loads of v0.25.0 and v0.29.6 over the fixtures' data. Each other dialect's is modelled, not captured: built
by v0.25.0's capture code over v0.25.0's Malloy type mapping of a hand-written catalog, with no
warehouse behind it. The DuckDB load gates a later Malloy, driver or catalog-reader change that
would refuse one of its inputs; the modelled contracts gate only Malloy's type mapping and this
release's comparison, since no other dialect's driver or catalog reader runs in the test. Hand-written columns spelled by one reader against another's
spelling of the same type cover the folds above. If a release's reading still refuses on upgrade,
observe mode (`refuseOnDrift` off) reports the findings without refusing while the version is
republished.

**Refusal spreads to every replica.** A replica that refuses a handle reports it in `/status`
`degraded`. Behind a host, the host records the refusal and sends it to every replica, so all of
them refuse the handle. Until it lands, a replica that has not refused it serves on its current
binding. A transient outage is retried, never refused, so one replica's refusal spreads only for a
real check failure.

**New data arrived.** An input changes when an environment rebinds a handle, an ingest commits, an
extract's generation moves, or a dbt run finishes. The producer can be Publisher's own run, an
ingest or a run of its [dbt child](dbt.md#4-plan-run-and-manifest), or a run elsewhere that calls
the route. Only the relations in `changed[]` rebuild what reads them; a relation in `failed[]` is
re-checked, and the stored tables over it keep serving. A failed input wins over a changed one: a
stored table that reads any relation in `failed[]` keeps serving its last good table, even when
another of its inputs is in `changed[]`, so a partial write never reaches a rebuild. On the external path that
holds only from the batch on: Publisher does not know an external run has started, so a partial
write it makes can reach a rebuild that another input's event starts before its batch arrives,
until S7's run-started call ([S7](dbt-roadmap.md#the-open-source-primitives), open for external
runs) closes that window. Three
refinements:

- **The hold outlasts the batch.** A relation that failed only because its generation did not
  bind was never seen by readers, so its hold lifts as soon as a later generation binds with it,
  rebuilt or cloned. For a relation dbt wrote in place, the hold stays on until it is shown complete: a
  later run that reprocesses what failed, not merely one that succeeds. A schema re-check does not
  lift it, and neither does an ordinary incremental run, which can succeed while earlier failed
  microbatch batches older than its `lookback` stay unwritten. dbt's own means are `dbt retry` for
  the failed batches, or a backfill of their time range with `--event-time-start` and
  `--event-time-end`; who runs that recovery is open ([dbt §11](dbt.md#11-open-decisions),
  Decision 6).
- **Views over selected relations count as selected.** A dbt view the run did not select but
  that reads a selected relation (found from the committed manifest's dependencies) changes when
  that relation does, so the holds below cover it, and the batch names it in `changed[]` or
  `failed[]` with the relation it reads. A view that reads any relation in `failed[]` is named
  only in `failed[]`, with the failed relation, even when another relation it reads succeeded.
- **A dbt child run holds what reads its relations.** Before the child writes, Publisher waits
  for every stored-table build already in progress that reads a relation the run selected to
  finish, so no build reads a relation while dbt writes it. While the run is in progress, a build
  of such a stored table that starts any other way (on demand through `…/materializations`, on a
  schedule, or in another package that reads the relation as a plain table) waits too, until the
  run's batch arrives with the relation outside `failed[]`, or its hold clears; in-place writes are claimed for the environment, not
  only for the writing package. While the run is in progress, such a
  stored table is not rebuilt by any event, another producer's included, until that run's batch
  arrives ([S7](dbt-roadmap.md#the-open-source-primitives)). An event held this way is kept, and
  replayed when the hold clears, so a change to another input is not lost when the dbt relation
  turns out unchanged (`no-op`).

In the dbt child's generations mode the batch follows the binding: a run whose generation does not bind names everything it selected in
`failed[]`, except a planned snapshot, which writes outside the generation and stays in
`changed[]` when its own outcome passed ([dbt §4](dbt.md#4-plan-run-and-manifest)). Each producer emits one event, **new data
arrived**, once per run, as a batch: `{changed[], failed[], asOf}`, each item shaped like a
`TableRead` plus its handle. A run that lands `orders` and then `customers` therefore never rebuilds
a reader that joins them in between. The dbt roadmap's
[S6](dbt-roadmap.md#the-open-source-primitives) `table-changes` core is the one implementation, and
every producer calls it. The package version does not change. The affected handles are checked
again, and the stored tables that read them rebuild: by the data-version rule where one exists (a
lake table's snapshot id), and with `forceRefresh` where one does not.

**A new extract generation rebuilds nothing.** Its readers answer from the new generation once it
binds, with no build and no recompile, and no stored table over a reader is rebuilt, because none is
ever built: a stored table over an extract's reader is refused at load
([extracts](extracts.md#stored-tables-over-an-extract)). For a new generation the event drives only
the re-check of the affected handles.

Data tests written `on="data"` and a refresh-on-change trigger would subscribe to the event; both
are pending the annotation pass on freshness and schedules ([freshness](freshness.md)).

**Recovery.**

- **A check passes, and the handle is bound back.** Healing is the pin-time flag, so it needs no
  reload. A refusal one replica saw in error heals everywhere on the next passing check.
- **A lost built table heals by a rebuild.** `load-table-missing` on a source with a stored table
  starts a full build of that source, deduplicated and counted against its failure budget. If the
  managed database itself is gone, the build starts once it is restored.
- **A broken upstream of a stored table heals when the next build succeeds:** the rebuilt table is
  bound and fresh.
- **A changed contract means a republish.** If the change upstream is intended, the refusal's
  `fix` says to restore the column, or to republish to adopt it.
- **A refused source keeps its last good table.** It stays in the build plan's refused sources with
  its code as the reason, so its last good table is not reclaimed while it is refused.

## 7. The read

`GET …/versions/{v}/inputs` lists one row per `{connection, handle}` the version reads, from the
binding record: the relation it resolved to, the provider's kind and scope, the reason and the step
that resolved it, the contract and its origin, the verdict and its findings, `dataAsOf` and
`dataVersion`. The `extracts[]` status rows are this row filtered by provider kind. Ingest proposes
generations ([ingest](ingest-design.md#3-the-streams-table)), with a `kind` on the extract status row; that is a proposal, not
today's behaviour. The Console, an agent and lineage read it to answer "where does this source's data
come from?".

## 8. How Publisher builds it

**The contract-backed connection.** Publisher compiles every source on a table against the
version's stored contract, never a live schema fetch. The mechanism is plain `table()` plus a
connection that answers Malloy's `fetchSchemaForTables` from the stored contract. Malloy fetches
every table schema through that call, and Publisher already answers it for other purposes (the
extract-bound connection, and the load pool's schema handler). A probe on Malloy 0.0.442 compiled
`table('x')` from a supplied schema and kept `id` as a bigint. So:

- drift never becomes a compile error;
- bigint survives, which `virtual()::T` loses today;
- records, arrays, `timestamptz` and `sql native` types are kept;
- no `##! experimental.virtual_source` line is needed.

A declared `table('t')::T` compiles against `T`. The same connection answers
`fetchSchemaForSQLStruct` for a `.sql()` source from its whole-output input contract. For a handle bound
to a target other than its own path, it answers with the bound target's path, so the compiled SQL
reads the target, and the rebind recompiles the version
([§3](#refusal-is-a-flag-a-rebind-is-treated-like-a-republish)). **Probed and confirmed on Malloy
0.0.442:** the answered definition's `tablePath` drives the `FROM`, and the `connection` in the
answer decides which connection runs the query. A rebind to another connection is refused by Malloy
inside a join; a re-path on the same connection through a join works. Malloy does not validate the
answered path, so Publisher validates it before answering ([§9](#9-decided-and-open), item 22).
Authoring paths (`compile_model` at `file` and `package` scope, a
newly written `table()`) keep fetching live.
For a literal `conn.virtual()` handle, the output is
still the `virtualMap` Malloy compiles with, built from the binding record for each compile. On a
new replica's first compile, before any record has reached it, the map comes from steps 2 to 4 of
the resolution order (a replica runs no fixtures): the package's own providers from its text, the
environment targets its placement carries (I16; environment bindings on `virtual()` handles wait on
[Malloy ask 5](#appendix-d-publisher-work-and-malloy-asks)), and the runtime default for the rest.

**A version's load compiles without opening a connection** (0.30.0). Beside the schemas, a compile needs each
connection's dialect, type and digest, which come from its settings, so a database that is down does
not fail a load whose contract holds what it reads. That covers the served copy, and an extract's
readers, which compile against the target's schema in the contract. Still opened: a `publisher`
connection, whose dialect is its remote's; the package's own `duckdb` sandbox; a connection the
package extracts into, which the extract binder reads; the binding check, which reads the live
tables and reports what it finds ([§4](#4-the-binding-check)); a run, which builds; and a compile on
the main thread, which looks its connections up though it reads no schema from them. The schema a
stored table is written to is checked at publish, as a warning, and by the build, not at a load.

**Column reads.** Malloy's `expandedFieldUsage` gives the columns a version reads. It is transitive,
and covers views, named queries, builds and the `on` and `where` of joins, but it is internal: it
is read through the compiled model definition. Gates are compiled as a synthetic `where:` so their
columns enter it (today gates are lexed). The exported surface after `accept:` and `except:` is
read precisely. An opaque read widens the contract, and a `.sql()` source gets a whole-output
contract ([§2](#2-contracts)). Malloy's read sets and column lineage would replace the internal read
([Appendix D](#appendix-d-publisher-work-and-malloy-asks)).

**The governance fix.** Governance's `relationReads` throws for a virtual relation today, which
refuses every gated virtual source and turns off freshness and gate-table reads for it. It gains a
case for a handle.

**Model info.** `modelInfoOf` compiles every query to SQL only to read its output schema. It
compiles through the contract-backed connection, as the load does.

**Two settings carry the rollout.** This change (#2501) adds both to the settings registry, on by
default:

- `strictPublish` (`PUBLISHER_STRICT_PUBLISH`, `--strict-publish`): a publish loads strictly,
  refusing on an error-severity finding and returning warnings ([§4](#4-the-binding-check), "Strict
  loads"). A publish request's `strict` parameter overrides it for that request, and a request
  carrying a `contractLocation`, a placement, is not strict unless it says `strict=true`. A host's
  publish or re-publish of a version without a `contractLocation` gets `strictPublish`, so it sends
  `strict=false`.
- `refuseOnDrift` (`PUBLISHER_REFUSE_ON_DRIFT`, `--refuse-on-drift`): a published version whose
  binding check fails on a later load refuses only the sources the failure breaks, with
  `SOURCE_REFUSED`, and serves the rest. Drift never refuses a file: `MODEL_REFUSED` is only for a
  compile failure on a non-strict reload of an accepted version ([§5](#5-serving-and-refusal)). Off is
  observe mode (decided item 36): the check only reports its findings, and nothing is refused. The
  version still compiles from its contract, so until a new version is published or the setting is
  turned on, a source over a column whose type changed answers with the old type, and a gate that
  compares that column uses the old type. It is independent of `strictPublish`: a strict publish refuses on an error finding
  either way.

**What #2372 brings, and what it drops.** #2372 is re-scoped by this design (I9). It closed unmerged
on 2026-12-10, and I9 was built in #2501 (0.25.0); this is the re-scope as written. It keeps:

- `wholeFileRefusal`, which refuses one model file whole (`MODEL_REFUSED`), with
  `load-import-refused` when what failed is a file it imports, for the one case
  [§5](#5-serving-and-refusal) allows: a compile failure on a non-strict reload of an accepted
  version;
- `driftRefusals`, the dependency walk over the compiled model that refuses the definitions a
  drifted table or column reaches, and everything that extends, joins or queries them;
- the table half of `planReads`, keyed by handle rather than by table path (its column half goes:
  columns come from the contract, [§2](#2-contracts));
- the finding `id` hash (`loadFindingId`: the first 16 hex characters of a SHA-256 over a fixed
  eleven-element JSON array), with its published test vector.

It drops `load-type-changed` and `load-gate-compare-changed`, which [Appendix A](#appendix-a-codes-and-warnings)'s
codes replace, and the tolerant load with `load-compile-failed`. A compile failure is reported as
the compile error itself, never as drift ([§4](#4-the-binding-check), "Strict loads"), so #2372
must not emit `load-compile-failed`: `wholeFileRefusal`'s branch that returns it goes.

## 9. Decided, and open

Decided:

1. **A package's own provider comes before the environment,** and the two never supply one handle:
   [§3](#the-resolution-order).
2. **The type steers dlt.** An ingest passes the type's declared columns and types to dlt as
   column hints, from Malloy types alone, so the table is created in the declared types from the
   first run, and a field declared `string` lands as a string. The mapping: `number` to `double`,
   `string` to `text`, `boolean` to `bool`, `date` to `date`, `timestamp` to `timestamp` with the
   `timezone` hint false, `timestamptz` to `timestamp` with the `timezone` hint true (dlt's
   default), and the integer and decimal kinds once Malloy has them. Two guards: the child sets
   dlt's schema contract to `data_type: "freeze"`, so a value that does not fit a hinted column
   fails the run rather than landing in a variant column (`created_at__v_text`); and the check
   before commit still runs, for a declared column the source never sent and for nullability.
   Hinting only where dlt's own type is wider was rejected, because the table's types would then
   depend on the first batch.
3. **Cross-package references are on ice.** No reader resolves another package's provider, so no
   resolution step and no spelling exists for one. A contracts package shared across packages waits
   with them.
4. **No `#(column) type=` until Malloy declares number kinds.** Malloy's `type:` and casts are
   logical (`number`), so a physical-type tag would be a Publisher side channel standing in for
   Malloy. `#(column)` keeps only `compare=`, and `type=` stays `column-unknown-key`, as it is
   today, until Malloy can declare a bigint in a `type:`
   ([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216)) and read and
   declare DECIMAL precision and scale
   ([malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)). Then the declared
   `type:` carries the kind, and no tag is needed. Neither a provider nor `dbt import` writes one.
5. **In a type an ingest lands, integer ids and exact money amounts are declared `string`** until
   then: an integer id that may exceed 2^53, and a money amount that must stay exact. With the
   column hints above, they land as strings. (A type over a relation another provider made must
   match that relation's columns; this rule is for tables an ingest creates.) A string loses
   nothing for an id, which is compared and joined, never added, and a silently wrong id or amount
   is the worst kind of wrong answer. The cost: when Malloy is fixed, switching back is a
   column-type change, so the table needs a rebuild or a migration; until then a join to an integer
   id needs a cast, and arithmetic on an amount needs one too.
6. **A declared `number` over a bigint or a wide decimal warns.** Until #3216 and #3330 land, a
   **declared** `number` over a bigint, or over a decimal beyond 2^53, is accepted with the warning
   `load-type-field-precision`, not refused as `load-type-field-mismatch`. Never on an inferred
   contract, which keeps bigint as a number kind; a decimal there reads as Malloy reads it live
   today. The warning carries `detail.provider`, says that values beyond 2^53 are rounded when read
   through Malloy, repeats on each load and shows in `/status`. A source over that column already
   reads it as `number` today, so refusing the pair would refuse what is already served. Ids known
   to exceed 2^53, and exact money, are still declared `string` (item 5). Ingest is unaffected: its
   hints map `number` to `double`. When #3216 and #3330 land, the type can say the kind and the
   warning goes.
7. **Refusal is whole-source, permanently,** with no field-level partial answers:
   [§5](#5-serving-and-refusal).
8. **Freshness is part of the contract:** [§4](#4-the-binding-check), "The binding contract includes
   freshness". Past its bound a stored table loses its binding, and the source answers as
   [§5](#5-serving-and-refusal) says; the keys follow [freshness](freshness.md).
9. **Every `conn.table('t')` is an input** with the table path as its handle and a contract,
   declared by the author or inferred at publish and stored in the version. It compiles through a
   contract-backed connection that answers Malloy's schema fetch from the stored contract, never a
   live fetch, keeping bigint as a number kind and storing each column's native type beside it.
   Authors' files are never edited. Literal `virtual()::T` text for these waits for #3216 and
   #3330.
10. **An inferred contract covers what the version depends on:** referenced columns, gate columns
    (each gate compiled as a synthetic `where:`), exported columns after `accept:` and `except:`
    (only `index.malloy`'s exports in a curated package) and columns builds read. A `.sql()` source
    gets a whole-output input contract; a table read through raw SQL expressions or a `%{}` embed widens
    to all its columns. It changes only on republish, and per draft checkpoint.
11. **The runtime owns every binding,** one record per `{version, handle}` with its provider,
    target, reason and time, read by `…/inputs`. The runtime default is recorded with reason
    `runtime-default`, so no handle is ever unbound. Refused and back is a pin-time flag with no
    reload; a rebind to another target recompiles the version, coordinated by the host like a
    reload. Only the runtime (to refused and back) and environment admins rebind, never a request.
12. **Drift is detected** by a catalog check after a load, on a re-check, on a periodic sweep, when new
    data arrives, and when the warehouse rejects a query. Between checks, a changed column type may
    serve wrong values and a dropped column fails at the warehouse rather than as a 409; the
    sweep's cadence bounds that.
13. **A source is refused only when no binding satisfies its contract.** Within its bound a source
    serves from its stored table; with no stored table satisfying it, a warehouse-backed source
    answers live under `live` with a healthy upstream, and an extract or ingest source is refused:
    [§5](#5-serving-and-refusal).
14. **Codes:** [Appendix A](#appendix-a-codes-and-warnings).
15. **The contract is stored twice:** a generated `contracts.malloy`, stored with the version and
    distinct from the package's authored `contracts/<connection>.malloy` files (one `type:` per handle, with
    comments where type text loses a native type) that authors can read and copy, and the machine
    form Publisher compiles against. The machine form goes when #3216 and #3330 land.
16. **A declared contract that omits a column the model reads rejects the publish.** A version
    published before contracts has its contract captured once: behind a host by the host's one-time
    capture load, standalone by its first load; a worker given a `contractLocation` never infers its
    own ([§2](#2-contracts)).
17. **A build checks its origin against the contract before it starts;** a mismatch fails the
    build, never the serving table. Built in 0.30.0 for a type that changed with DuckDB's release only
    ([§4](#4-the-binding-check)). An environment rebind runs the binding check before it applies,
    and a binding no version reads warns.
18. **Wide exported sources.** An inferred contract covers the whole exported surface. An author
    narrows it by curation, with `accept:` and `except:`.
19. **Contract size has no cap.** A load warning, `load-contract-large`, fires above a threshold,
    naming the contract's column and table counts. The threshold is a setting.
20. **Gate collation:** [§4](#4-the-binding-check), "The collation rule".
21. **A rebind to a different target is treated like a republish:**
    [§3](#refusal-is-a-flag-a-rebind-is-treated-like-a-republish).
22. **Re-pointing a handle through the schema answer works** (probed and confirmed on Malloy
    0.0.442, formerly open): the answered `tablePath` drives the `FROM`, the answer's `connection`
    runs the query, a rebind to another connection is refused by Malloy inside a join (a
    same-connection re-path through a join works), and Publisher validates the answered path
    itself, since Malloy does not: [§8](#8-how-publisher-builds-it).

Open:

1. **Decision 1 (decided for 0.25.1): a confirmation delay before a missing table is refused.**
   Every load and re-check reads a missing table again after a fixed delay of a few seconds, not a
   setting, and refuses only if it is still missing ([§4](#4-the-binding-check)). The collation
   rule takes no delay.

Decision 2, re-pointing a handle through the schema answer, was probed and confirmed; it is decided
item 22.

Decided 2026-12-12, for the enforcing release (0.25.0):

23. **Two pull requests:** enforcement (I7, I9, F-58 isolation and the items held from observe
    mode), then stored tables under the contract and the push (I8, I13), with I10 and I11 as their
    own commits in the second.
24. **A check that could not finish keeps the previous verdict.** An input the check could not
    fully read by the load's deadline, or whose read failed without saying the table is gone
    (unreachable, busy, out of sessions, rate-limited, its statement timeout, a permission denied, a
    schema, dataset, database or catalog missing, a credential, extension or download failure, or an
    error Publisher does not know), reports the warning `load-check-incomplete`. A failed read
    refuses only as `load-table-missing`, when the database says that one table is not there, or,
    since 0.30.0, as `load-sql-refused`, when DuckDB says a `.sql()` input's own SQL is wrong
    (0.25.1; 0.25.0 also refused a permission denial as `load-table-unreadable`, and read any "does
    not exist" or "not found" as a missing table). It never heals a refused handle and never refuses
    a bound one; on a first load it is bound, with the warning.
25. **A `table('t')` and a `virtual('t')::T` of one handle are two inputs,** each held to its own
    contract, with one refused flag per handle: a failure under either refuses every reader of the
    handle.
26. **No silent re-capture.** A contract that cannot be read (a recorded location, a stored contract,
    the store) reports the warning `load-contract-unreadable` (cause `contract`) and the version
    compiles live, unchecked. It is captured again only by a reload with `strict=true`, which is
    allowed for it. A readable stored contract this server captured itself is never captured over: the
    capture load answers it as it is. When the store itself could not be read (a transient error,
    not a stored contract that does not decode), the version is re-checked on Publisher's own timer,
    with its backoff, until a load reads the store (0.25.2; before, it served unchecked until its
    next load).
27. **`MODEL_REFUSED` applies only where there is no previous model.** A reload whose file fails to
    compile keeps serving the model it compiled before, stale, as today.
28. **I8's breaking changes ship in 0.25.0:** `stale_ok` retired, `EXTRACT_EXPIRED` replaced by
    `SOURCE_REFUSED` with `load-table-expired`. The load warning for a retired `stale_ok` is
    `freshness-stale-ok-retired`.
28a. **The declaration alone decides a table's freshness, for every kind** (decided 2026-12-12;
    host overrides removed 2026-12-13): a `#(materialize)` source, a rollup, a
    persisted view or query and an extract each read `freshness.max` from their own declaration,
    never inherited, and their window and fallback from their resolved declaration. A build
    manifest carries a table's `dataAsOf` and nothing else about its freshness: a window
    (`freshnessWindowSeconds`), fallback (`freshnessFallback`) or max a host still sends on an
    entry is ignored, neither obeyed nor refused, and no run writes one. An extract resolves to
    `refuse`, fixed. A table with a window or max whose `dataAsOf` is missing or cannot be read is
    aged from the epoch, so it is expired, never fresh: `live` answers live and `refuse` refuses
    (0.26.0; before, only a `refuse` table read so). The
    bound is the declared max, or twice the declared window when no max is declared, by one
    resolution rule for every kind. `neverLive` is derived from `fallback = refuse`, not from the
    kind. A table several sources share takes the strictest fallback: `refuse` when any one of
    them declares it, so it refuses for every source on the table (decided 2026-12-12).
29. **The whole binding record, with its generation, travels on the placement** (I16), not only
    the environment targets, so a new replica starts converged.
30. **The applied generation is in `/status`** (`appliedGeneration`, per version), and a host routes
    to a replica once it has applied the record; **a compile started under a superseded generation
    never becomes active.**
31. **"New data arrived" is an internal entry point only** (`recheckHandles`) until dbt-roadmap S6
    adds its producers; no route.
32. **A join cycle of stored sides is refused at plan as `stored_join_cycle`** (not
    `cross_connection_cycle`: a cycle can be on one connection).
33. **A stale push answers `409 INPUTS_GENERATION_STALE`** with the applied generation, and applies
    nothing.
34. **Standalone, the binding record is recomputed by each check.** Since 0.30.0 the last check's
    findings and verdicts are kept per version ([§4](#4-the-binding-check)), so a load starts from
    them and answers before its own check ends.
35. **A capture load is admitted as any load is:** memory admission, then a package-load worker.
36. **`strictPublish` and `refuseOnDrift`** are registry settings, both on by default;
    `refuseOnDrift=false` is observe mode (report only), the switch that turns refusal off. From
    0.30.0 a version compiles from its contract under either.
37. **Past its bound, a warehouse-backed source over a broken upstream is refused,** never
    answered live.
38. **A DuckDB column is compared by the name DuckDB 1.x gave its type**, at any depth, so a contract
    captured on 1.x or on 2.0 holds on the other: `"NULL"` is `INTEGER`, or `JSON` from a JSON file;
    `TIMESTAMPTZ_NS` is `TIMESTAMP WITH TIME ZONE`; and, outside a table, `TIME_NS` is `TIME`. A
    column that was null in every row and later holds values of another type is refused, as before. So is
    a JSON file's time with a zone, a `TIMESTAMP` in 1.x and a `TIMESTAMP WITH TIME ZONE` in 2.0: its
    text and its comparisons differ, so an old version's filter over it could let more rows through.

Pending elsewhere: freshness and schedule keys on providers, and which checks subscribe to "new
data arrived", wait for the annotation pass ([freshness](freshness.md)). A host's sweep cadence and caps are the host's.

## Appendix A: codes and warnings

A finding about one input carries `detail.provider` and `detail.virtualName`, the handle; one about
that input's contract also carries `detail.contractOrigin`. `load-virtual-source-bound-twice` names
one handle, so it carries `detail.virtualName`, and its `detail.provider` names both suppliers, the
environment and the package's provider; it omits `detail.contractOrigin`. `load-nothing-servable`
and `load-curation-refused` concern no single input, so they omit all three. Each v1 reason is its
code upper-cased.

| Code | Severity | When | Refuses |
| --- | --- | --- | --- |
| `load-type-field-missing` | error | a contract field is absent from the bound table | the sources on the handle, with dependents |
| `load-type-field-mismatch` | error | a contract field is present with another Malloy type, or, for an inferred contract, another kind or a narrower native type that `load-type-field-narrowed` does not name; another kind or a zoned-timestamp reading over one native type is `load-type-field-remapped` | the same |
| `load-type-field-widened` | warn | under an inferred contract, a column widened (`INT` → `BIGINT`, `DECIMAL(10,2)` → `DECIMAL(18,2)`) | nothing |
| `load-type-field-narrowed` | warn | under an inferred contract, a decimal column became the database's default decimal, which holds less and which Malloy still reads as the same kind of number, or a SQL Server `FLOAT` became `REAL`; since 0.31.0, before which it was `load-type-field-widened` | nothing |
| `load-type-field-remapped` | warn | under an inferred contract, a column reads, on this release, as another spelling of the same type than the release that captured the contract read (a native-type synonym on its dialect, another case, another number kind or zoned-timestamp reading over one native type, `sql native` on one side and a type of its own on the other over the same native type, in either direction, a record's or an array's members likewise); cause `contract`, `detail.capturedBy` the capturing release when recorded ([§6](#a-contract-captured-by-another-release)) | nothing |
| `load-type-field-precision` | warn | a declared `number` over a bigint, or over a decimal beyond 2^53; values beyond 2^53 are rounded. Never on an inferred contract | nothing |
| `load-table-missing` | error | the bound table does not exist: the database's own error for that one table (DuckDB's `Table with name … does not exist`, Postgres's `relation "…" does not exist` or db-postgres's empty schema read, BigQuery's `Not found: Table`, MySQL's `doesn't exist`, SQL Server's `Invalid object name`, Databricks's `TABLE_OR_VIEW_NOT_FOUND`, Trino's `Table '…' does not exist`, a local file not found), still missing on a second read a few seconds later (0.25.1) | the sources on the handle, with dependents |
| `load-sql-refused` | error | DuckDB says the SQL of a `.sql()` input is itself wrong: a syntax error, or, under a contract captured on DuckDB 1.x, a function it does not have or one that does not take the types it is given (0.30.0). Under a contract captured on DuckDB 2.0, or once a check has read the input on it, the last two are `load-check-incomplete`: the SQL ran there, so the data made it fail, as a CSV with no rows yet does. DuckDB's error can name values, so only the server log carries it. The timer re-checks it, since the types an input is read with can come back | the same |
| `load-table-unreadable` | error | a declared contract's type check failed other than by a missing field or a type mismatch, or an extract the binder refused with no code of its own. Since 0.25.1 a read the database refused (permission denied, or Snowflake's `does not exist or not authorized`) is no longer reported as it: it is `load-check-incomplete` | the same |
| `load-connection-unavailable` | error | not reported by the binding check in 0.25.0: a read that fails without saying the table is gone, an unreachable connection included, is `load-check-incomplete` | the same |
| `load-table-unbuilt` | error | a stored table whose `freshness.fallback` is `refuse` has never been built here, so no stored table satisfies its source's contract | the source, with dependents, and a query a `refuse` rollup, persisted view or named query covers, until a build lands and passes the check: never answered live ([§5](#5-serving-and-refusal)) |
| `load-table-withdrawn` | error | a stored table whose `freshness.fallback` is `refuse` was built here but taken out of serving for drift or an incompatibility (its table no longer holds what its contract records, or could not be read), or because an edit pointed its connection elsewhere and the build plan has not been made again yet | the source, with dependents, and a query a `refuse` rollup, persisted view or named query covers, until a build lands and passes the check, or a read finds it unchanged: never answered live ([§5](#5-serving-and-refusal)) |
| `load-table-key-conflict` | error | two stored sources with the same SQL share one Malloy build key, and the bound manifest gives them different tables (or binds one and refuses the other), so a query that reads the key would read one source's table for the other. New in 0.26.0. Both tables may be healthy, and a build alone does not clear it: the host must send one, binding a manifest in which a single entry claims the key | a query whose compile reads the key, other than through its own answer's table, until the host binds such a manifest; never answered live |
| `load-table-entry-missing` | warn | a host's manifest is bound to the version and has no entry for a stored table its build plan holds (the table's serve verdict is `awaiting_build`). New in 0.27.1. On `/status` `inputFindings` with the host-only `manifestEntry` naming the source (`sourceName`), its address (`sourceEntityId`), its connection, and a rollup's authored `name=` (`tableName`); `message` and `why` name nothing. Its `detectedAt` on `/status` is the first read that found it, held across the copies a re-check or sweep loads. Clears once a bound manifest holds an entry for it that this server binds, or the manifest is cleared. Never on a standalone server's own run store, which binds what it has built | nothing itself: the source answers by its `freshness.fallback`, live, or `load-table-unbuilt` under `refuse` |
| `load-table-entry-declined` | warn | as `load-table-entry-missing`, but the bound manifest does hold an entry for the table and this server declined it; `manifestEntry.declineReason` says why (`no_table_name`, `unusable_name`, `storage_destination`, `refused`, `address_moved`, `connection_mismatch`, `connection_unresolved`, `unquotable_name`, `build_plan_unavailable`). New in 0.27.1. Sending the same entry again does not clear it: correct the entry, or what the reason names | the same |
| `load-table-expired` | error | the bound stored table or extract generation is past its freshness bound (`dataAsOf + freshness.max`), on the clock | an extract or ingest source, with dependents, until a new build lands and passes the check; a warehouse-backed source answers live under `live` with a healthy upstream, and is refused under `refuse` or with a broken upstream ([§5](#5-serving-and-refusal)) |
| `load-gate-collation-unsafe` (not built yet) | error | a column a gate compares has a non-deterministic collation | the gated source, with dependents |
| `load-virtual-source-bound-twice` (not built yet) | error | the package provides the handle and the environment binds it too | the load |
| `load-virtual-source-unbound` (not built yet) | error | an author's literal `conn.virtual()` handle whose binding the runtime could not apply (Malloy's `runtime-virtual-map-missing` or `-invalid`). Never a `conn.table()` handle, and never a handle left without a binding | the sources on the handle |
| `load-dependency-refused` | error | a source depends on a refused source | that source |
| `load-model-refused` | error | a model file did not compile on a load of an accepted version with no previous model (a placement, a restart, a manifest bind's load); Malloy's message is its `why` (built in 0.25.0) | the file (`MODEL_REFUSED`), with its importers |
| `load-import-refused`, `load-curation-refused` | error | an imported file, or `index.malloy`, is refused; a file is refused only for a compile failure on a non-strict reload of an accepted version ([§5](#5-serving-and-refusal)), never for drift | the importer (`MODEL_REFUSED`); the whole version for curation |
| `load-nothing-servable` | error | every part is refused | nothing more: the version stays loaded |
| `load-contract-large` | warn | an inferred contract is above the size threshold; names its column and table counts | nothing |
| `load-binding-record-passed-over` | warn | a placement's or manifest bind's `bindingRecord` was not applied because the version has no input contract (its host named no `contractLocation`); cause `contract`, its generation in `detail`. The version serves live, unchecked | nothing |
| `load-contract-absent` | warn | a host's version (host-owned, or placed naming a `manifestLocation`) loaded with no contract from its host: none named (`detail.reason` `no_location`), or the only contract here is one this server captured, which a host's version is never held to (`capture_set_aside`); cause `contract`. The version compiles live, unchecked, and every load reports it until a `contractLocation` is named | nothing |
| `load-contract-unreadable` | warn | the version's contract (a recorded location, a stored contract, the store), or some of its inputs, could not be read; cause `contract`. What could not be read compiles live, unchecked, every other input is checked, and it is never captured again on its own | nothing |
| `load-virtual-type-conflict` | warn | two declarations of one `virtual()` handle type a column differently: the contract holds the first type, so only it is checked against the table | nothing |
| `load-input-type-unchecked` | warn | a stored or captured contract is refused because a declared input's type holds a column the binding check cannot declare (a `json` column, say); names the input and the columns. The version compiles live and runs with no input checks. Remove the column from the declared type, or cast it to a type a `type:` can declare. A host's placement naming such a contract is refused with 424 | nothing |
| `load-check-incomplete` | warn | the check could not read all of an input (its columns, or their native types) by the check's deadline, or its read failed without saying that one table is gone: the database or its connection was unreachable or failed for now (busy, out of sessions, rate-limited, resuming, its statement timeout), the read was refused (permission denied, or Snowflake's `does not exist or not authorized`, at any level), a schema, dataset, database or catalog is missing, a credential, extension, download or HTTP read failed, a declared input's check file found missing a table the check's own reads had found (0.25.1), or the error is one Publisher does not know; or no check has read an input DuckDB 2.0 may type otherwise since the version was published on 0.29.x or earlier (0.30.0) | nothing: the handle keeps the verdict it had, and such an input is refused, to queries and builds, until one reads it |
| `load-input-columns-added` | info | under an inferred contract, the bound table or `.sql()` query has columns its schema did not have when the contract was captured; `detail.columnsAdded` names them. Publish a new version to serve them. Never on a declared contract, `virtual('h')::T` or `table('t')::T` | nothing |

Query answers: `409 SOURCE_REFUSED`, `409 MODEL_REFUSED`, and a gate's own 403. Since 0.25.0 an
extract's reader that the extract cannot answer gets `SOURCE_REFUSED` too (`load-table-unbuilt`,
the extract's own `extract-*` code, or `load-table-expired`); 0.26.0 removed the
`detail.legacyReason` that carried the 0.24.x reason. An extract or ingest source past its
freshness bound answers `SOURCE_REFUSED` with `load-table-expired`; a warehouse-backed source answers live under `live` with a healthy upstream, and is refused under `refuse` or with a broken upstream ([§5](#5-serving-and-refusal),
"Expiry is a contract break"); in 0.25.0 this replaces `409 EXTRACT_EXPIRED` and its retry on
another replica. Load answers: [§4](#4-the-binding-check). "Binding" already names
other things in Publisher, so of these codes only `load-binding-record-passed-over` uses it. Provider codes (`ingest-*`, `dbt-*`,
`extract-*`) cover only a provider's own declaration and build failures, and `fixture-*` a
fixture's own check. A dbt binding reports the `load-*` codes with `detail.provider: "dbt"`.

## Appendix B: where bindings and contracts must reach

Since 0.25.0 the contract-backed connection and the refused flag reach author queries and the
worker's compile (I4, I7), besides served copies, rollups and views. A host can push only refused
flags so far: a binding-target change answers 400 until the re-path is built (I13). They must also reach:

- build plans: `getBuildTargets` is called with no map today, and different bindings give different
  build ids, so built tables are per binding;
- governance's `relationReads` ([§8](#8-how-publisher-builds-it)), relation keys and plan reads;
- the access record;
- indexing's sample and value queries;
- extracts, whose scan treats a `.virtual()` read as unchained today;
- `modelInfoOf`;
- a `.sql()` whose `%{}` embeds a handle, which needs a map at translation time.

The contract must reach every replica of its version. Behind a host, every placement, bind and
reload carries it (`contractLocation`), and the worker reads it in place of inference
([§2](#2-contracts)); standalone, it is read from `publisher.db`. Binding and flag changes reach
every replica through the per-version push (I13), with no reload. A new replica's first compile
takes its environment-binding targets from the placement body (I16), beside `contractLocation`;
in 0.25.0 the placement's `bindingRecord` carries the flags, and the targets wait on the re-path.

The paths that still read live are listed in [§4](#4-the-binding-check).

## Appendix C: what a declared type cannot say yet

Probed on Malloy 0.0.442. An inferred contract carries Malloy's number kind, the column's native
type and the connection's own name case, so only the last two limits apply to it.

- **Number kinds and decimal precision:** integer, bigint and `decimal(18,4)` all pass as `number`,
  hence the precision warning. Malloy's number kinds are integer, float and bigint; a live DECIMAL
  is already float.
- **Raw-type case:** `'json'` does not match `JSON`.
- **Name case:** a lowercase type, or one written against DuckDB fixtures, refuses every field of a
  Snowflake table that reports upper-case names. A fixture must use the production dialect's case.
- **Nullability:** a dropped `NOT NULL` passes, which matters for `primary_key`, join keys and merge
  keys.
- **MAP parameters:** DuckDB reports `'MAP'`, so `MAP(VARCHAR, INT)` becoming
  `MAP(VARCHAR, DOUBLE)` is not seen.

## Appendix D: Publisher work and Malloy asks

**Publisher work,** in dependency order, numbered I1 to I16 (I for inputs, so they are not
confused with the dbt roadmap's phases P0 to P5). Probed on Publisher main and Malloy 0.0.442. Sizes are
relative only: S is the smallest, L the largest; they are not time estimates. I10 to I16 are not
sized yet.

| # | What changes | Depends on | Size |
| --- | --- | --- | --- |
| I1 | **The governance fix:** a handle case in `relationReads` | — | S |
| I2 | **Column reads** from `expandedFieldUsage`; the exported surface after `accept:` and `except:`; gates compiled as a synthetic `where:`; opaque reads widen; `.sql()` whole-output input contracts | I1 | M |
| I3 | **Inferred contracts:** captured at publish and per draft checkpoint, with native types; `contracts.malloy` and the machine form; `inferredContracts` on publish and the dry run; `inputs` on the publish answer | I2 | M |
| I4 | **The contract-backed connection:** `fetchSchemaForTables` and `fetchSchemaForSQLStruct` from the stored contract on every load of a served version; a handle bound elsewhere answered with the target's path (probed and confirmed on Malloy 0.0.442; Publisher validates the answered path, [§9](#9-decided-and-open) item 22) | I3 | M |
| I5 | **Model info** through the contract-backed connection | I4 | S |
| I6 | **The binding check** in the load worker: the column comparison for inferred contracts, the check file for declared ones (each `T` emitted through `serve/served_copy.ts` `typeDeclaration`, which exists on main, extended to emit `sql native` columns), the codes, `detail.contractOrigin` | I4 | M |
| I7 | **The refusal provider:** the pin-time flag per handle, and the one pre-run hook that answers `SOURCE_REFUSED`; a rebind to another target recompiles the version | I1, I6 | M |
| I8 | **Stored tables under the contract:** serve within the bound, stale past the window; with no stored table satisfying the contract, a warehouse-backed source under `live` answers live with a healthy upstream, and an extract or ingest source is refused; rollups for the queries they cover. Replaces the live fallback on an altered upstream and stale-rollup skipping. **Built in 0.25.0** (inputs PR 2b): the bound is the declaration's `freshness.max` (every kind) or twice the window; `refuse` added, `stale_ok` retired (`freshness-stale-ok-retired`), `EXTRACT_EXPIRED` replaced. Ingest sources do not exist yet, so only extracts are refused past the bound | I7 | M |
| I9 | **Load and check surfaces:** `strict` on every load path, `/status` `degraded`, `POST …/checks`, the 409 and 422 shapes, `GET …/versions/{v}/inputs`, and the query-time and "new data arrived" re-checks; the `strictPublish` and `refuseOnDrift` settings proposed in #2372, both on by default ([§8](#8-how-publisher-builds-it)). Reuses #2372's `wholeFileRefusal`, `driftRefusals`, the table half of `planReads` keyed by handle, and the finding `id` hash; drops `load-type-changed`, `load-gate-compare-changed` and `load-compile-failed` ([§8](#8-how-publisher-builds-it), "What #2372 brings") | I6, I7 | M |
| I10 | **Builds over a joined `#(materialize)` side.** A chained build re-roots only its parent (`buildsOver`). A `#(materialize)` source it joins, rather than extends, is read from that source's origin, so its build recomputes the joined side from raw data. (A joined `#@ persist` source is already read as its persisted table, and a rollup over a `#(materialize)` base already compiles over the base's re-rooted copy.) Re-root a joined `#(materialize)` side on its table too, and treat a plan with one as needing a build copy. A join stored with `inline=` on another connection is already refused at plan, because the check compares the join's connection with the source's (`inlineRefusal`, `plan/materialize_plan.ts`: "reads another connection than the source, so one build query cannot read both"). **Built in 0.25.0:** a join the build reads (`inline=`, a `where:` through it, a join of the source a query source's query reads from; not one a query source's trailing `extend` adds without storing it) to a planned side in the same file is recorded on the plan (`joinedStored`) and re-rooted on that side's build source, which the reader's SQL, and so its address, then contains. The same holds for a `#@ persist` side, which a `#(materialize)` build had also read from its origin. A side in another file, a pair-table side, and a join with arguments stay on the origin | I8 | built |
| I11 | **Level order over joined sides.** `chainLevels` assigns the level files and the build-copy visit by parent only (Malloy's planner decides execution order), so a joined `#(materialize)` side need not be at a lower level than the build that reads it. Level by parents and every joined stored side, and refuse a cycle at plan, with the plan code `stored_join_cycle` (decided 2026-12-12). **Built in 0.25.0:** `chainLevels` levels each plan above its parent and every `joinedStored` side, and the build-copy visit and the dot-directory selection follow both; every plan on a cycle is refused at plan as `RefusedSource.reason` `stored_join_cycle`, its message listing the cycle | I10 | built |
| I12 | **Builds that span warehouse locations.** Built in 0.25.0. Before it, no plan check compared the locations of the sides a database build reads (only a `name=` container's location was checked), so a BigQuery build reading datasets in two locations failed at the warehouse. The plan reads each side's dataset location and refuses a build that spans two, with the plan code `cross_connection_location`, advising an extract of each side into one database. A build whose reads the plan cannot list (a `.sql()` source) or whose dataset location cannot be read is not checked, and can still fail at the warehouse. Publisher never moves a database-tier source on its own: the refusal advises, and the author declares the extract | — | not sized |
| I13 | **A per-version push of bindings and flags.** Built in 0.25.0 for flags, with the generation ([§3](#the-binding-record)); a binding-target change answers 400 until the re-path is built. It applies refuse, heal and a binding-target change without a reload; a target change then starts the recompile ([§3](#3-resolution-and-binding)), which the host coordinates. The host uses it to converge every replica on the binding record and to apply environment bindings; without it a refusal costs a reload, which defeats the pin-time flag | I7 | not sized |
| I14 | **The contract from the host:** built in 0.25.0. The strict load returns the contract in both forms, `contracts.malloy` and the machine form; accept it on placement, bind and reload (`contractLocation`) and read it in place of inference; a pre-contract version captured once, by the host's capture load (a reload with `strict=true`, for a version with no contract it can read; one with a readable stored capture of this content answers that capture); standalone, the contract kept in `publisher.db`. From 0.26.0 a host's placement that names no `contractLocation` captures nothing: it compiles live, unchecked, with `load-contract-absent`, until the host names one. Publisher never writes the package format | I3, I4 | not sized |
| I15 | **A dialect-rebind probe:** compile and run a source bound through the contract-backed connection to a fixture of another dialect (Snowflake to DuckDB, say), and record what holds, what fails to compile and what answers differently | I4 | not sized |
| I16 | **Environment-binding targets on the placement.** Built in 0.25.0 as the whole binding record with its generation, `bindingRecord`, on a publish and a manifest bind, carrying flags only ([§3](#the-binding-record)); the targets wait on I13's re-path, and the reload does not carry it yet. Requested by the host. The placement body carries the version's environment-binding targets, one per `{connection, handle}` → target path, for every handle whose resolution-order step 3 matched an environment binding, taken from the environment configuration, whatever the record's current reason (a refused handle's record may name the refusal provider as its target, so the target cannot be read back from the record): a handle since refused or `healed` keeps its environment target, and its refused flag still arrives by I13. They travel as a field beside `contractLocation` (`environmentBindings`), on every placement, bind and reload. The field comes from the host alone: it relays the targets the environment configuration already holds and creates no binding. Publisher authenticates no one and cannot tell a host's call from a client's, so the gateway is the sole control: it admits the field only on the host's path, never from a client ([§3](#who-may-rebind)). On a reload the targets travel on the host's own reload call, which the API spec names beside `contractLocation`'s carriers (below the table), not on the manifest bind; the client `GET …?reload=true` takes no body and carries no targets. On the manifest bind the field widens a shipped contract without breaking it: today the native `PUT …/manifest` takes only `manifestLocation`, refuses any other field with 400 and reads an absent `manifestLocation` as a clear (the legacy combined `PATCH` requires `manifestLocation`). Under I16 the `PUT` also takes the targets (as it must `contractLocation` under I14), and absent still clears, so a host applying targets to a bound version resends its `manifestLocation` in the same body; a body with only the targets clears the manifest and applies the targets. A body that omits the targets leaves them as they are; only a body that carries them changes them, so a manifest-only PUT never clears the targets. The host serializes its own writes to one version's binding (manifest and targets), as it already does for manifest binds, so a resend never reverts a newer write; the exact precondition (for example an expected-version check) is the API spec's. The placement carries the targets current when it is sent; a binding-target change the host pushes after the placement (I13) supersedes them: a compile started under a superseded target never becomes active, and the replica serves the pushed target once its recompile lands, per [§3](#refusal-is-a-flag-a-rebind-is-treated-like-a-republish)'s rebind rule. A new replica's first compile resolves those handles through them ([§3](#the-resolution-order), step 3), answering each `conn.table()` handle through the contract-backed connection with the target's path, and building a literal `conn.virtual()` handle's `virtualMap` entry from its target before that compile ([§8](#8-how-publisher-builds-it)); an environment binding on a `virtual()` handle waits on [Malloy ask 5](#appendix-d-publisher-work-and-malloy-asks), so until then I16 serves the `table()` handles only. Without I16, a placement carries `contractLocation` (I14) and no bindings, so a new replica compiles those handles against the runtime default until the binding push (I13) arrives, and can report a refusal that is spurious: it checked the default path, not the bound target. Until I16 lands, the host ignores refusal reports from a replica it has not yet sent the binding record to. **Decided 2026-12-12** (§9, items 29, 30 and 33): the placement carries the version's whole binding record with its generation, not only the environment targets; `/status` reports each version's `appliedGeneration`, which the host waits for before routing to a replica; a compile started under a superseded generation never becomes active; and a push older than the applied generation answers `409 INPUTS_GENERATION_STALE` | I13, I14 | not sized |

Publisher's API spec gains the finding schema, `inferredContracts`, `inputs`, the `…/checks` modes,
`…/inputs` and `SOURCE_REFUSED`, with the finding `id` test vector, and, for I14 and I16, the
host's placement, bind and reload calls with `contractLocation` and the environment-binding targets
in each.

**Malloy asks.** No Publisher work waits on these except where it says so.

| # | Ask | Unblocks |
| --- | --- | --- |
| 1 | Check a binding against its type, and report a binding that breaks its type as unbuildable from `getBuildTargets` | replaces Publisher's check file |
| 2 | Compare records and arrays by subset; structured `field`, `declared` and `found` on `user-type-*`; dialect name folding; a case-insensitive `sql native` compare | a field added inside a record stops being drift; findings name the field |
| 3 | Number kinds, a decimal kind with precision, and optionally nullability in `type:`; no bigint precision loss through `virtual()::T` ([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216), [malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)) | exact decimals; retires `load-type-field-precision`; contracts written as literal `virtual()::T` text without loss |
| 4 | Graduate `type:` and `::` on tables | declared contracts without `##! experimental.virtual_source` |
| 5 | Graduate `virtual()` and `virtualMap`. **Required for the final step:** author `virtual()` handles, and environment bindings on them, wait on it | environment bindings on named handles without the flag |
| 6 | `TableRead { kind: 'virtual', … }` in read sets | Publisher drops its own handle keying |
| 7 | A stable schema for sampled semi-structured columns (Snowflake `VARIANT`) | such a column compared by shape; until then it is recorded as opaque |
| 8 | Field usage as public API: read sets and column lineage | column reads without the internal model read; precise contracts for gates and opaque reads |

Compiling against a supplied schema needs no Malloy change. There is no ask for field-level
refusal: refusal is whole-source.
