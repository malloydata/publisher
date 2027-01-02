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
| A column changes type | adopted silently | detected by the next check and refused (`load-type-field-mismatch`). A widening warns (`load-type-field-widened`), as does a declared `number` over a bigint (`load-type-field-precision`) |
| A column nothing in the version depends on changes | unaffected, until an ad-hoc query names it | not drift: nothing happens |
| A column is added to a table or query the version reads | picked up by the next compile, if a source exposes it | outside the version's contract; reported as `load-input-columns-added` (info), naming the column: publish a new version to serve it |
| The column comes back | a republish | the source serves again after the next check that passes, which a query on it starts (§4, "When it runs") |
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
                         ├─ an environment admin rebinds it ──▶ bound to the new target, held to the same contract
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
- the columns a source exposes after `accept:` and `except:`, since an ad-hoc query can use any of
  them. From 0.31.0 this holds in a curated package for a source that `index.malloy` does not export
  too;
- the columns builds (`#(materialize)`, rollups, extracts) read from their origin. An extract's
  readers compile against its target, so its own query is compiled for this too; a table only that
  query reads is an input like any other (from 0.30.1). A changed column that only an extract reads
  refuses the builds of every extract over that table. A live or stored source is refused for it
  only when that source reads the column, or when Publisher cannot tell. From 0.31.0 a publish that
  cannot read the table is refused, as for any input. The contract of a version published earlier
  may lack such a table; the server adds it once it has read the table, at its first start or after.
  Until then the package has the warning `load-extract-unchecked`, and the extract's builds are
  refused where 0.30.1 or 0.30.2 published the version, and run unchecked where an earlier release
  did.

The contract holds those columns, in the names and case the connection reports, each with its
Malloy type (number kind included: integer, float or bigint) and its **native type**
(`DECIMAL(18,2)`, `BIGINT`), since Malloy has no decimal kind and no raw type on an ordinary column.
A column outside the contract can be added, dropped or retyped without effect on what is served;
an added one is reported, as `load-input-columns-added` ([§6](#6-drift-and-recovery)). A change of
one in the contract refuses the sources that read it ([§5](#5-serving-and-refusal)): of a source that
is not exported, only what exported things reach through it counts.

**Two cases are opaque.** A `.sql()` source gets a whole-output input contract: its SQL's output columns
as of publish. Columns that the text uses but does not return, in a `WHERE` or a join say, are not
watched. If one changes type, the source can answer other rows and nothing reports it
([#3243](https://github.com/malloydata/publisher/issues/3243)). Cast such columns in the text.
For a version published on 0.31.0 or later, the check compares an output column by the database's
own type where Publisher can read that type from the database itself on the connection; otherwise by
Malloy's type, as before. By the database's own type, a decimal column that becomes a double is
refused ([#3244](https://github.com/malloydata/publisher/issues/3244)). A version published earlier
is compared by Malloy's types until the package is published again.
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
failed is never stored, nor is an earlier reading of the table in its place. From 0.31.0 a strict
publish is refused then, with 424 `INPUTS_REFUSED` and a finding for each such table. A version that
is accepted without its types (`strict=false`, or one that an earlier release published) loads with
the package warning `upstream-types-unread`, which names each such table, and a stored table built
from one may be rebuilt once when a later load reads its types. A contract with no `upstreamSchemas`, or with a column whose native type its
capture could not read, is completed once: the next load on 0.30.0 reads what is missing, and
standalone, Publisher stores it. What a contract holds is never changed, and a table the load found
drifted lends its columns no type. A host's contract is completed only by its host: until it names one with
`upstreamSchemas`, each load reads the build plan's types live. Releases before 0.30.0 ignore the
field, and two contracts are compared on `inputs` alone.

**It names each connection once** (0.33.0). The machine form's optional `connections` lists every
connection that the version names, one that no input is on too, each with its `name` and its
`dialect`: the kind of database that the version is compiled for. A release before 0.33.0 ignores the
field, and a contract without it is not written again to add it: its inputs say the kinds. A
contract that gives one connection two kinds, in two inputs or in an input and the list, is refused
with 424 `CONTRACT_UNREADABLE`, which names the connection, since nothing says which of the two the
version was compiled for. So a contract that lacks an input is not completed on a connection that is
another kind of database now: the input stays missing until the connection is set back. A
`connections` value that is no list of names and dialects is refused with the same code.

**A publish says which types changed** (0.33.0). Its answer has the package warning
`load-input-type-changed` for each table and `.sql()` text with a column of another type than in the
version published last before it, whatever the two version numbers are. "Before" is the order in which
this server received the versions, so on servers that a host fills, two may answer differently. The
warning names the columns, with both types, a long one cut. Publisher compares the contracts of the
two versions, by the database's own types where both have them, and reads no database for it. Two
spellings of one type, such as Postgres's `int4` and `integer`, are no change. A first version has no such warning, and neither has
one while it or the version before it has no whole contract. A column or a table that only one of
the two reads is no change of a type. The warning refuses nothing, and is on no other answer: not on
a dry run, a reload or a read of the package.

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
  `contractLocation` is captured by the worker, as any version without a contract is: the worker
  records what it could read, answers what that is enough for, and reads the rest at a later try.
  Until its contract is whole, `/status` reports the warning `load-contract-absent`,
  `detail.reason` `no_location`. A contract that the host names later replaces the captured one.
  A `contractLocation` must be under the environment's package storage or a
  `contractLocationRoots` root ([configuration](configuration.md)); one that is not answers
  `424 CONTRACT_LOCATION_NOT_ALLOWED` (400 before 0.30.1) and nothing is read. So does an
  `https://` link that is neither a plain Azure blob URL nor, sent with a `contractHash`, under an
  `https://` root of that setting. A `contractHash` is checked from 0.31.0. A read that fails for now (a timeout,
  a network error, an object store's 408, 429 or 5xx) is tried again with backoff, every try
  within the read's one 30 s deadline, before it answers 503 `CONTRACT_UNAVAILABLE` (500 before
  0.31.0). A signed link is not tried again. A named contract is read once and
  kept in `publisher.db`, so a later change of the roots, or of the file, does not touch the version.

  A bind or a placement that names a contract, a manifest or a binding record loads the version
  with them beside the copy that answers. That copy goes on until the row is written, and the new
  one then takes its place. A request that fails changes nothing: the old copy answers on, with the
  row, the contract and the applied generation as they were. The new copy compiles only what the
  request changed, so naming the contract that the version has already compiles nothing. What the
  host refused in an earlier binding record stays refused under a request that sends none.

- **Standalone,** with no host, Publisher keeps the contract in its own `publisher.db`, per version.
  The contract a publish captures is written in the same transaction as the version's row, so a
  published version never serves without it (0.25.2; before, a failed write or a crash after the
  commit let the next load capture the warehouse as it was then).

**What a host does from 0.31.0.** It names a contract by its location and by `contractHash`, the
sha256 (64 lower-case hex digits) of the file's exact bytes:

1. Publish or place the version, then read `GET …/versions/{versionId}/contract`. It answers
   `contractFile`, the text to store byte for byte, and its `contractHash`.
2. Store the file, and send `contractLocation` with `contractHash` on each placement, bind and
   reload. A server that already has the file of that hash reads nothing. Any other reads the file
   once, checks the hash and keeps the file, so it needs the location no more, also after a restart.

A 404 with `missingInputs` says what keeps the version from having a whole contract: each input
with its connection, its table as the model writes it (`sql:` for a SQL text, `table:` for a path that is not shown) and a `reason`.
A connection that could not be opened, or is no longer configured, is one entry (from 0.33.0), with
`connection:` in place of a table: what the version reads on it is not known until it opens. Such
an entry can stay after the connection has opened, until a capture that reads more is taken. From
0.33.0 an input whose database was not reached has the reason `not_finished`, which was
`table_unreadable` for a table and `sql_refused` for a SQL text, and the finding of a reload with
`strict=true` for it is `load-check-incomplete`, which was `load-table-missing` or `load-sql-refused`. The
version can answer queries all the same: when only a stored source needs the missing table, that
source alone is refused. So a 404 here does not mean that the version is down. The list is empty
when no try to capture the contract has ended since the server started, or when a model file does not
compile. Ask again later, or run the check of the version's inputs, which tries the capture too.

While a version that was accepted with `strict=false` waits for an input, the server captures the
version again from time to time. If the database does not give the column types of a stored source's
table in such a capture, or before a restart that follows it, that source can answer live, or be
refused with `freshness.fallback=refuse`. It returns to its table when a later try reads the types. A reload of
the package (`?reload=true`) tries at once.

From 0.33.0 the answer to a publish has the same list, `missingInputs`, when the publish could not
read some of the package's inputs or could not open one of its connections. It is absent when every
input was read, and it is not on a dry run, a reload or a read of the package. A strict publish is refused instead, and its findings say
what could not be read.

The file that a host named is kept and answered as the host wrote it. When it lacks something the
version reads, as a contract from 0.30.x can, the server adds only that. The route then answers the
completed file, with its own hash and `origin: captured`, for the host to store and name in place
of the old one.

`contractLocation` may be a signed `https://` link, under an `https://` root of
[`contractLocationRoots`](configuration.md), and always with `contractHash`. The link is read once,
with no second try, and a redirect may lead only to the same roots. A failed read answers
424 `CONTRACT_UNREADABLE` when the location or the hash is wrong, and 503 `CONTRACT_UNAVAILABLE`
when the storage may answer later; `detail.reason` says which cause it is.

[`inputs.policy`](configuration.md) says what a server does when an input breaks its contract, or a
version has no contract from its host. A host that manages versions itself sets it on each of its
servers:

| `inputs.policy` | A break against the contract that the host named | A break against one that the server captured itself | A version of the host's whose contract it has not named |
| --- | --- | --- | --- |
| `standalone`, the default | refuses the sources that read the input | refuses them | answers |
| `host` | refuses them | is only reported | answers |
| `require` | refuses them | refuses them | answers 424 `CONTRACT_REQUIRED` |

Under `host`, a contract that a server captured itself is a candidate: two servers may have captured
different ones, so a break against one of them is no reason to refuse. Three things hold under every
value. A break refuses a source with an access rule. What reads a connection that became another kind of
database, or a table name that now leads to another table, is refused until the connection is set back or
a new version is published, also with `refuseOnDrift` off
([§6](#when-a-connection-no-longer-fits-a-version)). And with `refuseOnDrift` off, any other break is only
reported for every other source.

A package served with no version has no contract, but its connections have to fit it in the same way:
what reads a connection that became another kind of database, or a table name that now leads to another
table, answers 409 `SOURCE_REFUSED`, under every setting, until the connection is set back or a reload
succeeds ([§6](#when-a-connection-no-longer-fits-a-version)). Until then a build of it fails in the same
way, and a table that is stored already stays as it is.

A source that is answered from a stored table reads that table, and not what the table was built from.
Where a break is only reported, the table can be built again over the changed input, and what reads the
table is not refused for that input.

A `.sql()` source that has a stored source inside its text, `%{ x -> { … } }`, reads that table too, and
is judged by its whole text as the author wrote it. So a change to what `x` is built from can refuse the
`.sql()` source while `x` itself still answers.

`require` refuses only what returns rows: a query, a report tile and a value search. A publish, a
bind, a reload and a read of the package or its build plan go on, so the host can still name the
contract. Another server of the version may have the contract already, so ask one other, once. A
version that no host owns needs only the whole contract that its server captured.

Set `host` first. Name the contract of each version, and set `require` once
`GET …/versions/{versionId}/contract` answers `origin: host` for every version in use.

**A contract is read whole.** A release reads every `formatVersion` up to its own. From 0.31.0 a
contract is refused, when a placement, bind or reload names it, if its `formatVersion` is later than
the release's own, or if it has an input that the release cannot decode (a field or kind from a later
release, a malformed entry, an input named twice): 424 `CONTRACT_UNREADABLE`, with
`detail.reason` `format_unsupported`, and nothing changes. So a host that goes back across a change
of the format names a contract in the older one. A version that already has a contract in a later
format, as after a rollback, is not stopped by it (item 26). A location that holds no contract (nothing there, over the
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

**A version published before contracts** has its contract captured once, by the first start on
0.31.0 before it is ready, from the live tables, whether or not a host owns it. The start waits at
most `packageLoad.timeoutMs` for each version; one that takes longer is named in `loadErrors` and is
captured once the server is ready. A later start reads again only for a version whose database did
not answer. A host reads it from
`GET …/versions/{v}/contract`, or with a **capture load**: a reload with `strict=true`, which first
reads what is still missing. It answers the whole contract, which the host may store and send as
`contractLocation` from then on. While an input could not be read it answers 424 `INPUTS_REFUSED`
and names each one, and it is refused for a version whose host named a contract. A dry-run publish
(`?dryRun=true`) with no `contractLocation` is another way to obtain a version's contract: it
captures one from the same files and returns it, and publishes nothing.

**Reading the contract a version holds.** From 0.31.0 a server keeps a version's whole contract as a
file and answers that file, for a host's version too; `origin` is `host` when the host named the
file. The rest of this paragraph is for a version with no such file yet.
`GET …/packages/{pkg}/versions/{versionId}/contract` answers the contract this server holds for a published version, in both forms, with its `origin`:
`host` when a host recorded a `contractLocation` for this content (read now, so a changed location
answers the new contract), `captured` when it is the version's own capture, stored here, for a
version no host owns. A host's version (host-owned, or bound to a build manifest) answers `host` or
404, never a stored capture: its contract is the host's. As for the capture load, a recorded
location that holds no contract is none, so a version no host owns answers its stored capture of
this content in its place. From 0.33.0 a capture does not outlive a file that a host named after it:
when that file lacks something the version reads and can no longer be read, the answer is 404. A
`captured` answer describes what is stored, not a copy already loaded: a
load that cannot use the version's recorded contract is refused, and never compiles live instead
(item 26), while a copy loaded before keeps the contract it loaded. A read of the location that fails otherwise (a timeout, the network)
answers 500. A location or capture stored for other content is none. With none, it answers 404
with no `reason`, and `missingInputs`. The route is for the version's host and its operator only: the
file names tables and holds SQL text, so it is as confidential as the package's own files. It loads nothing, compiles nothing and writes nothing, so it never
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
  out leaves each replica refusing only on its own checks (below). I13 ([Appendix D](#appendix-d-publisher-work-and-malloy-asks)) applies refuse, heal and a
  binding-target change without a reload or a recompile
  ([below](#refusal-is-a-flag-a-connection-edit-compiles-nothing-again)).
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
  generation is applied and, from 0.31.0, only a source with an access rule is refused.
- **A binding-target change is not built yet.** A `target` other than the relation the handle
  resolves to now (a `table()` handle's own path, or the table that its name [is followed to](#when-the-versions-follow-a-bigquery-project); an `.sql()` read has none), and a `reason` only
  a provider, fixture or environment binding sets, answer 400. The new target
  ([below](#refusal-is-a-flag-a-connection-edit-compiles-nothing-again)) must first reach column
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
- **A push that lands while the version loads applies to what the load makes.** A record sets flags
  only and no compile depends on it, so no load begins again for one, or gives up (before 0.31.0:
  `409 COMPILE_SUPERSEDED` after three in a row).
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
each later load of the version (a reload; not after a restart) until a
record applies. One naming a handle the version does not read, or a target change, is a 400 and
publishes or binds nothing. A bind body without it leaves the record as it is. The host's reload
(`GET …?reload=true&contractLocation=…`) does not carry it in this release: a reload takes no
body, and the push after it applies the same flags with no recompile.

### Refusal is a flag; a connection edit compiles nothing again

- **Refused and back is a flag.** Binding a handle to the refusal provider, or back to the target
  the resolution order chose, changes no path. It is a flag a query reads when it is pinned to the
  version, set with no reload and no recompile. Behind a host, I13
  ([Appendix D](#appendix-d-publisher-work-and-malloy-asks)), built in 0.25.0, applies refuse and
  heal without a reload ([the push](#the-binding-record)). Queries already pinned finish as they
  started.
- **A connection edit compiles nothing again.** A version is compiled once, for the
  tables and the kind of database in its contract. After an edit of a connection, nothing compiles
  again: the server compares where each table name leads now with where it was read. What no longer
  agrees is refused, and the rest of the version answers
  ([§6](#when-a-connection-no-longer-fits-a-version)). A handle that is bound to another target is
  held to the same contract in the same way.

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

**A `.sql()` input behind another Publisher.** Behind a `publisher` connection to MySQL or
Snowflake, each check of a `.sql()` input runs its whole query on the remote server, which may go on
running it after the check has stopped waiting.

**Where a change can go unnoticed** (from 0.31.0). Only on `duckdb` and `postgres` connections does
the age of the last check start another one. On any other, such as BigQuery, Snowflake, Databricks
and MotherDuck, a changed column can go unnoticed until the package is loaded again. An edit of the
connection, a build that reads the table and `POST …/versions/{v}/checks` also have it checked, so
ask for a check after a change to a table there, or on a cadence of your own.

**The binding contract includes freshness.** The resolver binds a table to a source only while the
table matches the type and satisfies the source's freshness annotations, and it binds such a table
whenever one exists. A table past its source's freshness bound loses its binding, with
`load-table-expired`, and the source then answers as [§5](#5-serving-and-refusal) says for a source
no stored table satisfies. The freshness keys follow the annotation pass
([freshness](freshness.md)).

**When it runs** (from 0.31.0). No timer starts a check: an input is checked while it is used. One
check at a time runs on a connection, for every version that reads through it, and it reads only the
tables that are asked about.

- **Before a publish or a placement answers.** Drift against a contract the request names is on its
  answer. What a capture reads counts as the first check, so a new version waits for none.
- **When a query reads an input.** One last checked longer ago than `inputs.checkIntervalSeconds`
  (15 minutes by default) is checked beside the query, which goes on. One that was last checked over
  an hour ago, that was never checked since the version loaded or its connection was edited, or that
  is broken, is checked first: the query waits for at most 5 seconds in all, and a broken input is
  asked about at most once a minute. A query on an input that was never checked, whose check does not
  end in that time, answers 503 `INPUT_CHECK_PENDING`; any other is judged by the last check that
  finished.
- **Where the cost of a check is not measured yet,** age starts none and no query waits. An input is
  checked beside the first query after the version loads or its connection is edited, and the query
  answers by what is known.
  A table that a version published on 0.29.x or earlier reads through DuckDB is the exception, since
  DuckDB 2.0 may read a column of a file as another type than 1.x did: its first query waits for a
  check, as above.
  This holds for the package's own files too, which no other check reads, since they do not change
  with the version: one check that finishes is the last one until a restart. A table that the
  package's own `duckdb` reads from a remote address can change, and is not checked again either.
- **At each step of a build,** whatever the age of the last check
  ([§6](#6-drift-and-recovery)).
- **On request:** `POST …/versions/{v}/checks` with `mode: refused` checks every input of the
  version now and answers how each stands, after a minute at most. `mode: gates` answers 400.
- **On a manifest bind or a reload** of a published version, nothing is checked by itself: the next
  query, build or request does it.

A check that cannot finish changes nothing: the input keeps the state of the last one that did.

- **On the clock:** at `dataAsOf + freshness.max` of each bound stored table or extract generation,
  the binding expires ([§5](#5-serving-and-refusal), "Expiry is a contract break"). Every replica
  computes the same instant from the same binding record, so expiry needs no report between
  replicas and no retry on another replica.

**What the checks find is kept** (from 0.31.0) in `publisher.db`, per connection and input, for all
the versions that read it, so a restart starts from it: drift already found is refused from the first
answer. It counts only for the place and the login it was read with, so an edit that moves the
connection starts again. A host's refusal is not stored: the host sends it again. A store that cannot
be written is logged, and the finding holds in memory.

**An extract's origin is described by the same job** (0.30.0). Its build asks for a check of the
tables that its own query reads, and stops with `source_refused` where one no longer holds what the
version was published with; its readers keep the copy they have. A contract that a release before
0.31.0 captured may not hold such a table: the build then runs without the check. All columns of a
copy, whether a source reads them or not, are compared once, when a server first reads it, with
those that the version was compiled over. An earlier release, or a server with `refuseOnDrift` off,
may have built it after a change. All its readers then answer 409 `SOURCE_REFUSED` until it is built
again, and no other extract is built from it. With `refuseOnDrift` off, only some differing copies
are refused; the others are reported alone. The comparison reads the copy's own catalog, at the
snapshot that its rows are read at, never the origin ([extracts](extracts.md#findings)).

**A periodic check, standalone.** A table that nobody queries is not checked. To hear of its drift
all the same, ask on a cadence of your own; each request reads the schema of every table that the
version reads, which can resume a suspended warehouse. A crontab that checks every 15 minutes:

```
V=http://localhost:4000/api/v0/environments/<env>/packages/<pkg>/versions/<v>
*/15 * * * *  curl -s -X POST "$V/checks" -H 'content-type: application/json' -d '{"mode":"refused"}'
```

In this design the re-check route is unauthenticated, like every Publisher route, so it belongs
behind the gateway.

**A package served with no version** (watch mode's) has no contract, and nothing checks its inputs
in the background. Its first load and a `?reload=true` read every table; a save in watch mode reads
only the tables that no load has read since a connection was last edited, and always the package's
own data files. A save of a data file that the package reads is such a save, with no model edited.
When a save or a reload cannot read a table or an SQL text, or cannot open a connection (from 0.32.5),
it changes nothing, unless the package that answers lacked the same already. That holds for one that
only a new or edited file reads too. The package answers on as before, `/status` says why with
`stale: true`, and no other edit of the package is served until a load succeeds.

**The residual, plainly.** Checks read the catalog now and then. Between them, a column whose type
changed may serve wrong values, and a dropped column fails at the warehouse rather than as a
refusal. For a table that queries read, `inputs.checkIntervalSeconds` bounds that window, where age
starts checks. Some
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
with `load-type-field-*` or `load-table-missing`), and its siblings keep serving. A
compile finds such a table in the contract by the name that the model writes, at the path where it was
read, also where a changed setting leads the name elsewhere since: then nothing compiles again and nothing
is captured, and what reads the table [is refused](#when-a-connection-no-longer-fits-a-version). Where a
BigQuery connection names no project, the table is the one that the contract holds for the name under a
project.
If it holds the name under several, the model file that reads it does not answer, its other sources
included, until the connection names one of those projects, or a new version is published. On a `publisher` connection, whose settings cannot say where a name
leads, the table is captured again instead. A contract from before 0.31.0 names one path of each table. Where it holds a BigQuery
table under another project than the one the connection names, and does not say that the shorter name
was read there too, that table is taken for the one that was read, and a source that uses the shorter name
is refused, and with it one that names that table in full. If such a contract holds the table in full under both projects, the source is refused even when
the project did not change. Publish a new version, whose contract names every path, or set the project back
if it changed. A table that is gone from the
destination is refused as missing (`load-table-missing`), not left unchecked. An extract's target, which an extract-bound connection answers at one of its
extract addresses, is no input: the generation bound to it is read at a fixed
snapshot, so a later change to its table is not read. What its build reads is checked before it writes
the generation, and the columns of a generation once, when it is first read. With no generation bound it awaits its build, which is no drift,
and the extract binder answers for it (`SOURCE_REFUSED`, with its own `extract-*`
finding or `load-table-unbuilt`); its readers' schema is kept in the contract for isolation (F-58).
Before 0.26.1 every table answered at another path was taken for an extract's target and never
checked, so a drop reached callers as the warehouse's raw 400.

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
  with 424. Loading as accepted skips what only a new publish is refused for: such a finding is
  listed in the answer, and the version loads.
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
| 422 `VERSION_LOAD_REFUSED` | refused whole: its `index.malloy`, or a file that `explores` names, is refused (`load-curation-refused`) |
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
input that this check cannot read, as when its warehouse does not answer, fails its builds too, with
`retryable: true` (before 0.31.0 it kept the answer it had, and stopped none). Three things stop none: an
input that only gained columns or widened, a refusal only a host's binding record set, and a break that is
only reported: with `refuseOnDrift` off, or under [`inputs.policy`](#2-contracts) `host` while the host has
not named the contract. The last has three exceptions, where a break stops the build all the same: a source
with an access rule, a connection that became another kind of database, and a table name that leads to
another table ([§6](#when-a-connection-no-longer-fits-a-version)). In 0.30.0 this held for one mismatch: a column whose new type is one DuckDB 2.0 itself makes of
the type the version was published with (`TIMESTAMP` to `TIMESTAMP WITH TIME ZONE`, `DOUBLE` to
`HUGEINT`), named in the finding's `detail.retypedByRelease`, and an input still waiting for its
first check after such an upgrade ([§4](#4-the-binding-check), after each load). From 0.31.0 a build is
not judged by an extract's own target, which Publisher built and the same run may be about to build again.

What counts is what the build itself reads (from 0.31.0; 0.30.1 counted what every source it reads was
built from). A build that reads another source's stored table reads that
table, not what it was built from, so a broken input of the other source does not stop it: it goes on
over the last good table, and its data is as old as that table's. An input it reads besides that table, such
as a join's, still counts. When one run is to build both, the second fails with the first, for the same
input, and both keep their tables.

**And again before it replaces a table** (from 0.31.0)**.** Once a build's `SELECT` has ended, the build checks once more, and only
then does the new table take the place of the old one (an extract: before its generation is claimed). A build
whose input changed meanwhile fails with the same code, and the old table keeps serving and stays in the
run's manifest. An extract that the run was to build over that table fails with it, for the same input, and keeps
its copy. **A limit:** an
incremental refresh that writes into its table in place gets only the check at the start of the run, because one script reads the
input and writes the table. If an input changes after that check, while the run builds its other tables or during that
script, the refresh can finish; the next check finds the change, the source is refused with the reason, and later builds of it stop.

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
From 0.31.0 a column that is gone or has another type refuses the sources that read it: a source that a
caller may query reads every column it shows after `accept:` and `except:`, whether a query uses it or
not. One with an access rule in reach, or with a SQL expression, reads the whole table. A build of an
extract stops for any contract column of a table that its query reads.
`load-virtual-source-bound-twice` (not built yet), a configuration conflict, is to be the exception:
it fails the load rather than refusing a handle.

**A file is refused only for a compile failure.** `MODEL_REFUSED` (the file, plus every file that
imports it, `load-import-refused`) applies only to a compile failure on a non-strict load of an
accepted version with no previous model (a placement, a restart, a manifest bind's load; decided
item 27): the compile error is the file's finding (`load-model-refused`), and the rest of the
package serves. Every model file refused answers 200 with `load-nothing-servable`: the version
stays loaded, serving nothing, as when every source is refused. A failed curation file (`index.malloy`, or a file
that `explores` names) refuses the version whole (422 `VERSION_LOAD_REFUSED`, `load-curation-refused`). Only Malloy's diagnostics of the package's text count: a failure to read
what a file reads (a table's or a `.sql()` source's schema that could not be fetched, a connection
that could not be found or answered, an error with no diagnostics) fails the load as before, so the
next load tries again rather than serving a cached refusal. Malloy does not say why a `.sql()`
source's schema could not be fetched, so one whose SQL is itself wrong fails the load too. Built in 0.25.0. Since 0.30.0 a refused
file stays refused until the version loads again: a manifest bind over the loaded copy keeps the
refusal even once the file compiles, because it derives no build plan, and the one in force leaves the
file out. Once its cause is gone, `POST …/versions/{v}/checks` with `mode: refused` loads the version
again, as a restart does. A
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
    out of serving for drift, an incompatibility or an edit that points its connection elsewhere,
    and `load-table-expired` past its bound. `refuse` holds this way, from 0.33.0, also for a source,
    persisted view or named query that can never be built: `load-table-unbuilt`, whose `why` gives
    the reason code and does not clear by itself. The exceptions are a connection that can hold no
    table and an extract's reader; and a source that refines a stored one is answered from that one's
    table while it can answer, never live ([freshness 2.1](freshness.md#21-the-keys-and-a-tables-states)). Where
    the fallback applies,
    only the declared one counts: a fallback a host's manifest entry still carries is ignored (on
    the bind, the stored-answer retry and a covering rollup, view or query
    alike), as a window or max it carries is. A table
    several sources share takes the strictest fallback: one that declares `refuse` refuses for all
    of them. A `refuse` rollup, persisted view or named query refuses
    the queries it covers the same way, a rollup also when its table has no address: it reads a `virtual()`
    source, or the columns of a table it reads, or the type of one it reads, could not be read when the
    package loaded. A persisted view covers only a call on the source that declares it, and a named
    query only a call by its name: the view called on an extension or a renaming of that source, and
    a source built on the named query, never read the stored table and answer live. Every source
    that extends or joins a refused source is refused with it, at any depth, in its own file or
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
| A grant is revoked, or a table is no longer visible to the connection | `load-check-incomplete` (0.25.1): the handles keep their verdicts, and a query fails at the warehouse until the grant is back. On Postgres a column that the connection's login may not `SELECT` counts as not there, though the catalog lists it: with no right to any column it is `load-table-missing`, and with a right to some, `load-type-field-missing` where the contract has one of the others, as for a dropped column. One that the contract does not have refuses nothing. The next check after the right is given back binds the table again |
| The database is briefly unreachable | retried; never refused for an outage alone |
| The upstream of a stored table breaks | the source keeps answering from its stored table, by [§5](#5-serving-and-refusal)'s rule; rebuilds fail |
| The upstream of a plain source breaks | refused whole, with its dependents |
| A managed database's tables are lost | the readers of what is lost are refused; recovery is a rebuild |
| An environment admin rebinds a handle | nothing compiles again: the new target is checked against the same contract, and what reads it is refused where it does not agree |

### When a connection no longer fits a version

Two changes of a connection refuse what reads through it, under every value of `inputs.policy` and
with `refuseOnDrift` off:

- **a table name leads to another table** (`load-table-resolves-elsewhere`): another default project
  on BigQuery, or another storage destination, say;
- **the connection is another kind of database** (`load-table-unreadable`): the SQL of the version is
  written for the old one. An extract that writes to the connection is not built either.

There are two ways out.

1. **Set the connection back.** The version answers again, with no reload.
2. **Publish a new version that fits.** Raise `version` in `publisher.json`, change what is listed
   here, and publish. The old version stays refused.

| What changed | What to change in the files |
| --- | --- |
| A table name leads elsewhere, and you want the new table | nothing but `version`. A publish reads the table that the name leads to now |
| A table name leads elsewhere, and you want the old table | on BigQuery, write its full path: `project.dataset.table`. Elsewhere, set the connection back |
| Another kind of database | the names in `connection.table()`, where the new database keeps the tables under others; the text of each `connection.sql()`; functions of the old database, such as those written with `!`; and the column types that a declared type names. Compile the package against the new connection before you publish it (`compile_model` at scope `package`, or a publish with `dryRun=true`) |

Stored tables and extracts of the new version are built again where the new connection leads.

For a change of the project of a BigQuery connection there is a third way: the environment can have its
versions [follow it](#when-the-versions-follow-a-bigquery-project).

**One contract for two environments** (`contractLocation`) fits both only where their connections lead each
table name to the same table. Where the default project or the storage destination differs, the second
environment refuses what reads the table, and leaves the contract as it is. Name a contract for each, captured
there.

**A table that the contract lacks**, because it could not be read at the publish, is read later by itself. But not while
the connection leads a name of the contract to another project on BigQuery: a table asked for without its project would then be
read in another project than the rest of the version. What reads it does not answer until the project is set back, and then it is
read there.

**A package with no version** has nothing to publish. Set the connection back, and it answers again
with no reload. Or change its files as above, and reload it (`?reload=true`, or `reload_package`). Until
then it is not loaded again by itself, a build of what is refused fails, and `/status` lists it under
`loadErrors` with `stale: true`, so `/health/readiness?strict=true` answers 503. A build, and the SQL that a compile shows, are refused also for a
source that names in full the table that another name leads to now.

The kind of a `publisher` connection is its remote's, and only the open connection tells it. After an
edit of any connection of the environment, the next query that reads through one opens it
first, and waits up to 5 seconds. A connection that does not open is tried again after a minute; until
then the query answers 503 `INPUT_CHECK_PENDING`. For a package with no version, it answers that only
while the connection is still opening, and the connection's own error once that has failed: a refused
access token, say, with what to do.

**What is not noticed.** Another default schema, database or search path on Postgres, MySQL,
Snowflake, Databricks, Trino or SQL Server; another database behind the same kind of connection; and
another credential on a BigQuery connection that names no project, or a BigQuery connection that
names one since; a BigQuery name that is written whole in one pair of backticks
(`` `dataset.table` ``), of which the contract does not say the project; an edit on the remote server of a
`publisher` connection that leads a name to another table; and a table name inside the text of a `connection.sql()`, which
the database resolves. Only the columns are compared there, and a table with the same columns
answers. For a package with no version, nothing is. After such an edit, publish a new
version, or reload a package that has none.

**One name under two projects.** A contract can hold one BigQuery name, `dataset.table`, under two projects. A server that
starts without the version's compiled files then reads the name in the project that the connection names now,
if it is one of the two, and refuses nothing.
An extract that reads such a name follows an edit of the project once its build plan is made again, also
where the compiled files are in place: the next build then reads the table there. Publish a new version,
whose contract holds the name under one project. Under `tableMoves: refuse` the log warns of each such name when the version is
loaded, with the project that it is read in. In both modes it warns, at a load and after an edit, of each name that leads to another table than the version reads.

### When the versions follow a BigQuery project

An environment's `tableMoves` says what its published versions do when an edit of a BigQuery connection leads a
table name, `dataset.table`, to another project:

- **`refuse`**, the default: as above. What reads the name answers 409 `SOURCE_REFUSED`.
- **`follow`**: the versions read the table of that name in the new project. No new version is published, and
  each version's contract stays as it is.

Set it on the environment, in a `POST` or `PATCH`, or beside `connections` in `publisher.config.json`. A `GET`
of the environment shows it. A `PATCH` without it leaves it, and any other value answers 400. For an
environment that the config file names, each start takes the file's value, and a file without the key means `refuse`.

```json
{ "name": "production", "tableMoves": "follow", "connections": [ ... ], "packages": [ ... ] }
```

**What an edit does.** Each version that reads a name that moved is compiled for the new project in the
background. Until that is done and the first check of the table there has ended, what reads the name
answers 503 `INPUT_CHECK_PENDING`, with `Retry-After`. It is not answered from the old project meanwhile.
Then it answers from the new table. A table that does not have the version's columns, or has them with
other types, is judged as [drift](#6-drift-and-recovery) is. The columns are those the version was published
with: one that only the new table has waits for a new version. A change of `tableMoves` itself counts as an
edit too.

**Stored tables and extracts** that were built over the old project are not read for the new one. Build them again:
until then a stored source is answered live, or as its `fallback` says, and the readers of an extract are refused. A build that
runs while the project is edited fails, and the next one reads the new table.

**What a host is told.** `GET …/inputs` lists each table under the handle of the version's contract, and its `relation` is the
table that is read now. A [binding record](#the-binding-record) names the same handle: what it refuses stays refused wherever
the name is read, until a newer record heals it.

**What is not followed,** and is refused as under `refuse`:

- a contract that a release before 0.31.0 captured;
- a name that the contract holds under two projects, where the connection names a third;
- a name whose table in the new project the contract holds too, with other columns or types;
- a name that a `.sql()` text reads through a source inside it (`%{ ... }`);
- any name of a version that does not compile for the new project. The log says why, and what reads no such name answers;
- another storage destination, and another kind of database.

A name written in full, `project.dataset.table`, stays where it is. Where the connection names no project, or named none when
the version was published, the server cannot tell that the project changed: nothing is followed and nothing is refused, and the
version goes by its contract. So set `defaultProjectId`. A package with no version does not follow: reload it.

**Before you turn it on.** One version number then answers from other data after an edit, and a wrong project is not noticed
if its tables have the same columns. The server logs each version that moved, with the old and the new
table of each name. After a change back to `refuse` while the connection names the new project, what reads the name is refused, until
the project is set back or a new version is published. Each start of the server compiles a version that moved again, so a
start takes longer while many versions read another project than their contracts say. Publish a new version to end that:
its contract says the new project.

### A contract captured by another release

A contract records what the release that captured it read: each column's Malloy type, number kind
and native type, and a record's members. Since 0.26.0 it also records that release, as
`capturedBy`: `publisher`, the Publisher version, and `malloy`, the Malloy
version whose connections read the schema. `formatVersion` stays 1. A contract captured before
0.26.0 has no `capturedBy` and is read, checked and honoured exactly as one that has it; the field
is informational and never a reason to refuse a contract. It also says whether the contract
names every path that a table was read by, as one from 0.31.0 on does.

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
observe mode (`refuseOnDrift` off) reports the findings while the version is republished, and
refuses only a source with an access rule (from 0.31.0).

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

An input that only refused model files read ([§5](#5-serving-and-refusal), "A file is refused only for a
compile failure") answers `refused`, with one `load-model-refused` finding that says how many files were
refused and names the first three. It does so with `refuseOnDrift` off too, since a file is refused
there as well. What a check or a host's binding record found of the input follows that finding, and
`state` stays the check's own. The version's own `inputFindings` lists each refused file. An input that a
file which compiled also reads, itself or in the query of an extract it declares, keeps its own verdict.
So does every input while Publisher does not know what each file reads.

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
reads the target. A version that is compiled is held to its contract on another target, and not compiled again
([§3](#refusal-is-a-flag-a-connection-edit-compiles-nothing-again)). **Probed and confirmed on Malloy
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
  observe mode (decided item 36): the check only reports its findings, and nothing is refused but,
  from 0.31.0, a source with an access rule and, from 0.33.0, what reads a table name that leads
  to another table. The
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
    reload; another target is held to the same contract, with no recompile. Only the runtime (to
    refused and back) and environment admins rebind, never a request.
12. **Drift is detected** by a catalog check while an input is used: by a query, by the age of its last
    check, at each step of a build, and on request (0.31.0; before, after each load, on timers, and
    when the warehouse rejected a query). Between checks, a changed column type may
    serve wrong values and a dropped column fails at the warehouse rather than as a 409.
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
    build, never the serving table. It checks again before it replaces a table. Built in 0.30.0 for a type that changed with DuckDB's release only
    ([§4](#4-the-binding-check)). An environment rebind runs the binding check before it applies,
    and a binding no version reads warns.
18. **Wide exported sources.** An inferred contract covers the whole exported surface. An author
    narrows it by curation, with `accept:` and `except:`.
19. **Contract size has no cap.** A load warning, `load-contract-large`, fires above a threshold,
    naming the contract's column and table counts. The threshold is a setting.
20. **Gate collation:** [§4](#4-the-binding-check), "The collation rule".
21. **A connection edit compiles nothing again:**
    [§3](#refusal-is-a-flag-a-connection-edit-compiles-nothing-again).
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
    the store) stops its version: it is not loaded, and no request compiles it live instead
    (0.31.0; before, it compiled live and unchecked, with the warning `load-contract-unreadable`).
    - **A read that may pass later** (the storage or the server's store did not answer) is 503
      `CONTRACT_UNAVAILABLE`, and the server tries again.
    - **A contract that cannot be used** (its file is gone or is another one, it does not decode, or
      a declared type in it has a column that the check cannot declare, such as `json`) is 424
      `CONTRACT_UNREADABLE`, with the cause in `detail.reason`; a location that the roots no longer
      admit is 424 `CONTRACT_LOCATION_NOT_ALLOWED`. The answer and `/status` name
      the version, and where an input is at fault its connection and column. They give its handle only
      where the author wrote one (`virtual('h')::T`): an inferred input's handle is a table's own name,
      which only the log says. No reload helps: send the right contract file as `contractLocation`, or
      publish a new version.
    - **One exception: a later release wrote it.** After a rollback, a recorded contract in a later
      `formatVersion` is whole, and only this release cannot read it, so it does not stop the version.
      The version is held to what its tables hold when it is loaded, and the warning
      `load-contract-unreadable`, also in `/status`, says so and why. The recorded contract is never
      overwritten or deleted, and the later release goes by it again after the next upgrade.

    A readable stored contract this server captured itself is never captured over: a reload with
    `strict=true` answers it as it is.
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
    `refuseOnDrift=false` is observe mode (report only), the switch that turns refusal off, for all
    but a source with an access rule from 0.31.0. From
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
| `load-sql-refused` | error | DuckDB says the SQL of a `.sql()` input is itself wrong: a syntax error, or, under a contract captured on DuckDB 1.x, a function it does not have or one that does not take the types it is given (0.30.0). Under a contract captured on DuckDB 2.0, or once a check has read the input on it, the last two are `load-check-incomplete`: the SQL ran there, so the data made it fail, as a CSV with no rows yet does. DuckDB's error can name values, so only the server log carries it. A later check reads it again, since the types an input is read with can come back | the same |
| `load-table-unreadable` | error | a declared contract's type check failed other than by a missing field or a type mismatch, or an extract the binder refused with no code of its own. Since 0.25.1 a read the database refused (permission denied, or Snowflake's `does not exist or not authorized`) is no longer reported as it: it is `load-check-incomplete`. Also a connection that was removed, or that is another kind of database than the version was compiled for ([§6](#when-a-connection-no-longer-fits-a-version)) | the same |
| `load-table-resolves-elsewhere` | error | since 0.33.0: the settings of a connection send a table name to another table than the one that the version was published with. Set them back, or publish a new version ([§6](#when-a-connection-no-longer-fits-a-version)) | the sources that read the table, with dependents, under every policy |
| `load-connection-unavailable` | error | not reported by the binding check in 0.25.0: a read that fails without saying the table is gone, an unreachable connection included, is `load-check-incomplete` | the same |
| `load-table-unbuilt` | error | a stored table whose `freshness.fallback` is `refuse` has never been built here, or (from 0.33.0) can never be built as its model is written, so no stored table satisfies its source's contract; `why` then gives the reason code and says that it does not clear by itself | the source, with dependents, and a query a `refuse` rollup, persisted view or named query covers, until a build lands and passes the check: never answered live ([§5](#5-serving-and-refusal)) |
| `load-table-withdrawn` | error | a stored table whose `freshness.fallback` is `refuse` was built here but taken out of serving for drift or an incompatibility (its table no longer holds what its contract records, or could not be read), or because an edit pointed its connection elsewhere and the build plan has not been made again yet; from 0.31.0 also one whose table is good, while the source's text does not compile over it (`why` names the reason, and only a changed model repairs it), and from 0.33.0 a query in a file where nothing leads to the table (no build clears that: import the stored source into that file too) | the source, with dependents, and a query a `refuse` rollup, persisted view or named query covers, until a build lands and passes the check, or a read finds it unchanged: never answered live ([§5](#5-serving-and-refusal)) |
| `load-table-key-conflict` | error | not sent since 0.31.0, when a query on either of two stored sources with the same SQL, and a build that reads one of them, began to read that source's own table, whatever the bound manifest gives them. Before, a query that could have read one source's table for the other was refused | nothing |
| `load-table-entry-missing` | warn | a host's manifest is bound to the version and has no entry for a stored table its build plan holds (the table's serve verdict is `awaiting_build`). New in 0.27.1. On `/status` `inputFindings` with the host-only `manifestEntry` naming the source (`sourceName`), its address (`sourceEntityId`), its connection, and a rollup's authored `name=` (`tableName`); `message` and `why` name nothing. Its `detectedAt` on `/status` is the first read that found it, held across the copies a re-check or sweep loads. Clears once a bound manifest holds an entry for it that this server binds, or the manifest is cleared. Never on a standalone server's own run store, which binds what it has built | nothing itself: the source answers by its `freshness.fallback`, live, or `load-table-unbuilt` under `refuse` |
| `load-table-entry-declined` | warn | as `load-table-entry-missing`, but the bound manifest does hold an entry for the table and this server declined it; `manifestEntry.declineReason` says why (`no_table_name`, `unusable_name`, `storage_destination`, `refused`, `address_moved`, `connection_mismatch`, `connection_unresolved`, `unquotable_name`, `build_plan_unavailable`). New in 0.27.1. Sending the same entry again does not clear it: correct the entry, or what the reason names | the same |
| `load-table-expired` | error | the bound stored table or extract generation is past its freshness bound (`dataAsOf + freshness.max`), on the clock | an extract or ingest source, with dependents, until a new build lands and passes the check; a warehouse-backed source answers live under `live` with a healthy upstream, and is refused under `refuse` or with a broken upstream ([§5](#5-serving-and-refusal)) |
| `load-gate-collation-unsafe` (not built yet) | error | a column a gate compares has a non-deterministic collation | the gated source, with dependents |
| `load-virtual-source-bound-twice` (not built yet) | error | the package provides the handle and the environment binds it too | the load |
| `load-virtual-source-unbound` (not built yet) | error | an author's literal `conn.virtual()` handle whose binding the runtime could not apply (Malloy's `runtime-virtual-map-missing` or `-invalid`). Never a `conn.table()` handle, and never a handle left without a binding | the sources on the handle |
| `load-sql-column-unnamed` | warn | since 0.31.0: an output column of a `.sql()` text has no name of its own in the database's description, so no check can tell whether it is still there. The message gives its position. A new publish is refused for it, with `load-sql-refused`; this is what a version reports that was accepted with `strict=false` or published before 0.31.0 | nothing |
| `load-dependency-refused` | error | a source depends on a refused source | that source |
| `load-model-refused` | error | a model file did not compile on a load of an accepted version with no previous model (a placement, a restart, a manifest bind's load); Malloy's message is its `why` (built in 0.25.0) | the file (`MODEL_REFUSED`), with its importers; reported on each input that only refused files read |
| `load-import-refused`, `load-curation-refused` | error | an imported file, or a curation file, is refused; a file is refused only for a compile failure on a non-strict reload of an accepted version ([§5](#5-serving-and-refusal)), never for drift | the importer (`MODEL_REFUSED`); the whole version for curation |
| `load-nothing-servable` | error | every part is refused | nothing more: the version stays loaded |
| `load-extract-unchecked` | warn | an extract's own query reads a table the version's contract does not hold: an earlier release published the version, before 0.30.1 or while the table could not be read, or could not store the type of one of its columns, and this server could not read the table since. A package warning, one per extract, gone once the server has read the table. No version published on 0.31.0 gets it. New in 0.30.1 | the extract's builds (`source_refused`) when 0.30.1 or 0.30.2 published the version without the table; nothing for an earlier one, or where the type could not be stored |
| `load-contract-large` | warn | an inferred contract is above the size threshold; names its column and table counts | nothing |
| `load-binding-record-passed-over` | warn | a placement's or manifest bind's `bindingRecord` was not applied because the version has no input contract (its host named no `contractLocation`); cause `contract`, its generation in `detail`. The version is held to the contract this server captures for it | nothing |
| `load-contract-absent` | warn | the version has no whole contract yet: a table or an SQL text that it reads could not be read in full, or a connection could not be opened, or is no longer configured, when its contract was recorded, and none came from a host (`detail.reason` `no_location`; `capture_set_aside` is no longer reported); cause `contract`. What reads an input whose columns could not be read does not answer; where only the database's own column types could not be read, or an output column has no name, it answers. They are read again when a query names the version, at a reload and at a check | nothing |
| `load-contract-unreadable` | warn | a later release wrote the version's recorded contract, in a format that this release does not read; cause `contract`. The version is held to what its tables hold when it is loaded, and the recorded contract stays as it is (item 26). Before 0.31.0: any contract that could not be read, whose version compiled live, unchecked | nothing |
| `load-virtual-type-conflict` | warn | two declarations of one `virtual()` handle type a column differently: the contract holds the first type, so only it is checked against the table | nothing |
| `load-check-incomplete` | warn | the check could not read all of an input (its columns, or their native types) by the check's deadline, or its read failed without saying that one table is gone: the database or its connection was unreachable or failed for now (busy, out of sessions, rate-limited, resuming, its statement timeout), the read was refused (permission denied, or Snowflake's `does not exist or not authorized`, at any level), a schema, dataset, database or catalog is missing, a credential, extension, download or HTTP read failed, a declared input's check file found missing a table the check's own reads had found (0.25.1), or the error is one Publisher does not know; or no check has read an input DuckDB 2.0 may type otherwise since the version was published on 0.29.x or earlier (0.30.0) | nothing: the handle keeps the verdict it had, and such an input is refused, to queries and builds, until one reads it |
| `load-input-type-changed` | warn | since 0.33.0: a column has another type than in the version published last before this one ([§2](#2-contracts)). A package warning, on the answer to a publish alone; one per table or `.sql()` text, with the columns and both types | nothing |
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
| I7 | **The refusal provider:** the pin-time flag per handle, and the one pre-run hook that answers `SOURCE_REFUSED`; another target is held to the same contract, with no recompile | I1, I6 | M |
| I8 | **Stored tables under the contract:** serve within the bound, stale past the window; with no stored table satisfying the contract, a warehouse-backed source under `live` answers live with a healthy upstream, and an extract or ingest source is refused; rollups for the queries they cover. Replaces the live fallback on an altered upstream and stale-rollup skipping. **Built in 0.25.0** (inputs PR 2b): the bound is the declaration's `freshness.max` (every kind) or twice the window; `refuse` added, `stale_ok` retired (`freshness-stale-ok-retired`), `EXTRACT_EXPIRED` replaced. Ingest sources do not exist yet, so only extracts are refused past the bound | I7 | M |
| I9 | **Load and check surfaces:** `strict` on every load path, `/status` `degraded`, `POST …/checks`, the 409 and 422 shapes, `GET …/versions/{v}/inputs`, and the query-time and "new data arrived" re-checks; the `strictPublish` and `refuseOnDrift` settings proposed in #2372, both on by default ([§8](#8-how-publisher-builds-it)). Reuses #2372's `wholeFileRefusal`, `driftRefusals`, the table half of `planReads` keyed by handle, and the finding `id` hash; drops `load-type-changed`, `load-gate-compare-changed` and `load-compile-failed` ([§8](#8-how-publisher-builds-it), "What #2372 brings") | I6, I7 | M |
| I10 | **Builds over a joined `#(materialize)` side.** A chained build re-roots only its parent (`buildsOver`). A `#(materialize)` source it joins, rather than extends, is read from that source's origin, so its build recomputes the joined side from raw data. (A joined `#@ persist` source is already read as its persisted table, and a rollup over a `#(materialize)` base already compiles over the base's re-rooted copy.) Re-root a joined `#(materialize)` side on its table too, and treat a plan with one as needing a build copy. A join stored with `inline=` on another connection is already refused at plan, because the check compares the join's connection with the source's (`inlineRefusal`, `plan/materialize_plan.ts`: "reads another connection than the source, so one build query cannot read both"). **Built in 0.25.0:** a join the build reads (`inline=`, a `where:` through it, a join of the source a query source's query reads from; not one a query source's trailing `extend` adds without storing it) to a planned side in the same file is recorded on the plan (`joinedStored`) and re-rooted on that side's build source, which the reader's SQL, and so its address, then contains. The same holds for a `#@ persist` side, which a `#(materialize)` build had also read from its origin. A side in another file, a pair-table side, and a join with arguments stay on the origin | I8 | built |
| I11 | **Level order over joined sides.** `chainLevels` assigns the level files and the build-copy visit by parent only (Malloy's planner decides execution order), so a joined `#(materialize)` side need not be at a lower level than the build that reads it. Level by parents and every joined stored side, and refuse a cycle at plan, with the plan code `stored_join_cycle` (decided 2026-12-12). **Built in 0.25.0:** `chainLevels` levels each plan above its parent and every `joinedStored` side, and the build-copy visit and the dot-directory selection follow both; every plan on a cycle is refused at plan as `RefusedSource.reason` `stored_join_cycle`, its message listing the cycle | I10 | built |
| I12 | **Builds that span warehouse locations.** Built in 0.25.0. Before it, no plan check compared the locations of the sides a database build reads (only a `name=` container's location was checked), so a BigQuery build reading datasets in two locations failed at the warehouse. The plan reads each side's dataset location. From 0.31.0 the publish or load warns about a build that spans two, with the reason `cross_connection_location`, and keeps it in the plan (0.25.0 to 0.30.x: refused, except in a published version from 0.30.0), advising an extract of each side into one database. A build whose reads the plan cannot list (a `.sql()` source) or whose dataset location cannot be read is not checked, and can still fail at the warehouse. Publisher never moves a database-tier source on its own: the warning advises, and the author declares the extract | — | not sized |
| I13 | **A per-version push of bindings and flags.** Built in 0.25.0 for flags, with the generation ([§3](#the-binding-record)); a binding-target change answers 400 until the re-path is built. It applies refuse, heal and a binding-target change without a reload; a target change then starts the recompile ([§3](#3-resolution-and-binding)), which the host coordinates. The host uses it to converge every replica on the binding record and to apply environment bindings; without it a refusal costs a reload, which defeats the pin-time flag | I7 | not sized |
| I14 | **The contract from the host:** built in 0.25.0. The strict load returns the contract in both forms, `contracts.malloy` and the machine form; accept it on placement, bind and reload (`contractLocation`) and read it in place of inference; a pre-contract version captured once, by the host's capture load (a reload with `strict=true`, for a version with no contract it can read; one with a readable stored capture of this content answers that capture); standalone, the contract kept in `publisher.db`. From 0.26.0 a host's placement that names no `contractLocation` captures nothing: it compiles live, unchecked, with `load-contract-absent`, until the host names one. Publisher never writes the package format | I3, I4 | not sized |
| I15 | **A dialect-rebind probe:** compile and run a source bound through the contract-backed connection to a fixture of another dialect (Snowflake to DuckDB, say), and record what holds, what fails to compile and what answers differently | I4 | not sized |
| I16 | **Environment-binding targets on the placement.** Built in 0.25.0 as the whole binding record with its generation, `bindingRecord`, on a publish and a manifest bind, carrying flags only ([§3](#the-binding-record)); the targets wait on I13's re-path, and the reload does not carry it yet. Requested by the host. The placement body carries the version's environment-binding targets, one per `{connection, handle}` → target path, for every handle whose resolution-order step 3 matched an environment binding, taken from the environment configuration, whatever the record's current reason (a refused handle's record may name the refusal provider as its target, so the target cannot be read back from the record): a handle since refused or `healed` keeps its environment target, and its refused flag still arrives by I13. They travel as a field beside `contractLocation` (`environmentBindings`), on every placement, bind and reload. The field comes from the host alone: it relays the targets the environment configuration already holds and creates no binding. Publisher authenticates no one and cannot tell a host's call from a client's, so the gateway is the sole control: it admits the field only on the host's path, never from a client ([§3](#who-may-rebind)). On a reload the targets travel on the host's own reload call, which the API spec names beside `contractLocation`'s carriers (below the table), not on the manifest bind; the client `GET …?reload=true` takes no body and carries no targets. On the manifest bind the field widens a shipped contract without breaking it: today the native `PUT …/manifest` takes only `manifestLocation`, refuses any other field with 400 and reads an absent `manifestLocation` as a clear (the legacy combined `PATCH` requires `manifestLocation`). Under I16 the `PUT` also takes the targets (as it must `contractLocation` under I14), and absent still clears, so a host applying targets to a bound version resends its `manifestLocation` in the same body; a body with only the targets clears the manifest and applies the targets. A body that omits the targets leaves them as they are; only a body that carries them changes them, so a manifest-only PUT never clears the targets. The host serializes its own writes to one version's binding (manifest and targets), as it already does for manifest binds, so a resend never reverts a newer write; the exact precondition (for example an expected-version check) is the API spec's. The placement carries the targets current when it is sent; a binding-target change the host pushes after the placement (I13) supersedes them: a compile started under a superseded target never becomes active, and the replica serves the pushed target once its recompile lands, per [§3](#refusal-is-a-flag-a-connection-edit-compiles-nothing-again)'s rebind rule. A new replica's first compile resolves those handles through them ([§3](#the-resolution-order), step 3), answering each `conn.table()` handle through the contract-backed connection with the target's path, and building a literal `conn.virtual()` handle's `virtualMap` entry from its target before that compile ([§8](#8-how-publisher-builds-it)); an environment binding on a `virtual()` handle waits on [Malloy ask 5](#appendix-d-publisher-work-and-malloy-asks), so until then I16 serves the `table()` handles only. Without I16, a placement carries `contractLocation` (I14) and no bindings, so a new replica compiles those handles against the runtime default until the binding push (I13) arrives, and can report a refusal that is spurious: it checked the default path, not the bound target. Until I16 lands, the host ignores refusal reports from a replica it has not yet sent the binding record to. **Decided 2026-12-12** (§9, items 29, 30 and 33): the placement carries the version's whole binding record with its generation, not only the environment targets; `/status` reports each version's `appliedGeneration`, which the host waits for before routing to a replica; a compile started under a superseded generation never becomes active; and a push older than the applied generation answers `409 INPUTS_GENERATION_STALE` | I13, I14 | not sized |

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
