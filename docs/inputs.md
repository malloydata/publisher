# Inputs: interfaces, providers and one resolution order

> **Status: proposed. A design; nothing in it ships.** Every tag, code, route and event below is a
> sketch until it is built. It is the one rule that the [testing design](testing-design.md), the
> [dbt roadmap](dbt-roadmap.md), dlt ingestion and [extracts](extracts.md) use for supplying a
> source's data. Each of them cites this page rather than restating it.

**The rule.** A model depends on interfaces, not on tables. It declares the data it needs as a type
and an injection point. Providers supply that data. One resolver chooses, at load, the relation
behind each injection point, and one check holds that relation to its type. The model never changes
between a test, a dev environment and production. This is dependency injection, or ports and
adapters: depend on an abstraction, and supply the concrete thing at the boundary.

**A word on "binding".** In this page "binding" is prose only: the act of resolving an injection
point to a relation. No code, route or event this page introduces uses the word. Publisher's `Binding` type and
[materialization](materialization.md)'s "bound table" already own it, and mean a stored table
serving a materialized source. What a package version reads is its **inputs**, and the read that
lists them is `…/inputs` ([one read](#7-one-read)).

## 1. The pieces

| Piece | Malloy | Is | Is not |
| --- | --- | --- | --- |
| **Interface** | `type: OrdersT is { … }` | fields and their Malloy types, which every implementation must meet. A field may carry `#(column) compare=` | never names a producer, a connection, a table or a refresh policy |
| **Handle** | the string in `conn.virtual('<handle>')` | a logical name on a connection, resolved by [the order below](#3-one-resolution-order). Only the last step reads it as a table path | |
| **Injection point** | `source: orders is lake.virtual('shop.orders')::OrdersT` | a source that needs an implementation of `OrdersT`, named `shop.orders` on `lake` | |
| **Provider** | a fixture, `#(ingest)`, `#(dbt)`, `#(extract) into=`, an environment binding | something that supplies a relation for a handle | |
| **Input** | resolved, never written in a query | `{connection, handle} → relation`, with its provider, its scope and its contract verdict | |

**Interfaces carry no producer.** Two dlt syncs, a dbt model and a fixture can each implement one
`ChargesT`, so the type names none of them. Shared types live in a contracts file in the package,
which providers and readers both import. A contracts package shared across packages would be a
cross-package reference, which is on ice.

**The type binds every provider, in Malloy types alone.** The load checks a dbt relation against
the type, and ingest and extracts check their staged rows against it before they commit
([§5](#5-one-contract-check-one-code-family)). A provider whose own types differ fails that check;
it does not widen the type. An ingest goes further: it passes the type's columns and types to dlt
as column hints, so the table is created in the declared types from its first run
([§9](#9-decided-and-open), item 2). A type declares no physical type: Malloy's `type:` is logical
(`number`), and there is no `#(column) type=` (item 4).

```malloy
// contracts/orders.malloy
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
import "contracts/orders.malloy"

#(dbt) unique_id="model.jaffle_shop.orders"
source: orders is shop.virtual('model.jaffle_shop.orders')::OrdersT extend {
  primary_key: order_id
  measure: revenue is order_total.sum()
}
```

## 2. Providers, their handles, and who may set them

A provider tag sits on the injection point it provides. An extract is the one exception: its tag
sits on the query that produces it.

| Provider | Declared | Handle | Scope | Who may set it |
| --- | --- | --- | --- | --- |
| **Test fixture** | a file, `tests/fixtures/<set>/<connection>.<handle>.<ext>` | the handle it is named for | one test run | the package author. Never on a request against a production environment |
| **Package provider: ingest** | `#(ingest)` on the injection point | `<sync>.<stream>`, which is also the physical table in the sync's load schema | the package; the table is shared ([ownership](#4-ownership)) | whoever publishes the package |
| **Package provider: dbt** | `#(dbt) unique_id="…"` on the injection point | the dbt `unique_id` (`model.jaffle_shop.orders`). The handle *is* the id, so handles cannot collide | the package | whoever publishes the package |
| **Package provider: extract** | `#(extract) into="<connection>.<target>"` on a query-shaped target | `<target>` on `<connection>` | the package. An extract's address includes its environment and package, so two packages may each own a target `orders` | whoever publishes the package |
| **Environment binding** | the host's environment configuration: `{connection, handle} → table path` | any handle no package provides | the environment | environment admins, as an admin-only write. Never on a query, compile, load or MCP request |
| **Identity default** | nothing | the handle, read as a table path | last resort only | nobody: it applies by rule |

**Handle rules.** A handle is unique per connection within its scope. This design introduces a
reserved prefix for served copies (on main, a served copy's handle is a bare content digest), and
handles that begin with it are reserved at every step: an author's handle with that
prefix is refused, and a served copy's handle never goes through the resolution order. An extract
handle is one identifier: `into="credible.shop.orders"` is not an extract target, because a
schema-qualified name reads the database's own schema.

## 3. One resolution order

For each `{connection, handle}` a load resolves, the first match wins:

1. **A test fixture**, in a test run only.
2. **The package's own provider** of that handle: its `#(ingest)`, `#(dbt)` or `#(extract)`.
3. **An environment binding.**
4. **The identity default**, only on a connection where the environment binds nothing. Once an
   environment binds any handle on a connection, every handle on it that steps 1 and 2 do not
   resolve must be bound too, or it is `load-virtual-source-unbound`. A dev environment that maps
   some names to samples can then never fall through to a production table by accident.

A package's own provider comes before the environment because it is the author's explicit choice
inside the package. The environment binds what no package provides, which is how a dev environment
swaps a production table for a sample. Environment bindings are for handles no package provides:
an environment binding on a handle the package provides is a load error,
`load-virtual-source-bound-twice`, naming the handle and both suppliers. If the binding is added
after the package loaded, the package keeps serving its current model, and its next reload or
publish fails and shows as stale in `/status` `loadErrors`, as every failed reload does. The fix is
to remove the environment binding or drop the package's provider.

**Cross-package references are not supported; they are on ice.** No step resolves a handle to
another package's provider. So publishing one package can never redirect another package's readers:
nothing reads another package's provider, and only an environment admin rebinds what readers see.

The resolver's output is the `virtualMap` Malloy compiles with. It is built once per load and merged
into every per-call map Publisher builds (served copies, view and rollup variants, compile workers).
It is not a store.

**An extract resolves to a pinned relation, not a path.** A reader of an extract reads one
generation at one snapshot ([extracts](extracts.md#readers-are-bound-at-load)). A `virtualMap` value
is a path that Malloy pastes into SQL as written, so resolving a handle to an extract needs the
resolver to hand Malloy a snapshot-pinned relation, which Malloy cannot take today. Until it can, a
package reads its own extracts as it does now, through the target's `.table()`.

## 4. Ownership

Each provider keeps its own ownership rule. This page adds none.

- **Ingest:** one package per sync, decided by the ownership marks on its tables. A second
  package's ingest of the same sync is refused alone at load.
- **Extract:** none across packages, because the address is per package. Within a package, one
  declaration per target.
- **dbt:** none: the `unique_id` is the handle.
- **Environment binding:** stored by the host with the environment's configuration, not on a
  table.

Within one package, two providers of one handle fail the load.

## 5. One contract check, one code family

**The contract is the type plus the source's freshness.** An input's contract is its declared type
and the freshness constraints on the source that reads it. The resolver binds a table to a source
only while the table matches the type and satisfies the source's freshness annotations, and it
binds such a table whenever one exists. A table past its source's freshness bound is refused like
any expired table (code pending; the freshness keys follow the annotation pass).

Every input, whatever its provider, is checked against its type in the load worker, once per load
and off the main thread, and checked again when the input changes ([below](#6-inputs-change-versions-do-not)).
Malloy does not check a virtual source against the relation it is mapped to: it takes the type on
trust. So the check is Publisher's, until Malloy offers one. A typed table (`conn.table('t')::T`) is
the same question and shares the codes. Each finding carries `detail.provider`:

| Code | When |
| --- | --- |
| `load-virtual-source-unbound` | no step resolves the handle |
| `load-virtual-source-bound-twice` | the package provides the handle and the environment binds it too ([§3](#3-one-resolution-order)); the finding names the handle and both suppliers |
| `load-table-missing` | the input names a relation that does not exist (`detail.virtualName`) |
| `load-table-unreadable`, `load-connection-unavailable` | the relation, or its connection, cannot be read at load |
| `load-type-field-missing` | a field the type declares is absent from the relation |
| `load-type-field-mismatch` | the field is present with another type |
| `load-type-field-precision` | a warning, not an error: a `number` declared over a bigint, or over a decimal beyond 2^53. The input is accepted, and values beyond 2^53 are rounded when read through `virtual()::T` ([§9](#9-decided-and-open), item 6) |

A dbt input reports these codes with `detail.provider: "dbt"`. Provider codes (`dbt-*`, `ingest-*`,
`extract-*`) cover only a provider's own declaration and build failures. A fixture has two checks:
`fixture-*` reports a fixture file checked against its type on its own, when it is captured or
edited and by the static check; once a test run loads with it, its contract check reports `load-*`,
as for any provider. Findings use the [check format](check-format.md).

**Refusal is whole-source.** When an input does not satisfy its contract, the source that reads it
is refused, with everything that depends on it: its views, the sources that extend or join it, the
named queries over it, and the indexes built from it. Every query on them fails. Each refused source
reports one finding, and one alert; the rest of the package serves. There are no field-level
partial answers. The exception is `load-virtual-source-bound-twice`, a configuration conflict,
which fails the load.

**Built tables keep their last good table.** A table already built from a refused source while its
contract held (a `#(materialize)` table, a rollup, an extract) keeps serving its last good table,
marked stale, while that table still satisfies the contract. Rebuilds fail until the source is
fixed.

**A provider that writes a table checks before it commits.** Ingest and extracts check the staged
data against the type and fail that build with their own code, so a mismatch never lands in a table
readers can see.

**Before a provider's first build**, a reader answers that provider's awaiting code
(`EXTRACT_AWAITING_BUILD`, which exists, or a proposed `INGEST_AWAITING_BUILD`), and past its
freshness bound its expired code. Each answer's body carries `{handle, provider, …}` in one shape.

## 6. Inputs change; versions do not

An input changes when an environment rebinds a handle, an ingest commits, an extract's generation
moves, or a dbt run finishes. Each producer emits one event, **new data arrived**, once per run, as
a batch: `{changed[], failed[], asOf}`, each item shaped like a `TableRead` plus its handle. A run
that lands `orders` and then `customers` therefore never rebuilds a reader that joins them in
between.

The dbt roadmap's [S6](dbt-roadmap.md#the-open-source-primitives) `table-changes` core is the one
implementation, and every producer calls it: dbt at the end of its run, ingest at the end of its
run, an extract when a generation binds, and the host when an environment rebinds. The package
version does not change. The affected inputs are checked again, and their readers rebuild: by the
data-version rule where one exists (a lake table's snapshot id), and with `forceRefresh` where one
does not.

Data tests written `on="data"` and a refresh-on-change trigger would subscribe to the event. Both
are pending the annotation pass on freshness and schedules.

## 7. One read

`GET …/versions/{v}/inputs` lists one row per `{connection, handle}` the version reads: the relation
it resolved to, the provider's kind and scope, the step that resolved it, the contract verdict and
its findings, `dataAsOf` and `dataVersion`. The `extracts[]` status rows, and the planned `ingests[]`
rows, are this row filtered by provider kind. The Console, an agent and lineage read it to answer
"where does this source's data come from?".

## 8. What it waits on

Each plan that uses this rule waits on the same Malloy work:

- `virtual_source` out of experimental, so `type:`, `::` and `virtual()` need no `##!` flag;
- a `TableRead` of kind `virtual` in a query's read set, so lineage and rebuilds see a handle;
- an API to check a relation against a type, which Publisher's own load check stands in for until
  then;
- integer types, so an id wider than 2^53 can be declared without losing precision;
- for extracts, a snapshot-pinned relation in a virtual map ([§3](#3-one-resolution-order)).

## 9. Decided, and open

Decided:

1. **A package's own provider comes before the environment** (steps 2 and 3), and the two never
   supply one handle: an environment binding on a handle the package provides is a load error,
   `load-virtual-source-bound-twice`, naming the handle and both suppliers. If the binding is added
   after the package loaded, the package keeps serving its current model, and its next reload or
   publish fails and shows as stale in `/status` `loadErrors`, as every failed reload does. The fix is
   to remove the environment binding or drop the package's provider.
2. **The type steers dlt.** An ingest passes the type's declared columns and types to dlt as
   column hints, from Malloy types alone, so the table is created in the declared types from the
   first run, and a field declared `string` lands as a string. The mapping: `number` to `double`,
   `string` to `text`, `boolean` to `bool`, `date` to `date`, `timestamp` to `timestamp` with the
   `timezone` hint false, `timestamptz` to `timestamp` with the `timezone` hint true (dlt's
   default), and the integer and decimal kinds once Malloy has
   them. Two guards: the sync sets dlt's schema contract to
   `data_type: "freeze"`, so a value that does not fit a hinted column fails the run rather than
   landing in a variant column (`created_at__v_text`); and the check before commit still runs, for a
   declared column the source never sent and for nullability. Hinting only where dlt's own type is
   wider was rejected, because the table's types would then depend on the first batch.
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
6. **A `number` over a bigint or a wide decimal warns, for every provider.** Until Malloy can
   declare a bigint ([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216))
   and decimal precision and scale
   ([malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)), a `number`
   declared over a bigint, or over a decimal beyond 2^53, on a virtual source is accepted with a
   warning, `load-type-field-precision`, not refused as `load-type-field-mismatch`. It carries
   `detail.provider`, says that values beyond 2^53 are rounded when read through `virtual()::T`,
   repeats on each load and shows in `/status`. A source over that column already reads it as
   `number` today, so refusing the pair would refuse what is already served. Ids known to exceed
   2^53, and exact money, are still declared `string` (item 5). Ingest is unaffected: its hints map
   `number` to `double`. When #3216 and #3330 land, the type can say the kind and the warning goes.

7. **Refusal is whole-source, permanently.** A source whose input does not satisfy its contract is
   refused with everything that depends on it (views, sources that extend or join it, named
   queries, indexes), one finding and alert per source, and the rest of the package serves. No
   field-level partial answers; the Malloy request for field-level refusal is withdrawn.
8. **Built tables from a refused source** keep serving their last good table, marked stale, while
   it still satisfies the contract; rebuilds fail until the source is fixed.
9. **Freshness is part of the contract.** A binding's contract is its declared type plus the
   source's freshness constraints. The resolver binds a table only while it matches both, and binds
   one whenever one exists; a table past the source's freshness bound is refused like any expired
   table. The keys follow the annotation pass.

No design item is open. Pending elsewhere: freshness and schedule keys on providers, and which
checks subscribe to "new data arrived", wait for the annotation pass.
