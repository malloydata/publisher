<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Security hardening by construction

> **Status: proposed, for 0.34.0 and 0.35.0. Not built.** Sections 7 (but for G1), 8 and 9 are 0.35.0's. G1 (section 7) and C3 (section 10) ship from `main` when ready, in 0.34.0 at the latest. [The 0.34.0 brief](../plans/0.34.0-brief.md) lists the rows. Nothing here
> is decided until that brief is approved, and the 0.35.0 parts (those sections, and their lines in sections 12 to 14) are
> decided by 0.35.0's own brief. Every new name is in [section 14](#14-names-to-approve) for the maintainer to
> approve.

Publisher is a microservice behind the gateway that authenticates its users
([the operating model](../security-posture.md#operating-model-a-microservice-behind-your-gateway)). This design does not
change that. It changes how the server holds the defences it already claims: each one by a type, by one place, or by the
database engine, and none by a list of call sites or a list of names that must be kept up to date.

Paths below are under `packages/server/src/`. Counts are of `main` on 2026-12-28, without specs and test helpers.

## 1. The shapes this replaces

A review of the server's hardening work sorted it by the shape of the code that keeps needing such work. It read code and
history, and ran nothing. Six shapes cover nearly all of it.

| Shape                                                              | Code this replaces                                                                                                                                       |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **A list of refused names** over an engine that keeps adding names | `service/duckdb/duckdb_introspection.ts`: about 95 names and prefixes                                                                                    |
| **Two readers of one text**                                        | Publisher's own SQL tokenizer in `service/duckdb/duckdb_lockdown.ts`                                                                                     |
| **Checks at each place SQL is produced**                           | four copies in `controller/connection.controller.ts`; `service/model/author_sql_inventory.ts`; checks added to Malloy's classes at start                 |
| **Two answers where three are needed**                             | the return types of the admission checks; the lock marks in `service/duckdb/duckdb_lockdown.ts`                                                          |
| **Access facts read from model text**                              | `service/materialization/text/`, `service/extracts/extract_scan.ts`                                                                                      |
| **One fact in several hand-kept lists,** and text cleaned later    | the lists of connection fields by kind; `redactSecrets` called at 125 places; `escapeSQL` at 134; `safeJoinUnderRoot` at 110, beside hand-written checks |

Two more observations shape the design:

- **Cost limits live in several places.** Request size and depth are limited parser by parser.
- **The changes that closed a whole class all moved the rule to one place or to the engine:** an allowed list over DuckDB's
  own parse for a managed connection ([#1991](https://github.com/malloydata/publisher/pull/1991)), a secret directory and a
  temp directory per instance ([#2284](https://github.com/malloydata/publisher/pull/2284),
  [#2811](https://github.com/malloydata/publisher/pull/2811)), one processor for every span
  ([#2889](https://github.com/malloydata/publisher/pull/2889)). This design does the same everywhere.

## 2. The rules

Every row of the two releases serves one of these. A change that breaks one fails a spec ([section 12](#12-ratchets)).

1. **One door.** Text becomes a statement on a database in one module, and only a value that module made can be run.
2. **Allow, never refuse by name.** What a caller or a package may do is a list of what is allowed. Anything else is
   refused, including what a later engine adds.
3. **One reader.** The engine that will run a text, at the same version and with the same extensions loaded, is the one
   that parses it for the check. Publisher keeps no parser of
   its own for SQL, and no normaliser of its own for a path the engine will open.
4. **Three answers.** A check answers admit, refuse or unknown, and the type makes every caller handle unknown.
5. **The engine's state is the state.** Publisher asks the engine whether it is locked, and keeps no mark of its own that
   can differ.
6. **Run what was governed.** The thing the access rules judged is the thing that runs, as one value.
7. **A fact is declared once.** Lists that must agree are made from one declaration.
8. **A secret is a type, not a pattern.** A secret value cannot be printed by accident; cleaning text is the backstop.
9. **Every request has a budget.** Cost is bounded where the request enters, and each of Publisher's parsers draws on it.

## 3. The door: one connection type

**Today.** A Malloy connection is used directly. `runSQL` is called at 186 places. On DuckDB the check is added to
Malloy's own classes at start (`installDuckDBStatementLockdown`), and two `AsyncLocalStorage` values mark a statement as
Publisher's own or as operator setup.

**The design.** `service/sql/` (a new module) owns three statement classes and one wrapper. It sits below
`service/connections/` and `service/duckdb/` and imports neither: a caller hands it the connection, its scope and its
option sets, and `service/duckdb/` opens the parsing instance for it.

```ts
/** SQL a caller or a package shaped, after admission. Only admit() makes one. */
class AdmittedStatement {
  readonly sql: string;
  readonly connection: ConnectionKey;
}

/** SQL Publisher wrote itself. Only the builder (section 5) makes one. */
class OwnStatement {
  readonly sql: string;
}

/** SQL Malloy compiled from a query the governor passed: one statement. */
class CompiledStatement {
  readonly sql: string;
  readonly reached: AuthorSqlReached;
}

interface Database {
  run(
    statement: AdmittedStatement | OwnStatement | CompiledStatement,
    options?: RunOptions,
  ): Promise<Rows>;
  stream(
    statement: AdmittedStatement | CompiledStatement,
    options?: RunOptions,
  ): AsyncIterable<Row>;
  schemaOf(statement: AdmittedStatement): Promise<Schema>;
  schemaOfTable(table: TablePath): Promise<Schema>;
  estimate(
    statement: AdmittedStatement | CompiledStatement,
  ): Promise<CostEstimate | undefined>;
}
```

- **The classes cannot be made elsewhere.** Each constructor needs a token private to `service/sql/`, and `run` checks
  that the value is one it made (a `WeakSet`), so a cast or a copy does not pass. A lint rule refuses a type assertion to
  one of the three. No statement crosses a thread: a load worker holds proxy connections only, as today.
- **`RunOptions` carries what a run needs today:** the row limit, the cancel signal, the statement timing.
- **The origin is in the class,** so the two `AsyncLocalStorage` values go. Operator `setupSQL` is a fourth class with
  its own constructor, called from one place, behind its setting.
- **A class says how a text was made. It does not say the text may run now.** `run` is the authority: it asks the
  connection's scope and the permit for every statement, and reads the engine's state
  ([section 6](#6-answers-and-state)).
- **A caller's temporary table** (`sqlTemporaryTable`) is an `OwnStatement` that the builder wraps around an
  `AdmittedStatement`.
- **A build session is a `Database` too.** Its own statements are `OwnStatement`s; the author's query inside a build is
  admitted as a query is.

### How Malloy's SQL goes through the door

Malloy's runtime hands a plain string to its connection, so a wrapper under Malloy cannot tell a compiled query from any
other text. So Publisher asks Malloy for the SQL and runs it itself. A spike showed this needs no change in Malloy
([pull request 3422](https://github.com/malloydata/publisher/pull/3422), not for merge).

- The executor compiles the query the governor passed with Malloy, builds a `CompiledStatement` from the prepared
  result, runs it through `Database`, and has Malloy wrap the rows in its `Result` (`Malloy.run` with the prepared
  result and a connection, made in `service/sql/`, that runs that one statement once through `Database`). The executor is given the connection lookup. In 0.34.0 its input is what the governor returns today; G2, in
  0.35.0, narrows it to a `GovernedQuery` ([section 7](#7-one-governed-query)).
- **A compiled statement is one statement.** The pinned Malloy (0.0.442) never calls the code that puts a statement
  before a query, in any dialect, so there is nothing to split off, and rule 1 of [admission](#on-duckdb) refuses a compiled text that holds more than one.
- **One site runs a caller's compiled query:** `service/query/query_execution.ts`, which `sql_generation_sites.spec.ts`
  pins. The server does not use Malloy's streaming run, its cost estimate on a compiled query or its index search.
  Builds and extract builds already take the SQL text and run it themselves. `stream` and `estimate` take a
  `CompiledStatement` for a later caller; none exists today.
- The Malloy runtime is given a connection that can **read schemas only** (`schemaOf`, `schemaOfTable`); its run
  methods throw. Every place that builds a runtime today gets it from one factory.
- **On DuckDB a `CompiledStatement` is parsed too,** as every statement on a locked instance is today. The parse holds
  it to the allowed kinds, the `malloy` part of the list with the functions its admitted author SQL uses, and the tables
  the query's model declares. Whether this parse needs a memory, or
  can be dropped, is decided on measured figures ([section 6](#6-answers-and-state)), never assumed. In 0.34.0 `reached` is
  filled from the load's record of the model's admitted author SQL; from 0.35.0 it comes from the `GovernedQuery`.

**What goes:** the four route copies, `installDuckDBStatementLockdown`, the dialect patch in
`service/core/native_type_names.ts` (its check moves into the compile that makes a `CompiledStatement`),
`runAsInternalStatement`, `runAsOperatorSetup`, and direct calls of the lockdown's text checks. Code that uses a
database driver directly, without Malloy, moves behind `Database` or is listed in the ratchet with its reason.

**Failure and rollback.** The wrapper adds no dependency and no stored state. While it is built it sits behind an internal
switch on the release branch ([section 13](#13-how-it-is-built-and-rolled-out)); the switch never ships.

## 4. Admission

`admit(text, connection, origin)` is the one function that makes an `AdmittedStatement`. `origin` is `caller` (a raw
SQL route) or `author` (a model's `.sql()`, `.table()` path or `sql_*` expression, wherever in the package it is
written).

### On DuckDB

The text is parsed by DuckDB (`json_serialize_sql`), on an instance kept only for parsing, so a text reaches an instance
that holds data only once it is admitted. There is one parsing instance per set of loaded extensions, and a spec compares
its extension list with the target's. The catalog lookups of rules 4 and 5 run on the connection the text will run on,
as `OwnStatement`s. The statement is admitted when all of these hold:

1. **It is one statement, and that statement is a plain `SELECT`** (set operations and CTEs that only read included).
   The count is DuckDB's. A text DuckDB cannot serialize is refused.
2. **Every node of the parse is of an allowed kind.** The walk reads the whole tree, and a node class, a table reference
   type or an expression type it does not know is refused. So a form a later DuckDB adds is refused until someone places
   it.
3. **Every function and operator is allowed** for that connection: the server's list, plus the connection's own
   `allowedFunctions`. In DuckDB's parse an operator is a function with a symbolic name, so the list holds both.
4. **Every table reference is a name the connection may read.** Admission asks the engine's catalog, by one
   `OwnStatement`, for every object a name could be on the connection's search path. A reference is admitted only when
   every such object is readable for the connection type, and a name with more than one possible meaning is refused. A
   system view is readable only when listed. A reference with no match, such
   as a file path written as a table, is a reader call under rule 3.
5. **Every function name is looked up the same way,** and is admitted only when every match is the engine's built-in.
   Malloy creates no macro. A macro the connection's `setupSQL` created is the operator's: it is admitted only when its
   name is in that connection's `allowedFunctions`.
6. **The statement carries what it resolved.** An `AdmittedStatement` holds the catalog objects and functions its names
   matched, and `run` compares that list with the connection's scope and allowed list.

**Paths are the engine's to judge.** Publisher does not compare a path in the text with the allowed directories: DuckDB's
own allowed directories and paths are the authority, and a reader is allowed only on a connection where the engine
confines paths. `allowedFunctions` cannot change that: a connection whose engine does not confine paths and whose
`allowedFunctions` names a function that reads files (one in `readers`, or one the function catalog spec records as
reading files) is refused as misconfigured. Each function in `readers` is listed by name, and the function catalog spec records for each one why it is
there. Admission may say early that a literal path is outside the allowed ones, as a better message and
never as the rule.

A raw SQL expression (`sql_number("…")`) is admitted as the one expression of `SELECT (…)`, as today.

**The allowed list** is one file, `service/sql/duckdb_allowed.ts`, in four parts:

| Part      | Holds                                                                                                      | Who may use it                                        |
| --------- | ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `kinds`   | the node classes, table reference types and expression types of a plain `SELECT`                           | every statement                                       |
| `malloy`  | every function and operator Malloy's DuckDB dialect can write, taken from the dialect and pinned by a spec | every statement                                       |
| `pure`    | DuckDB functions that read no file, no network and no state of the instance or session                     | caller and author SQL                                 |
| `readers` | the file readers (`read_parquet`, `read_csv`, `read_json`, their `_auto` forms, `read_xlsx`, `glob`)       | caller and author SQL where the engine confines paths |

A function in none of them is refused with a message that names it and the connection field that would allow it. A spec
([the function catalog spec](#12-ratchets)) reads the function catalog of the shipped DuckDB with every extension Publisher loads, and fails
when a function is in no part and not on a list of "refused, with the reason". So an engine upgrade cannot add a function
silently in either direction.

**What this retires:** the list of refused names, the word scan over raw text, the tokenizer and the path scan. A
statement that is not a `SELECT` has no admitted form at all; Publisher's own are `OwnStatement`s.

**What the engine still enforces,** unchanged and still required: external access off, allowed directories and paths, a
locked configuration, a secret directory and a temp directory per instance, no extension install. Admission is the second
layer over these, not a replacement.

**Cost.** Admission runs when a package loads, when a raw SQL request arrives and, on DuckDB, when a compiled statement
runs. Nothing is remembered at first ([section 6](#6-answers-and-state)). It is timed on the first version of the door
that works end to end, and the load test measures it again before the switch ([section 13](#13-how-it-is-built-and-rolled-out)).

### On other databases

Publisher has no parser for another database's SQL, and does not write one (rule 3). So:

- **Author SQL** is admitted by origin alone: it is package content, which the operator chose to run
  ([the trust boundary](../security-posture.md#the-trust-boundary)). The credential of the connection is the limit.
- **Caller SQL** on the raw SQL routes is admitted only when the connection's `rawSql` field is `"on"`.
- **A cast's type name and a record's field names** in compiled Malloy are checked in the compile for every dialect, as
  today, until Malloy checks them itself.

[security-posture.md](../security-posture.md) gains one table of exactly this: per database, what Publisher checks and what
it leaves to the credential.

### The 0.34.0 warning

S4 breaks author SQL that uses a function or a form outside the list, so it ships over two releases. 0.34.0 builds the
new admission beside the old one and runs both at load: the old one decides, and the new one refuses nothing and warns
for each statement it would refuse (`sql-not-allowed`), counted in `publisher_deprecated_usage_total`, with an entry in
[the deprecation register](../deprecations.md). 0.35.0 starts to refuse. The first list is approved before the warning's
row, and the counts decide what it must still cover. The connection field `allowedFunctions` ships with the warning, in
0.34.0, and is read only by it there, so an operator can clear a warning by listing a function before the upgrade to
0.35.0.

## 5. Publisher's own SQL

One builder in `service/sql/own.ts`:

```ts
own`ATTACH ${lit(path)} AS ${ident(name)} (TYPE ${keyword(type)}, READ_ONLY)`;
```

- A value enters only as `ident()`, `lit()`, `keyword()` (from a closed set), `table()` or another statement of the
  module. A plain string in a hole is a type error.
- Quoting is per dialect and lives in `service/core/quoting.ts`. The other helpers and the inline escapes move there or
  go.
- A secret enters through `lit()` from a field marked as one, and the built statement is marked so that its text is
  never logged. From 0.35.0 it enters as a `Secret` ([section 9](#9-connection-fields-and-secrets)).

`escapeSQL` is deleted when its last caller has moved.

## 6. Answers and state

```ts
type Verdict<T> = { admit: T } | { refuse: Refusal } | { unknown: Cause };
```

- **Unknown is never admit.** A caller route answers it as 503 with a retry, the answer a check short of memory gives
  today. A load does not serve the text and reports the version as it reports a check that has not finished. A build
  stops the step. Each is a `switch` the compiler checks for all three cases.
- **Every admission check returns a `Verdict`.**
- **Locked is asked, not remembered.** After setup and before the first admitted statement, the wrapper reads the
  engine's own settings and compares them with what the connection type declares. A difference closes the session.
  The settings compared are exactly the options the connection type opens with, read from the same option sets in
  `service/duckdb/duckdb_lockdown.ts` that set them, so a setting is checked whenever it is set.
- **There is no memory of admitted texts at first.** Every statement is judged each time. If the timing of admission
  shows a need, a memory is added per instance: keyed by the text, the engine's version and the connection's allowed
  list, dropped with the instance, and holding the parse and what the names resolved to, never the answer of `run`.

## 7. One governed query

- **G1, privileges.** Request privileges are decided in one place in the governor. A route passes what it received.
- **G2, the governed query.** `govern()` returns a `GovernedQuery`: the compiled query, the gates that were applied,
  the stored tables it may be answered from, and the author SQL it reaches. Like a statement, it can be made only by its
  owner. The executor's only input is a `GovernedQuery`, and its compile to SQL is what makes a `CompiledStatement`
  ([section 3](#3-the-door-one-connection-type)). A build goes through the same door with a build policy.
- **G3, one lookup.** Gates are looked up through one function, `gatesOf(source)`, for the whole model.
- **Every compile travels with the query.** The governed query carries every compile made for it, as one value.

## 8. Stored answers

A build records the **facts** its rows depend on that [the table's address](hashing.md) does not already hold. What the
address holds (the text the table was built from, the connection's stored identity) stays in the address and is not
recorded twice.

| Fact            | Recorded as                                       | Compared                                     |
| --------------- | ------------------------------------------------- | -------------------------------------------- |
| arguments       | the resolved value of every parameter             | with the query's, at each query              |
| time zone       | the zone each stage ran in                        | with the query's, at each query              |
| text comparison | the collation of each text column the table holds | with the live column's, when the table binds |

**A query is answered from a stored table only when every recorded fact matches.** A fact the record does not hold is
_unknown_, and unknown answers live, or refuses under `freshness.fallback="refuse"`. A new kind of fact is one line in
one record type.

**A table built before its facts were recorded keeps today's rules until its next build.** An entry with no facts at all
is judged by the checks of 0.34.x, so an upgrade moves no query to the warehouse and refuses no source. Those checks are
deleted in a release after 0.35.0, which 0.35.0's brief names; a table without facts is unknown from then on.

- **A property of the build that no query can match is not a fact.** A source that reads the clock, or whose result
  depends on a session setting, is decided when the build is planned, as today.
- **Facts travel in the manifest entry,** since a host binds tables from manifests. That is a wire change, agreed with
  the downstream consumer before the row ([consumer-contract.md](../consumer-contract.md)).
- **The address does not move.** G5 makes the address by one function from one record type and changes no value: a spec
  pins the address of each kind of stored table before the move. A value that had to move would be a scheme bump under [hashing.md](hashing.md), which
  0.35.0 does not make.

**Waits on Malloy:** an extension's base, a stage's zone and a parameter's resolution are read today from model text or by
following the compiler. They move to the compiled model when Malloy records them (G6). Until then the text readers stay,
and answer through a `Verdict`.

## 9. Connection fields and secrets

**One schema.** `service/connections/fields.ts` declares each field of each connection type once, with its kind, whether
a read returns it and where the store keeps it:

```ts
field("password", { kind: "secret", read: "withheld", store: "sealed" });
field("host", { kind: "address", read: "returned", store: "settings" });
```

From it are made, and no longer written by hand: the public view of a connection, the update merge, the secret-free
digest, the extract's connection identity, the store's split into settings and secrets, and the field names the masker
knows. `api-doc.yaml` stays the source of the API's shape, and a spec fails when a field there has no declaration or the
two disagree. A server setting's `secret` flag in the settings registry is a different thing and stays where it is.

**A secret value.** `Secret<T>` holds the value in a private field. `toString`, `toJSON` and `util.inspect` answer a
mark. `reveal(secret, to)` is the one way out, and `to` is a closed set: a driver's options, the statement builder, the
sealing of the store. Config loading makes `Secret`s from the fields the schema marks.

**A driver's error.** `DriverError` has `publicMessage` (fixed words and a code) and `operatorDetail` (the database's
own words, which only the operator log opens). `redactSecrets` stays at the exits as the backstop, and its other calls
go as their text stops carrying anything.

## 10. Files

`path_safety.ts` gains `under(root, ...parts)`, the one path-containment function. It returns a `ContainedPath`, made
only there. File functions that take a path from outside the server take a `ContainedPath`. The hand-written checks move
to it, and a lint rule refuses a new one.

## 11. Request cost and listeners

- **A budget.** `WorkBudget` is made at admission from settings: bytes of text, nodes parsed, steps walked. It is carried
  on the request's context, and each of Publisher's parsers and walkers spends from it and stops with
  `WORK_BUDGET_EXCEEDED` (400). The scattered depth and size constants become draws on it. It covers Publisher's own
  checks too. Malloy's compiler and DuckDB's parser cannot draw on
  it: they are bounded by the size of the text they are given and by their own limits. A package load has a budget of its
  own, larger, from its own setting.
- **Listeners.** The Host and Origin guard of the admin listener (`routes/host_origin_guard.ts`) is put on the main API
  and on MCP, each with its own allowed list. Loopback names and a `Host` that is an IP address always pass, any other name must be in the
  listener's allowed list, and `"*"` turns the check off. MCP accepts an `Origin` listed in `mcp.corsOrigins`, and `*` as its only entry accepts any; it gets no
  setting of its own for this. As on the admin listener, a request with neither `Origin` nor
  `Sec-Fetch-Site` is not a browser's. The downstream consumer's router and probes are checked against this before the
  row merges.

## 12. Ratchets

- **The ratchet.** `security_ratchet.spec.ts`, added by S1, counts, and lets each count only fall: calls of a Malloy
  connection's run methods outside `service/sql/`; direct use of a database driver; `escapeSQL`; SQL keywords in template
  strings outside the builder. The row that ends a form lowers its count, and S7 asserts zero for the door. G1 and C3
  each add the count they end, with the spec if it does not exist yet (context values that grant a privilege;
  hand-written path checks). C2 adds `redactSecrets` outside the listed exits in 0.35.0.
- **The function catalog spec,** part of S4. `duckdb_function_catalog.spec.ts` places every function of the shipped DuckDB and its extensions
  ([section 4](#4-admission)).
- **Security paths.** `service/sql/`, with the builder, is added to `scripts/release/security-paths.mjs` in 0.34.0, and
  `service/connections/fields.ts` in 0.35.0.

## 13. How it is built and rolled out

- **Beside, then switch, then delete.** Each replacement (the door in 0.34.0; the admission of author SQL, beside the old one in 0.34.0 and switched in 0.35.0; the field schema and the governed query in 0.35.0) is
  built beside the code it replaces, in steps of at most about 5,000 changed lines. A step that turns it on is small and
  alone. A step that deletes the old code is another. The internal switch never ships.
- **Both run in tests first.** While both exist, a spec runs the old check and the new on the same corpus (every SQL text
  in the specs and the example packages) and reports both directions: a text the old one refuses and the new one admits
  fails the spec, and a text the old one admits and the new one refuses is listed, since each is a breaking change to
  decide.
- **Speed first.** The main-thread check and a short load test run on the first step with the door on, before review.
- **Warn, then refuse.** 0.34.0 warns for the author SQL that S4 will refuse, and refuses none of it. 0.35.0 refuses it.
- **Rollback.** 0.34.0 rolls back to 0.33.x. The hardening rows bring no store migration of their own. 0.34.0 also drops
  the copies that 0.33.0 no longer uses (#2852), which a rollback to 0.33.x is designed to survive. 0.33.0's specs cover
  a store without the old contract column and a run without the copies; the rollback itself, from a store that 0.34.0
  wrote, is still to be tested. 0.33.x reads a run's fields from their own columns and a contract from `contract_file` alone. 0.35.0 rolls back to
  0.34.x: a package whose author SQL 0.35.0 refuses loads there again, with the warning, and G4 adds facts to the build
  record and the manifest entry, which 0.34.x ignores.

## 14. Names to approve

None of these is approved. The Release column says when each is needed: the 0.34.0 names in that release's
API review, `sql-not-allowed` and `allowedFunctions` among them, and the 0.35.0 names with 0.35.0's brief. Where a name
follows the refusal of author SQL, its release is open.

| Name                               | Kind                                  | Meaning                                                                                                 | Release                                         |
| ---------------------------------- | ------------------------------------- | ------------------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `allowedFunctions`                 | connection field (DuckDB)             | function names this connection allows beyond the server's list                                          | 0.34.0, read by the warning                     |
| `rawSql`                           | connection field                      | `"on"` (the default) or `"off"`: whether the raw SQL routes serve it                                    | 0.34.0                                          |
| `sql-not-allowed`                  | load error and warning code           | a statement uses a function or a form that is not allowed                                               | 0.34.0 as the warning, 0.35.0 as the load error |
| `SQL_NOT_ADMITTED`                 | error reason, 400                     | raw SQL that admission refused                                                                          | open: 0.34.0 or 0.35.0                          |
| `WORK_BUDGET_EXCEEDED`             | error reason, 400                     | the request's checks cost more than its budget                                                          | open: 0.34.0 or 0.35.0                          |
| `request.workBudget.*`             | settings                              | the budget's three limits; `packageLoad.workBudget.*` for a load                                        | open: 0.34.0 or 0.35.0                          |
| `allowedHosts`, `mcp.allowedHosts` | settings                              | names the main API and MCP answer to, beside loopback names and IP addresses; `"*"` turns the check off | 0.34.0                                          |
| `allowedOrigins`                   | setting                               | origins the main API accepts, for a Console served from another origin                                  | 0.34.0                                          |
| `facts`                            | build record and manifest entry field | the facts of [section 8](#8-stored-answers)                                                             | 0.35.0                                          |

The 503 of a check that could not tell keeps today's status and message; whether it gains a reason value is for the
plan's API review.

## 15. What this does not do

- It does not authenticate users, and it does not make a directly exposed server safe.
- It does not sandbox package content. A package is still code the operator chose to run, and a model's SQL on a database
  Publisher cannot parse is limited by the connection's credential.
- It does not move DuckDB out of the server's process. That is S10 in the brief's "Not ready yet", and it is decided on
  measurements.
