<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Inputs and contracts: compile against a record, check the real tables

> **Status: design of record for 0.31.0. Not built yet.** The settings, fields and codes that this page introduces are
> in no release until the release notes say so, and their names may change until then. [Part
> 12](#12-what-must-be-proved-while-building) lists what must be proved while building. "Not measured" marks a claim
> with no number behind it yet. Facts about 0.30.0 come from reading its code.

A Malloy model reads tables that Publisher does not own. Somebody can drop a column, change its type or remove a table
while a published version is answering queries. This page describes how 0.31.0 deals with that: each published version
has a written record of the tables it needs, a model compiles against that record and never against a live database, and
Publisher goes on checking that the real tables still match it.

The design takes the simplest form that meets the goal. Where a simpler form may cost speed, money or a refusal, [part
14](#14-what-was-kept-simple-and-what-to-measure) says so, with what to measure after the release.

Related pages: [inputs](../inputs.md) describes what is built today, and [bindings](bindings.md) who decides what a
source reads. [Compiled models](storage-hierarchy.md) is the storage design of the same release, and [part
11](#11-where-this-meets-the-storage-design) says where the two meet. See also [package
versions](../package-versions.md), [connections](../connections.md), [running behind a host](../host-integration.md) and
[hashing](hashing.md).

## 1. The rule

> A model compiles against its version's contract, never against a database. At run time, Publisher checks that the real
> tables still match the contract. An input that no longer matches answers with an explanation, never with rows.

Five points follow:

1. A contract is the record of what the version's compiles asked for. It is written once, when it is whole, and never
   changed.
2. Each input is bound to the table of its name, and that table is looked at again while it is in use.
3. A check compares schemas. It compiles nothing.
4. One component reads schemas, and one component compiles.
5. A change to a column that no compiled model of the version holds has no effect. So an unused table or column can be
   removed without touching the versions that are serving.

**Example.** Version 1.4.0 of `shop` reads `warehouse.shop.orders`, which has seven columns. The source `orders` hides
two of them with `except:`. The contract holds the table as it was read, and marks five columns as watched. A week later
`created_at` goes from `DATE` to `TIMESTAMP`. The next check sees it. Nothing compiles. A query on `orders` answers 409:
"what `order_date` reads was a date and is now a timestamp". Somebody changes the column back; the next query checks
first and gets its rows. If somebody drops one of the two hidden columns, nothing happens.

**Known patterns.** A database's prepared statement is a compiled thing with recorded dependencies, checked when it is
used. HTTP's stale-while-revalidate and stale-if-error give the ages of a check. A schema registry keeps records that
are written once and named by their hash.

## 2. Terms

| Term            | Meaning                                                                                                  |
| --------------- | -------------------------------------------------------------------------------------------------------- |
| Input           | a table, or an author's `.sql()` query, that some compile of the version asked a connection about        |
| Contract        | all inputs of one version: for each, the schema as it was read, and its watched columns. One file        |
| Capture         | reading those schemas from the database, to make the contract                                            |
| Whole           | said of a capture that read the schema of every input, and was not cut short                             |
| Watched columns | the columns of an input that may not change ([part 4](#which-columns-are-watched))                       |
| Observation     | one reading of a table's schema, with its time. It belongs to a connection and a table, not to a version |
| State           | bound, waiting or broken. It is worked out from the contract and the observation, and never stored       |
| Explanation     | what a broken input answers instead of rows                                                              |
| Host            | a service that places versions on several Publisher servers                                              |
| Maker           | the one component that compiles model files. The storage design describes it                             |

## 3. The components

| Component | Its one job                                                                                                                                                       | It never                                          |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| Reader    | sends the schema statement of each database                                                                                                                       | compiles or decides                               |
| Capture   | answers every schema request of every compile of a version, and keeps a log: it reads, stores the schema in the contract's form, and answers from the stored form | gives a compiler something that is not in its log |
| Maker     | compiles. It is given a source of schemas: a capture, or a contract                                                                                               | is given a connection                             |
| Store     | keeps the contract in the version's row, and the observations                                                                                                     | reads a database                                  |
| Checker   | runs one check for a connection when a read needs it, and writes observations                                                                                     | compiles, or changes a contract                   |
| Judge     | a pure function: contract and observation in; bound, waiting, or broken with its explanation out                                                                  | reads anything                                    |
| Permit    | asks the judge before every query, SQL text and build, after the access rules. It also decides which schemas may be read                                          | lets SQL out for a broken input                   |

```text
 publish ─▶ MAKER ─schema requests─▶ CAPTURE ─▶ READER ─▶ database
              │                         │ whole?
              ▼                         ▼
        saved models              STORE: contract (once)
                                        │
 query, build ─▶ PERMIT ─▶ JUDGE(contract, observation) ─▶ table, or explanation
                    │                        ▲
                    └─ check is old ─▶ CHECKER ─▶ READER ─▶ database
```

**Two types keep the parts apart.** A `SchemaSource` answers a compiler and cannot run SQL. An `Executor` runs SQL, has
no schema methods, and can only be made with a permit. So no compile can run a query, and no query can go out without
the judge.

**Only two places build a Malloy runtime,** and a lint rule holds that, with two named exceptions in 0.31.0: the plan of
a build run, which only specs compile from 0.32.0, and the old job that loads a whole package, which only checks use, until 0.31.1. The maker
compiles model files. The query compiler compiles a caller's own query text over the saved models; its `SchemaSource` is the contract, so it reads no database either.

## 4. The contract

### What is in it

A table is in the contract if, and only if, a compile asked for it. Every compile of the version runs inside the
capture: model files, notebooks, the build plan, the queries of extracts, rollups, stored views and queries, and the
trial compiles of access rules. A later compile that asks for another table is an error.

For each input the file holds its connection, its name, its dialect, its schema as read, and its watched columns. It
also holds the column types that the build plan uses, and the **reader version:** a number that goes up when Publisher
or DuckDB reads types differently.

| Read as                                  | In the contract                                           | Watched                                            |
| ---------------------------------------- | --------------------------------------------------------- | -------------------------------------------------- |
| `conn.table('t')`                        | the table                                                 | the columns that a compiled model holds            |
| `conn.table('t')::T`                     | the same. Malloy checks `T` at the capture                | the same                                           |
| `conn.sql("""…""")`                      | the output columns of the text, with their database types | every output column                                |
| the query of an `#(extract)`             | the tables it reads                                       | the same as for any table                          |
| a data file in the package               | the file as a DuckDB table                                | nothing: a published version's files do not change |
| `conn.virtual('h')` written by an author | nothing: a new publish refuses it ([limits](#13-limits))  |                                                    |

A stored table that a source reads is not an input. The version's binding describes it. Browsing a connection, and SQL
that a client sends straight to a connection, are outside this design.

### Which columns are watched

For each table: every column that **any** compiled model of the capture still holds for it, wherever the table appears.
Nothing walks through the model's expressions to find out what is used. That is simpler, and errs on the side of
watching too much.

- **`accept:` and `except:` take a column out** of one source's table. The column is free only if no other source of the
  version still holds it.
- **A raw SQL expression,** such as `sql_number`, or a `%{}` embed, widens each table it can reach to the whole table as
  captured, with the columns that `accept:` or `except:` took out.
- **A hidden column is watched too,** used or not, while a compiled model holds it.
- **A caller's query** extends a saved model, so it can name nothing that is not watched, with one exception in the
  [limits](#13-limits).

**To free a column,** remove it where the table is first named:

```malloy
// `ssn` is free: no model of the version holds it
source: people is db.table('people') extend { except: ssn }

// `ssn` is watched: `base` still holds it
source: base is db.table('people')
source: slim is base extend { except: ssn }
```

### Which changes break

| Change in the table                                                | Verdict               |
| ------------------------------------------------------------------ | --------------------- |
| a watched column is gone, or has another type                      | broken                |
| the table is gone, or the database no longer shows it to the login | broken                |
| a watched column has a wider type that loses nothing               | bound, with a warning |
| a column was added                                                 | bound                 |
| any change to a column that is not watched                         | bound                 |

Types are compared as the database writes them, so a `DECIMAL(18,2)` that becomes a `DOUBLE` is a break. This holds for
the output of a `.sql()` source too ([#3244](https://github.com/malloydata/publisher/issues/3244)). A type that
Publisher does not know is kept and compared as text. Where the database's catalog does not list a table's columns, only
Malloy's types are compared ([part 13](#13-limits)).

**A new release may write a type's name in another way.** Contracts never change, so the judge maps the names that
earlier reader versions wrote to today's, through one table in the code. The table joins spellings of one type only,
never two types. An unchanged table therefore stays bound over an upgrade.

### When it is written

| Who captures                                                          | If the capture is not whole                                                                                      |
| --------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| a new publish                                                         | the publish is refused with 424 `INPUTS_REFUSED`, naming the input. If the database was only away, send it again |
| a version published before 0.31.0, or a configured package at a start | it loads, by the rules below                                                                                     |
| a package under development                                           | the files that read the missing table are refused, and the others compile. It never writes a contract            |

A whole contract is written in the same transaction as the version, with its **inputs hash,** a hash of every schema the
version's compiles were given. A capture is also the first check: what it reads is written as observations, so the
inputs of a new version are bound at once on the server that captured them.

**A version without a whole contract** is captured at its first load after the server is ready:

- **A file refuses, not the version.** A model file that reads a table which cannot be read now is refused, with the
  reason. The other files compile and answer.
- **An input that no contract holds has no state,** and is not checked.
- **A try never takes anything away.** No schema and no saved model of an earlier try is deleted because a table could
  not be read this time.
- **What starts another try:** a reload, a placement or a bind, `POST …/checks`, and the first query after a wait that
  doubles from one minute to one day. For a database that did not answer, that wait is 5 minutes at most, and the server
  tries by itself for 5 minutes after its start, first after 2 seconds, then after up to 60.

**The start of a server reads no author's database for a published version that has a contract.** One that has none is
captured before the server is ready, as after an upgrade from a release that kept none, so that it answers from the first
request on. The next start reads nothing for it, unless its database did not answer. A start waits for a version no longer than `packageLoad.timeoutMs`, and
for a connection that does not answer only once, for 15 seconds, or for the time of one capture's reads if it opened and
then answered no read of a version. A version that is not done by then is named in
`loadErrors` and tried again once the server is ready. A package under development has no contract and must compile before
the server is ready, so its schemas are read at each start.

### Contracts from 0.30.x

Versions published since 0.25.0 already have a contract file. In 0.31.0:

- **If the file holds every input that the version's compiles ask for,** it counts as the whole contract and is used
  word for word. The version compiles before the server is ready, with no database read, and nothing is captured again.
  For a `.sql()` source the file has only Malloy's types, and those are what is compared until the package is published
  again.
- **If it lacks something,** the inputs it holds are judged as before, and the version is captured once, at its first
  load after ready. Only what the file lacks is read from the database. A table that only an extract's own query reads
  can be missing in this way ([#3241](https://github.com/malloydata/publisher/issues/3241)).

## 5. The states of an input

| State   | When                                                                  | A query that reads the table gets                                       |
| ------- | --------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| Bound   | the last finished check passed. The capture counts as the first check | rows                                                                    |
| Waiting | no finished check counts                                              | a check first; then rows, the explanation, or 503 `INPUT_CHECK_PENDING` |
| Broken  | the last finished check failed                                        | a check first; then rows if the table is repaired, else the explanation |

A query that a stored table answers reads no input, so it never waits, and it goes on answering when an input breaks.

| Event                                                                                                                                      | State after                                                                        |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------- |
| A check finishes, and the watched columns match                                                                                            | bound                                                                              |
| A check finishes, and they do not match, or the table is gone, or no longer shown to the login                                             | broken                                                                             |
| A check does not finish: the database is out of reach or asleep, the credentials have expired, the login may not read the table, a timeout | unchanged                                                                          |
| The connection now points somewhere else: another host, database, account, user, role or dialect                                           | waiting                                                                            |
| Only a secret of the connection was changed                                                                                                | unchanged, where the settings still show where the connection points. Else waiting |
| The connection or the storage destination is removed                                                                                       | broken                                                                             |
| The reader version goes up                                                                                                                 | waiting                                                                            |

**An edit of a connection needs no event of its own.** An observation is stored with the identity of the connection it
was read under, without any secret, and the judge compares that with where the connection points now. So an edit in the
configuration file, made while the server was down, is seen at the first read. For some connections the settings do not
show where they point, such as a MotherDuck token, or a DuckDB or Databricks connection with `setupSQL`. Their inputs
wait for a check after each restart and each edit.

**An edit that moves a storage destination is refused** while a published version reads through it: 409, naming the
versions. A move is a new files path, another store for the files (a new S3 endpoint or a new Azure account), a new
catalog database, a new metadata schema or a new `destinationSchema`. An unset metadata schema counts as `public`. Where
no files path is set, a new host or port of the catalog's server is a move too. A new password, role, SSL setting or key
for the same store is not a move, nor is a new server address where the files path is set. Removing a destination is not
refused. Other entries in the same request are still taken.

## 6. A check

One check runs for a connection at a time, for the whole server, and everybody who needs it shares it. It covers the
tables of that connection that were read since the last check, and the broken ones, in as few statements as the database
allows. Inputs that the running check does not cover all join the one after it, not one check each. A check compares what
it read with the contracts, and compiles nothing. If the connection was edited while the check ran, its result is dropped.

**A table that seems to be missing is read again after 3 seconds.** If it is still missing, the input is broken.
Where the login is refused the table, the check did not finish.

### When one starts

No timer starts a check. A read does, by the age of the input's last finished check:

| Age                      | The read                                                                                                                                                                         |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| up to 15 minutes         | answers                                                                                                                                                                          |
| 15 minutes to an hour    | answers, and a check starts beside it                                                                                                                                            |
| over an hour             | waits up to 5 seconds for a check, if none was tried in the last hour, then answers. If the check did not finish, the answer carries `inputsCheckedAt`, the time of the last one |
| never checked, or broken | waits up to 5 seconds for a check, unless one that covered this input began in the last minute; then gives rows, the explanation or the 503                                      |

The interval of 15 minutes can be set, for the whole server. With an interval of an hour or more, the
second limit is twice the interval. **With 0, age starts no check and no query waits for one.** Builds still check,
`POST …/checks` still works, and the first query after a load or after an edit of the connection starts one check beside
it.

**Where reading a schema needs running compute,** the interval is one hour while nothing but checks uses the connection,
so that checks alone do not keep a warehouse awake. By the databases' documentation this is so for Databricks and
MotherDuck. Not measured.

### Builds

A build checks first, and waits for the result. A broken input stops only the tables that read it, and their last good
copies go on answering. After the build's SELECT has ended, a second check must finish before the new table replaces the
old one. If it cannot finish, the run fails and can be tried again.

**Two limits.** An incremental refresh that writes into its table in place gets only the first check, because one script
reads the input and writes the table. If an input changes during that script, the refresh can finish; the next check finds
the change. And a table that is due in the same run as a stored table it reads, whose build is refused, is not refreshed
either: its last good copy goes on answering. When that other table is not due in the run, the build reads its last good copy.

### What it sends

| Database                        | Statement                                                             | Many tables at once |
| ------------------------------- | --------------------------------------------------------------------- | ------------------- |
| BigQuery                        | a metadata read of the table                                          | no                  |
| Snowflake                       | `SHOW` or `DESCRIBE`                                                  | by schema           |
| Postgres, Redshift, MySQL       | one catalog query                                                     | yes                 |
| Databricks                      | a REST read of the catalog, else `information_schema`                 | by catalog          |
| DuckDB, MotherDuck              | `DESCRIBE`                                                            | no                  |
| DuckLake                        | a query on its catalog database                                       | yes                 |
| the output of a `.sql()` source | a describe that does not run the text, such as a dry run or a prepare | no                  |

This is a plan. Statements, bytes billed, time and whether compute wakes up are measured for each database before the
release, and checks by age are on only where the result is good. For any other database they stay off, whatever interval
is set, until a later release turns them on. Every check statement is logged for its connection.

**Where the catalog does not list a table or a column,** a check reads its schema as Malloy does. On Snowflake that can start
a warehouse, so only these do it:

- a build, or a request to check (`POST …/checks`);
- a query on an input not yet checked;
- a query that waits for an overdue check and itself runs on that connection;
- a query on a refused input, once an hour.

On Snowflake, any other check of such an input, for example one that runs beside a query, does not finish, and the input
keeps its state.

An input whose queries are answered from an extract or a table elsewhere has its hidden columns checked at the next build or
live query. A reading that has only Malloy's types never replaces one that has the database's own.

## 7. The explanation

A broken input answers with one record in two parts:

| Part       | Holds                                                                                                       | Where it is shown                                                          |
| ---------- | ----------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| Caller's   | the fields affected, the expected and found types, when the table's schema last changed, and who can fix it | a query, a report tile, a value search, `compile_model`; over REST and MCP |
| Operator's | also the connection, the table, its columns and database types, and the contract's hash                     | `…/inputs`, `POST …/checks`, the record of a build                         |

The caller's part names only fields that this caller can see. A broken source answers again, with no publish, once a
check finds that its table matches the contract again. Access rules are decided first: a caller they deny gets the
denial and nothing else. A source with an access rule refuses when any input it reads is broken, under every policy
([part 9](#9-behind-a-host)), and the caller's part then names only the source. The contract does not record which
columns a rule reads, so a rule's source can refuse for a column its rule does not use.

## 8. The API

| Request                                                                                | Answer                                                                                  | New in 0.31.0   |
| -------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- | --------------- |
| a query on a broken input                                                              | 409 `SOURCE_REFUSED`, or `MODEL_REFUSED` for a whole file, with the caller's part       | the explanation |
| a query on an input that was never checked, when the check does not finish in time     | 503 `INPUT_CHECK_PENDING` with `Retry-After`                                            | yes             |
| a query on an input whose last check is too old                                        | 200 with `inputsCheckedAt`                                                              | the field       |
| a publish with an input that cannot be read whole                                      | 424 `INPUTS_REFUSED`                                                                    | no              |
| a build on a broken input                                                              | the run fails with `source_refused`; it can be retried only if the check did not finish | no              |
| a placement or a bind that names a wrong contract                                      | 424 `CONTRACT_UNREADABLE`, with `detail.reason`                                         | the reason      |
| the same, when the contract cannot be read now                                         | 503 `CONTRACT_UNAVAILABLE`                                                              | yes             |
| a query, where the policy requires a contract and this server has none for the version | 424 `CONTRACT_REQUIRED`                                                                 | yes             |
| an edit that moves a storage destination in use                                        | 409 `DESTINATION_IN_USE`                                                                | yes             |

A 503 can be sent again. A 409 or a 424 stays until somebody changes something: the table, the package, the settings or
the contract.

One 503 needs a word. If `index.malloy`, a file that `explores` names, or a file one of these imports reads a table that
cannot be read now, nothing says what callers may see. So no file of that version answers: 503 `CONTRACT_UNAVAILABLE`,
until the table can be read. A copy of the version that is already serving goes on.

| Route, under a version | Answers                                                                                                                                                                                                                                                                                                                 |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET …/inputs`         | each input with its state, the time of its last check and last change, and both parts of the explanation                                                                                                                                                                                                                |
| `POST …/checks`        | checks now. It also tries the capture of a version without a contract                                                                                                                                                                                                                                                   |
| `GET …/contract`       | `contractFile`, the exact text, a JSON object `{"schema": <the contract>}`; `contractHash`, the sha256 of exactly those bytes, as 64 lower-case hex digits; `origin`, `captured` or `host`, for who the contract comes from; and `capturedAt`. Without a whole contract: 404, with each input in the way and its reason |

| Setting                       | Meaning                                                                               |
| ----------------------------- | ------------------------------------------------------------------------------------- |
| `inputs.checkIntervalSeconds` | how old a check may be before a read starts another. 900 by default; 0 turns this off |
| `inputs.policy`               | `standalone`, `host` or `require` ([part 9](#9-behind-a-host))                        |

Two shipped settings end. `refuseOnDrift: false` stays for one more release and means "report everything,
except for a source with an access rule". `inputs.recheckSweepSeconds` does nothing in 0.31.0, since no timer starts a
check, and a server that sets it says so in its log.

## 9. Behind a host

A host places one version on several servers, and each of them must judge by the same contract. So the host names it.

1. A server captures the version. Behind a host, its contract is a **candidate:** a break against it is only reported.
2. The host reads the file from `GET …/contract` and stores the bytes as they are.
3. The host names `contractLocation` and `contractHash` on each placement and bind. The hash is of the bytes, never of the
   content, so a file with other spacing or key order has a hash of its own. The server reads the file once, checks its hash and keeps
   it. The same hash again reads nothing.
4. From then on, a break refuses.

A named contract is read before the copy that is serving is unloaded. If that fails, the old copy goes on with its own
contract. Each server checks for itself; after a repair, the host calls `POST …/checks` on the servers that should look
at once.

| `inputs.policy`            | A break                                                                 | A version with no contract |
| -------------------------- | ----------------------------------------------------------------------- | -------------------------- |
| `standalone` (the default) | refuses                                                                 | loads, and is captured     |
| `host`                     | refuses once the host has named the contract; until then it is reported | loads, and is captured     |
| `require`                  | refuses                                                                 | 424 `CONTRACT_REQUIRED`    |

A source with an access rule refuses in every row.

A placement that carries `strict=false`, or names a contract, a manifest or a binding record, is a version that its host
has accepted before. A table that cannot be read does not refuse it.

**Which request gets which contract code.** Each server answers for its own copy of the version.

| Code                                                              | A create, placement, bind or reload that names a `contractLocation` | A plain package read, a build plan read | A query              |
| ----------------------------------------------------------------- | ------------------------------------------------------------------- | --------------------------------------- | -------------------- |
| 424 `CONTRACT_UNREADABLE`                                         | yes                                                                 | never                                   | never                |
| 503 `CONTRACT_UNAVAILABLE`, `detail.reason` `storage_unavailable` | yes, and nothing changes                                            | never                                   | only under `require` |
| 503 `CONTRACT_UNAVAILABLE`, `detail.reason` `table_unreadable`    | no: 200, with the input listed                                      | yes                                     | yes                  |
| 424 `CONTRACT_REQUIRED`                                           | never                                                               | never                                   | only under `require` |

- A plain read never fetches a contract's file, since the server keeps the content. Only a version that 0.30.x stored
  can have a location and no content yet. The start reads that file once. While it cannot be read, a query under
  `require` answers 503.
- `CONTRACT_REQUIRED` refuses only what returns rows. Creates, placements, binds, reloads, package reads, build plan
  reads and builds go on.
- Under `require`, a host's version needs a contract that the host has named. A candidate does not count, since two
  servers can have captured different ones.
- So `CONTRACT_REQUIRED` can differ between servers: one was given the contract and another was not, or only one has
  the policy. Try one other server, once, and name the contract on the one that refused. A host that names the same file
  on every placement and bind, and sets the policy on every server, gets the same answer from each.

**When upgrading,** set the policy with the variable `PUBLISHER_INPUTS_POLICY` while a return to 0.30.x is possible.
0.30.x ignores a variable it does not know, but does not start with an unknown key in its settings file, or an unknown
flag.

## 10. What is stored

The change to `publisher.db` only adds, so 0.30.x can still open it.

| Table                                 | Holds                                                                                                                                                                                                                                           |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `version_contracts`, with new columns | the exact contract file, its hash, whether a host named it, the time of the capture, the inputs hash, and the capture list of a version that has no contract yet                                                                                |
| `input_observations`, new             | for each connection and input: the schema that the last finished check read, or that the table was gone; the connection's identity, without secrets; the reader version; the times of the last finished check, the last try and the last change |

- **An observation keeps the schema, not a hash.** One observation serves several versions, and only the schema can say
  which of their contracts a changed table still satisfies.
- **Nothing is stored for a package's own DuckDB,** nor for a connection whose settings do not show where it points.
- **After a return to 0.30.x and back,** the new columns count only if 0.30.x changed nothing they were made from.
  Otherwise the older contract column is the source again, so an outdated contract never wins.
  For a contract that a host named by its location they never count after such a return, as the file there may be another
  one: the host names it again, or the server reads the file again.

## 11. Where this meets the storage design

| Shared                                                                                                                 | Owner                                                                                |
| ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| the rule on who may build a Malloy runtime                                                                             | the storage design; the two types come from this one                                 |
| the order of a query: access rules, then the permit, then the database                                                 | the permit                                                                           |
| which schemas may be read                                                                                              | the permit; the storage design gives it only facts                                   |
| the inputs hash, which is part of a version file's key                                                                 | made in `service/address/`, written with the contract                                |
| [the capture list](storage-hierarchy.md#the-capture-list): what a capture that was not whole asked for, with no schema | described by the storage design, written by the capture                              |
| a stored table that is lost while its own input is broken                                                              | the permit: the answer is the explanation, not a 503, since a rebuild would not help |

### The order of the work

1. tests, written first: every schema request of every compile is counted; each unwatched column is dropped and every
   route that makes SQL is run; access rules on a saved model are compared with a fresh compile;
2. the reader, `SchemaSource` and the guard;
3. the capture, with its watched columns;
4. the contract in the version's row, and the older files as its source;
5. observations and the judge;
6. the permit, with `Executor`;
7. the checker;
8. the explanation and `…/inputs`;
9. the measurement of each database;
10. checks around builds;
11. what a host needs;
12. a warning at a publish when an input column's type differs from the version before it. Planned for 0.33.0.

Items 3, 5 and 9 can be built side by side after 2, and items 7 and 8 after 5. Item 6 also needs the maker of the storage
design. Hashes are made only in `packages/server/src/service/address/`, by the rules of [hashing](hashing.md).

## 12. What must be proved while building

| Condition                                                                                                                     | If it fails                                        |
| ----------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| Dropping any unwatched column changes nothing on any route that makes SQL, but for the raw SQL limit in [part 13](#13-limits) | the scan must widen that table                     |
| Every schema request of every compile is in the capture                                                                       | that compile moves inside it                       |
| Malloy accepts a column whose type it cannot name, and the type's text reaches no SQL                                         | such a table cannot be part of a whole contract    |
| With Malloy's translator made to throw, every check still gives the same findings                                             | a check compiles somewhere, and must not           |
| Two servers that capture equal tables write the same bytes                                                                    | the host's hash check cannot work until they do    |
| Every type name that an earlier reader version wrote maps to one of today's                                                   | the release that changes the reader does not merge |
| A schema read is cheap on each database, and wakes no compute                                                                 | checks by age are off there                        |

## 13. Limits

- **A change is seen at the next check, not when it happens.** Until then a query can fail with the database's own
  error. After a type change it can also answer other rows. With the default interval this can last an hour in use, and
  longer while the database cannot be checked or when the interval is 0.
- **The tables inside a `.sql()` text are not watched,** because Publisher cannot tell how the text uses them. A column
  that the text uses but does not return, in a `WHERE` or a join say, can change type, and the source can then answer
  other rows with no message ([#3243](https://github.com/malloydata/publisher/issues/3243)). Cast such columns in the
  text. If such a column is dropped, the describe fails and the source is refused.
- **A `.sql()` source read through another Publisher** is checked by Malloy's types only, for nothing describes its text
  there. A change that Malloy reads as the same type is not seen.
- **A raw SQL expression that names a column its own source does not have** works only in a caller's query that joins a
  source that has it. If that source takes the column out with `accept:` or `except:`, the column is not watched. When it
  is dropped, the caller gets the database's own error. When its type changes, the query can answer other rows with no message.
- **A change before the first capture is not seen.** For a version that has no contract yet, the tables as they are at
  its capture become the contract.
- **A table whose columns the catalog does not list** is checked by Malloy's types only. This is so for a login that may
  query a table but not list its columns, and for a file or a BigQuery wildcard read through another Publisher. The
  contract then takes the columns from the schema that Malloy reads, without the database's own types, so a change that
  Malloy's types do not show is not seen, such as another precision of a decimal. A publish is refused only when Malloy
  cannot read the table either.
- **An unused column that a model still holds can break its source,** until a new version removes it with `accept:` or
  `except:`. **That works only if no other source of the package still holds the column.** Then the column is not
  watched, and nothing breaks when the catalog stops listing it. If another source still holds it, for example the base
  source that the `except:` was applied to, it stays watched. When the catalog then stops listing it, every source over
  that table is refused, also the one that removed it. A raw SQL expression (`sql_number()` and the like) keeps every
  column of the tables it can reach watched, also a removed one, and so does an `.sql()` text for the tables of the
  sources embedded in it.
- **The inner shape of a Snowflake `VARIANT`, `ARRAY` or `OBJECT`** is not watched, only the type's name, because Malloy
  learns the shape from sampled rows.
- **The types of a CSV or JSON file** are guessed from its values by DuckDB. An update of DuckDB that guesses otherwise
  is a real break, and needs a new publish.
- **An authored virtual source is refused at a new publish,** until Malloy can declare the missing number types
  ([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216),
  [malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)). Versions that have one still load. Its
  query gets an explanation.
- **The target of an extract** is in no contract. The job that makes a version's saves compiles the extract's query over
  the contract, and the target has the columns that this gives. The texts written for the files that declare an extract
  are not in the contract either, and each load writes them again.
- **Servers share no observations.** One can have seen a break that another has not.

## 14. What was kept simple, and what to measure

| Kept simple                                                      | What it may cost                                                     | What to measure after the release                   |
| ---------------------------------------------------------------- | -------------------------------------------------------------------- | --------------------------------------------------- |
| Every column that a compiled model holds is watched, used or not | a source refuses over a column nobody reads                          | refusals whose changed column was hidden and unread |
| Nothing records which columns an access rule reads               | a source with a rule refuses over a column its rule does not use     | such refusals                                       |
| A contract is whole, or there is none                            | a table that cannot be read now gives no contract                    | versions without a contract, and why                |
| Where the catalog lists no columns, Malloy's types are compared  | a change of precision is not seen there                              | inputs that are compared by Malloy's types          |
| No daily limit on checks                                         | statements on a busy connection                                      | check statements for each connection                |
| One wait of 5 seconds for every database                         | a 503 on a slow catalog                                              | `INPUT_CHECK_PENDING` for each database             |
| A missing table is read twice, 3 seconds apart, and no more      | a table that is replaced slowly shows as broken until the next check | breaks that clear at the next check                 |
| A query that the database rejects starts no check                | the plain database error, until the next check                       | rejected queries just before a break is found       |
| `get_context` does not mark a broken source                      | an agent learns of the break only from its query                     | refused queries after a `get_context` call          |
| Moving a storage destination in use is refused                   | the versions must be archived or published again first               | refused edits                                       |
