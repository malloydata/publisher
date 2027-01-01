<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Compiled models: made once, saved on disk, read into memory

> **Status: design of record for 0.31.0. Not built yet.** The settings, fields and codes that this page
> introduces are in no release until the release notes say so. [Part 13](#13-what-must-be-proved-while-building) lists
> what must be proved while building, and what happens if a proof fails. "Not measured" marks a claim with no
> number behind it yet. Facts about 0.30.0 come from reading its code.

Publisher compiles Malloy model files. A compile can take seconds of CPU, and a server that compiles while it
answers queries answers them slowly. This page describes how 0.31.0 avoids that: it compiles each model once,
before the server reports ready, saves the result on disk, and from then on only reads it back.

The design takes the simplest form that meets the goal. Where a simpler form may cost speed,
[part 16](#16-what-was-kept-simple-and-what-to-measure) says what it may cost and what to measure after the release.

Related pages: [inputs](../inputs.md) (what a version reads, and the contract that records it), [bindings](bindings.md)
(who decides what a source reads), [materialization](../materialization.md), [pre-aggregation](../preaggregation.md),
[package versions](../package-versions.md) and [hashing](hashing.md). [Inputs and contracts](inputs-and-contracts.md) is the
contract design of the same release; [part 15](#15-where-this-meets-the-contract-design) says where the two meet.

## 1. The rule

> Every compiled model is made once, on a worker, and saved on disk. Memory is filled only from saves. Reading a
> save never compiles.
>
> A start makes every save that is missing, then reports ready. After ready, only content that is new to the
> server compiles: `packageLoad.jobsAfterReady` jobs at once at most, two by default, each on a worker.

A "compiled model" is what Malloy makes of one text. For example, `orders.malloy` gives one. The same file rewritten
to read a stored table gives another.

**There are three exceptions, each counted in a metric:**

1. **A published version that a start could not finish** compiles after ready. A version that has no contract is captured
   before ready, and this is the one case in which a start reads an author's database for a published version. The start
   waits a limited time: `packageLoad.timeoutMs` for each version, and 15 seconds, once, for each connection to answer. One
   that opens and then answers no read while a version is captured counts as away for the rest of that start; while it
   answers others, a slow read keeps only its own version waiting. A
   version that is not done by then is captured after ready, and so is one whose contract file from 0.30.x lacks an input
   that the compile asks for. The outcome is kept, so a later start captures again only what a database did not answer.
   While one of its tables cannot be read, a version still has no contract, but it compiles
   again only if a schema it reads has changed ([the capture list](#the-capture-list)).
2. **A save that is missing or damaged** is made again when a query needs it. Saves may be deleted at any time, so this
   cannot be ruled out.
3. **A build run, and a request for a build plan,** compile the generated models of the stored tables on the worker, each
   time ([part 8](#the-build-plan)), and so does a simulated build. In 0.31.0 they compiled on the main thread.

There is no other. Nothing is retried by a compile after ready, no kind of package has a path of its own, and no setting
turns saving off.

## 2. Terms

| Term         | Meaning                                                                                                | Example                                              |
| ------------ | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------- |
| Version      | an immutable, numbered copy of a package                                                               | `sales` 1.4.0                                        |
| Contract     | the recorded schemas of the tables a version reads. A compile reads only this, never the live database | `orders(id bigint, amt decimal)`                     |
| Capture      | reading those schemas from the database, to make the contract                                          | at a publish                                         |
| Save         | one file on disk: one compiled model, with the facts worked out from it                                | the save of `orders.malloy`                          |
| Key          | the name of a save: a hash of everything its compile read                                              | changes when the text, an import or a schema changes |
| Version file | one small file for a version: the list of its saves and what its listings show, or why it failed       | lists 13 saves                                       |
| Stored table | a table Publisher built from a source, read in place of the slow original                              | `daily`, built from `events` each night              |
| Manifest     | the file that lists the stored tables a build made                                                     |                                                      |
| Bind         | giving a version the stored tables it may read                                                         | after a build                                        |
| Binding      | which stored tables a version may read now                                                             | `daily`, in table `daily__b7`                        |
| Form         | a model file compiled over text that reads stored tables                                               | `orders.malloy`, with `daily` read from its table    |
| Answer live  | read the original tables, not a stored one                                                             |                                                      |
| Record       | what memory always holds for a version: keys, names, its binding. Never a model                        |                                                      |
| Entry        | one save, decoded, in memory                                                                           |                                                      |
| Gate         | the compiled condition of an access rule                                                               | from `#(authorize)`                                  |
| Permit       | the check, before a query reaches the database, that its inputs still match their contract             |                                                      |

## 3. The key, and what a save holds

### One key rule

Every compiled model has a key, made by one function over:

- the path and the hash of the text;
- the keys of the files it imports. A missing import counts as its path with the word "missing", so the key changes when
  the file appears;
- each **input**, with all that a compile reads of it. An input is a table of the contract (its fixed name, dialect and
  schema) or a stored table of the binding (its source, address, connection and columns, but never its real name, its age
  or its freshness). The tables are those that the file's own text names. An author's SQL counts for every file of the
  version, also for files that do not read it, because which SQL a file reads is known only while it compiles;
- the dialect of each connection that the file or one that it imports names, the hashes of the style files, and whether the package limits what can be queried;
- the **compiler output digest**: a digest over one checked-in file. The file names the versions of Malloy, DuckDB, the chart
  tag checker and what Malloy pulls in, the hashes of Publisher's patch files, a digest of a few fixed compiled models, and
  Publisher's own list of changes that none of these show.

The environment, the package, the version number, credentials, real table names and times are not in the key. So equal
files have one save, also across versions and packages, and neither an edit of a connection nor a refresh of a stored
table compiles anything.

**A file's key is made when its save is made,** from the package's files, the contract and the compiler. The version file
records it, with what a later job needs to make the same key and cannot find in the contract: the SQL texts that could
not be read, and what was worked out for the package's extracts, which is the texts that its files compile as and the
columns of each target. So a later job opens no connection to work an extract out. A run opens the databases that it
writes extracts into before it builds, and fails, to be tried again, while one does not open. A job that saves something
under a recorded key, or beside it, makes the key again and compares:

- a job that writes over a version's stored tables and makes another key saves nothing;
- a lost save that is made again under another key is not put under the old one. The version is made again as one that
  has no version file, its row takes the new inputs hash, and it is loaded under its new key.

An edit of a connection changes no recorded key.

**The version file also says which extracts match their live queries.** The job that makes the saves compiles both sides,
after the saves and over the same inputs, so nothing that it reads for that is in a key. A load reads the verdict, and
compares an extract itself only where the file has none: an earlier release wrote it, or the two could not be compiled.

**A text that Publisher writes from a file** has the same kind of key: a form, or the small model that reads a rollup, a
stored view or a stored query. Its key covers the kind of text, the key of the file's own model, and each stored table it
reads. It is made without writing the text, so a start or a bind works out these keys without reading a model.

**A notebook's cells and a report's tiles are in their file's one save.** They have no key of their own. The key of a
notebook covers what each of its cells imports and names.

**If one stored table makes a form fail to compile,** the maker leaves that source out and compiles again, in the same job.
The save says which tables the form reads, which it left out, and why. One bad table never costs the file its form.

### What a save holds

A save holds the compiled model and what follows from it alone: display and search data, facts about the author's SQL,
chart tag findings, report facts, extract definitions, the SQL of each probe, and the compiled condition of each gate. It
is written only after every check of the file has passed, the trial compiles of access rules included. None of them runs
again when the save is read.

**A failure of the text is a save too.** Its body is the error, so a broken file is not compiled again until its key changes.
A file with inputs that could not be read has no save: it is refused, and the version file names those inputs but gives no
reason, since a stored reason could be out of date. The answer to a caller takes the reason from the last try to read them.
The file's key changes once they can be read.

**A save holds facts, never a verdict that depends on something outside its key.** Which tables an author's SQL reads is a
fact, and is saved. Whether a stored table is fresh enough to answer is a verdict, and is not. A failure that depends on a
server setting is not saved either. That is what makes a save safe to share between packages and environments, and the
same holds for the version file. Access decisions, which tables may answer, and anything that belongs to one version are
never in a save.

### Facts for the permit

Which schemas may be read is decided by the permit, which belongs to the contract design. This design gives it only facts, in
the version file: for each model file, what the author's SQL reads and which sources hold that SQL. The SQL is parsed once,
when the version file is written.

### The version's own key

A version file is found by a hash of the version's content, its **inputs hash** and the compiler output digest. The inputs hash
covers every schema the version's compiles were given: its contract, and the columns that each extract it reads will write,
which follow from the contract. It covers too where the contract says a table is read, and its connection's dialect, that no model
file reads, as for the query of an extract: the version file says both. It is kept in the store beside the contract, so a start finds the version file without reading a model file.

**A start must know which names a caller may reach, and it reads no save.** So the version file also holds, for each model
file, the names that it exports and where each is declared; for a report, its layout; and the package's warnings, but only
those that follow from its files and inputs alone.

### The capture list

A version without a contract has no inputs hash. Without help it would compile again after each restart. So each capture
that ends without a contract writes down what the compile **asked for**, answered or not: for a table, its connection and
path; for an author's SQL, its connection, name and exact text.

Beside the list the capture keeps **the part**: the contract of what it did read, with the files that it is whole for, the
inputs hash of its version file, and what is missing. The part is not a contract of the version, and no answer shows it as
one. A start serves the version from it, before the server is ready: the files that the part is whole for answer from
their saves and stored tables, the others are refused, and no database is asked. After an upgrade the files compile over
the part. A part is replaced by one that answers for at least the same files, so a warehouse that is away takes nothing
away.

After such a start the version is captured again at its first query or its next reload, or at once where a connection that
it lacked is configured now. A version that has no part is captured by the start itself, before the server is ready, or
once it is ready when that took too long. A capture reads each input
again, except one that the version's 0.30.x contract file holds. The inputs hash is worked out from each entry and its
schema, or from the fixed words "no schema". If a version file has that key, it is used and nothing compiles.

- **An entry that got no schema by the deadline counts as "no schema",** whatever the reason: the table is gone, a right
  was refused, or the database timed out. The reason goes into the answer and `/status`, not into the key.
- The files that read such an entry are refused, and the others answer. The refusal is not final: the read is tried again,
  and the key changes by itself once the schema can be read.
- A try that ends with "no schema" never replaces a schema or a save from an earlier try.

So a database that is away for a night costs retries, and at most one compile of the files that can answer. When an
author's SQL gets its schema, all files of the version compile again.

## 4. The components

| Component   | Its one job                                                                                                                                                 | Where                                    |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| **Keys**    | make the keys of [appendix A](#appendix-a-the-keys)                                                                                                         | `service/address/`                       |
| **Store**   | put, get, list and delete files by key                                                                                                                      | disk, `<store.directory>/.compiled/`     |
| **Maker**   | compile texts over given inputs, check them, and give back saves. It skips a text whose save exists, and gives Malloy the saved models of unchanged imports | the load worker                          |
| **Cache**   | hold entries by key, under a limit in bytes. On a miss, have the save decoded; if there is no save, ask the maker                                           | main thread                              |
| **Records** | one for each version, always                                                                                                                                | main thread, from rows and version files |
| **Start**   | make what is missing, bind, report ready                                                                                                                    |                                          |

**There is one kind of worker, the load worker.** It compiles: as many jobs at once as `packageLoad.workers` says before
ready, and after it the smaller of that and `packageLoad.jobsAfterReady`. The first is one by default and the second two, and there is no formula. The publishes that a start makes from the
config file honour the setting for their compiles too. In 0.30.0 they go one after another.

**A save is read on the main thread, in steps,** and other requests get their turn after each step. Reads never use the load
worker, so a first query never waits behind a compile. A second worker that only reads saves was measured and left out. Two
runs on Linux of a test program, on a large generated package:

|                                         | A compile on 0.30.0 | A read by a second worker | A read on the main thread, in steps |
| --------------------------------------- | ------------------- | ------------------------- | ----------------------------------- |
| Longest time the main thread is held    | 169 / 170 ms        | 128 / 141 ms              | 126 / 125 ms                        |
| Work of the main thread                 | 0.60 / 0.61 s       | 0.32 / 0.32 s             | 0.56 / 0.57 s                       |
| CPU of the process, against the compile | 100%                | 15 / 16%                  | 6 / 7%                              |
| Memory the load added                   | 569 / 562 MiB       | 385 / 386 MiB             | 144 / 142 MiB                       |

Read in one go instead of in steps, a save would hold the main thread for about 450 ms. The cache built for this release has
more steps than the test program: on Linux, its longest turn is 55 ms of CPU for a large package. **Two limits remain.** The
JSON text of one file is still parsed in one go, so a much larger file holds the main thread longer. And two things are not
measured: how other requests fare between the steps, and two loads at once.

**Missing inputs are read in one loop.** The maker answers what the inputs lack, the caller reads it, and the maker runs
again, with at most 20 rounds of reading. A parse tells the tables, and the SQL texts that are written out in
full, so a file that reads only those compiles once. A file with a source or a query inside an SQL text (`%{ }`) compiles
first. It and its imports compile again in each round that finds a new SQL text.

**Memory is filled from the store only.** The maker writes a save, and the cache reads it. If a save cannot be written, its
model is not served: the version reports `loaded: false` with the reason.

**A guard keeps it so.** A lint rule allows two places to build a Malloy runtime: the maker, and the query compiler, which
compiles a caller's own query text over saved models and can read no database. In 0.31.0 the rule also names two that serve
nothing: the compile of a build's plan on the main thread, which only specs use from 0.32.0, and the job that loads a whole
package, which 0.31.1 is to delete ([part 11](#11-how-it-is-built)). A test makes Malloy's translator throw for any text but
a caller's query, then starts, lists, queries and binds the test packages, all but one that does not compile. It lets
through only what its preload `no_translation.ts` names. As the server starts, that is one made-up query that warms the translator, and the texts of notebooks and reports,
which are parsed and not compiled. While it serves, it is queries over a saved model and never a model file: whether a
row-level gate's condition compiles, whether a notebook's cell may run, and the values of an indexed field.

## 5. What is stored where

| Item                           | Where                                        | Written                                          | If lost                                                                     |
| ------------------------------ | -------------------------------------------- | ------------------------------------------------ | --------------------------------------------------------------------------- |
| Save                           | `.compiled/<key>`                            | by the maker, after the file's checks            | made again                                                                  |
| Version file                   | `.compiled/versions/<version key>`           | on the main thread, after the version's saves    | made again                                                                  |
| Version row, with its contract | `publisher.db`                               | by a publish, last                               | there is no version                                                         |
| Binding row                    | `publisher.db`, new table `version_bindings` | by a bind, after its saves and before the switch | the start binds from the manifest; if that cannot be read, nothing is bound |

The first two can be deleted at any time. The rows are the truth.

**The binding row** holds the environment, package and version; the manifest's location, without a signature, and its digest;
and the binding, with the keys of the forms made for it and the identity of the connections each table was built on. It also
holds the version's content hash, so that a row left for other content is ignored. **A row is used only if no older release
has opened `publisher.db` since,** with two rare exceptions (part 14). That release may have bound other tables from a
manifest at the same location, and it does not know this row. So after a stay on an older release, a version whose stored
tables come from a manifest has none bound until that manifest can be read. Until then its sources answer live or refuse.
The tables that a manifest names also count only if the row's manifest location is the version's own. The part that says
where the version's extract builds are does not need that, since it is true under any manifest. The change to `publisher.db`
only adds, so that 0.30.x can still open it.

**A record holds no model.** An entry holds one save, Malloy's query model built from it at first use, and a bounded set of
copies: those that apply gates, and those cut to what a package shows. Nothing of one version is in an entry. What belongs
to a version and must outlive an entry is on its record. A bind replaces the record's binding as one immutable value, so
nothing has to be told to forget. The size of a record is not measured.

**`servedRevision`** tells a client which load answers. In 0.30.0 it is a random identifier made at each load. From 0.31.0
it is worked out from the version's key and the bound tables. It changes when the content or the bound tables change, and
stays the same over a restart, a read from disk and a reload that changes nothing. Compare it only for equality. A version
that was never captured sends none.

## 6. The start

1. **Read the rows:** versions, contracts, bindings.
2. **Look for each version's file.** If it is there, and each save it lists is there with the size that the save's own first
   line states, the version is done. No more of a save is read.
3. **Make what is missing,** each distinct text once. A version with no whole contract compiles here too, if its 0.30.x
   contract file holds all it asks for. A version whose compile fails because of its text gets a version file that holds the
   failure. If a save fails for a reason that is neither the text nor an input, the version gets no version file, and is
   tried again at the next start. A job that runs out of time (`packageLoad.jobTimeoutMs`) fails. It is never finished on the
   main thread, and a result cut short is never saved.
4. **Bind.** Read each manifest, all within 30 seconds. Work out the keys of the forms and small models, and make those that
   have no save. If a manifest's location does not answer, use the binding row; with no row, bind nothing. A location that
   answers but holds no manifest binds nothing, and the row is not used: the log says that the host has to put it right. In
   each of these cases the manifest is read again soon, then less often, down to every minute. A version with no manifest
   takes its tables from this server's own run records.
5. **Remove** the files in `.compiled/` that no version file, binding row or record lists. This never runs beside a maker job.
   It waits until the server has tried to capture every version that lacks a contract, so that such a version keeps its saves.
6. **Warm the process up.** Translate one tiny query over a made-up table, on the thread that answers queries. This loads
   Malloy's grammar once, reads no database, and happens also when the server holds no version. If it fails, the server logs
   that and goes on. Then report ready.

Until ready, calls answer 503 `SERVER_STARTING`. Health, status and metrics answer.

**On a full disk,** unlisted files are removed first, even while a version waits for its capture. If that is not enough, the
server stops compiling, reports ready, and says so in `/status`. Versions whose saves are there answer. The others report
`loaded: false` with the reason, until a restart with free space or a reload.

**On an empty disk** the start is long, and never gives up.

**How long it takes.** With saves, a start reads rows and small files only (not measured). With none, a small, medium or
large version takes 0.6, 2.3 or 10.3 seconds of one core (measured on Linux, on generated packages). So 100 medium versions
take about four minutes on one core (an estimate). That is paid at the first start on 0.31.0, after an update of Malloy or
DuckDB, and on an empty disk.

## 7. A query

1. **Find the version's record.** It is always there.
2. **Take its binding as it is now.** The query keeps it to its end.
3. **Get the entry** of the model file, from memory or from disk. The entries of the files it imports are read too when a
   check of the query may ask for them: the model holds an access rule, a `#(filter)` or a source with a `where:`, or
   reads a stored table. The save says so, and one that does not say it reads them all.
4. **If there is a form for this file,** compile the query's text against it. That shows every source the query reaches. The
   form answers only if each of them passes. A source read from a stored table needs that table bound, fresh and present, on
   a connection that still points where the table was built. A source that the form reads live must be one that may answer
   live. The form's gates must equal those of the file's own model. A stored table that was never built is not in the
   version's form: its source is read live there, and the sources beside it read their own tables.
5. **Otherwise the file's own model answers, for the whole query.** The same check runs over every source the query reaches.
   An extract has no part in this choice: both models read it from its own copy, and its binding refuses the query when
   that copy cannot be read. If a source may not answer live, the query is refused:
   - its table is lost or has expired: 503 `STORED_TABLE_UNAVAILABLE`, which names the table and says that a rebuild repairs
     it;
   - the maker left it out of the form because it did not compile: a final refusal with the reason, since a retry cannot
     help.

   A table that a bind dropped on purpose, and a source whose own freshness rule refuses, keep the answers of 0.30.0.

6. **Apply the access rules, then the permit, then ask the database.**

Rollups, stored views and stored queries are tried before step 4, each from its own small model, under the same check. One
that does not reproduce the query exactly is passed over.

**A denied caller gets the denial and nothing else.** A reason to refuse that steps 4 and 5 find is held until the access
rules have let the caller through and the permit has judged. So a denied caller learns neither the name of a lost table nor
what is wrong with an input. Where a stored table is lost and its own input is broken, the caller gets the permit's 409 with
its explanation, not the 503, because a rebuild would not repair it.

### Does the connection still point there?

The binding holds, for each stored table, the identity of the connections it was built on: host, database, project and the
like, with no credential. It is the same value that the table's address hashes
([what moves an address](../materialization.md#what-moves-an-address)). A bind takes a table from the manifest only if the
address worked out from the present settings is the one in the manifest. Each query compares the identity again with the
present settings. If they differ, the table counts as lost, and step 5 applies. This holds for the connections that an
extract reads, too. The storage destination that holds the extract is compared on other fields: those that decide
[what counts as moving one](inputs-and-contracts.md#5-the-states-of-an-input). A bind never rewrites those fields for a build
that it already holds. So after a move the table stays lost until a rebuild, also when the same manifest is bound again.
The comparison uses the settings that the attached session was opened with. Each build also writes a digest of its files
path and store into its commit, so a build made before a move and first bound after it is not read at the new place. A
build of 0.30.x has no such digest: one that is first bound after a move is looked for at the new place, as today, until a
full build. An incremental build never extends a table that is known to be at another place; it becomes a full build.

**What this does not see.** Some settings do not say which place a connection reads. An edit of one goes unnoticed: a change
to `setupSQL`, a MotherDuck token of another account, or the others that [connections](../connections.md) lists. This is as in
0.30.0, and so is the remedy: run a full build after such an edit. A digest of all settings would notice it, but it would
store a hash made from a secret, and each routine change of a token would take every table out of use.

### What a first query pays

The first query on a file pays one read for each file it needs. For a whole version, the reads took about 0.25, 0.5 and 1.9
seconds of CPU (small, medium, large; measured on Linux). In the same test program,
with the read described in part 4, it is about 0.06, 0.17 and 0.75 seconds.

### The cache

Each use stamps an entry. Over the limit (`packageLoad.modelCacheMaxBytes`), the entry used longest ago leaves first. One
that a running query holds never leaves, so queries that run at once can take the cache over its limit. An entry that left is
read from disk at its next use: nothing compiles, and the answers are the same. Measured with this release's cache on a Linux
machine with four cores, a use that reads every file of a version from disk takes about 15, 87 and 424 ms (small, medium,
large). In a test with six large versions used in turn, the cache held 377 MiB at a limit of 377 MiB. The limit is for the
cache, not for the whole process, which peaked at 1.4 GiB there. If many reads come from disk under a steady load, raise the
limit. Unset, it is a quarter of the server's memory, at most 1 GiB.

Equal files are one entry, for all versions that use them. Each entry holds its own copy of what it imports.

## 8. A publish, a bind, idle connections

**A publish** captures the contract, makes the saves and the version file, and writes the row last. Nothing goes into memory:
the first query reads the saves from disk.

**A bind** works out the key of each text that reads a stored table. For a key that has a save, nothing is done, so a refresh
that gives the same tables new names compiles nothing. The maker makes the rest. Then, in this order: the saves, the binding
row, the record's binding in one step, the digest in `/status`. A query that began earlier keeps the old binding. If a form
does not compile, the bind still lands, and its sources answer live or refuse.

**An expiry, a drop or a missing table** compiles nothing. Step 5 of a query handles all three.

### Rollups

A [rollup](../preaggregation.md) is a small stored table that answers the queries it can reproduce. **Each rollup gets one
small model for each model file that reaches it,** made at the bind, before the version answers with that binding. It holds:

- every named view that compiles over the rollup;
- every measure that can be computed from the stored parts. For example, `aov is revenue / order_count` where both parts are
  stored;
- the source under each name that the file gives it. With `source: b is a` and nothing added, a query on `b` reads the rollup
  of `a`. If `b` adds a field, a `where:`, a time zone, arguments or an access rule, it is an extension. A file that imports
  `b` and not `a` answers live, as in 0.30.0.

A query that defines its own measure over stored parts can read the rollup too. A query that needs something else, such as a
rollup read **through a join or from an extension, answers live.** Nothing is compiled for it.

The model is made for each file because a query is compiled against the names of the file it is asked of. A report that
imports the model is the usual case. The price is one more save for each importing file and rollup, and usually one more
compile. One view that does not compile fails a whole model, so the views that fit are found by trial at the bind, at most one
compile for each view.

**An alternative, recorded and not built:** make a model for a combination when a query first needs it, on the worker, and
save it. It would add one kind of compile after ready. It is worth building only if many real queries lose their rollup. Two
new fields let an operator count them. They are on each rollup in the `considered` list of a query's path, and in the
[access record](../access-record.md):

- **`queryKind`:** `through_join`, `extension`, `query_measure` (the query itself defines a measure), `named_views` or
  `no_view`. The first that fits, in this order.
- **`viewCount`:** how many named views the query reads, nested ones included.

They hold no name and no text of the query, and change no answer. They miss refused queries, which have no path, and rollups
that were not tried because another table answered.

### The build plan

**From 0.32.0 nothing is compiled on the main thread for a build plan:** not for a build run, a simulated build or a load.
In 0.31.0 the first two compiled the whole package there.

A build plan comes from the version file and the settings of that moment, as a bind's does. So a build run and a load have
one plan by construction, and neither a run nor a request for the plan compiles anything on the main thread.

- **The load worker makes only what the file lacks:** the generated models of the stored tables, sent back as data, and the
  run's key checks. These models are not saved, so each run and each request for a plan compiles them again. No start, bind
  or query pays this. Their cost is measured while building. The worker does this behind starts, publishes and loads.
- **The main thread makes each build's SQL** from those models and the tables that the run has built. Each model crosses as
  bytes of its own, and the main thread reads one at a time: 80 models of 81 MB in all took it 116 ms at once as objects.
- **The two must be of one build.** The worker says of each table what its address is made of: its text and the types that it
  reads. A run compares that with the version file and fails where one differs, or one build's address would name another's
  rows.
- **A package without a version** is captured again as its run starts, and the run builds that. What is served stays as it
  was. So an edited file is built, or refused with the load's own text, before the package is loaded again. The columns
  and types that the last load read are not read again: a changed one moves an address at the next reload. A file that
  reads a table that is not there fails the run, by the names of both.
- **A published version whose contract is not whole:** the run first reads what the contract lacks, and that alone, as a
  load does. What it reads is logged and not kept. A file that reads a table that is still not there fails the run, by the
  names of both, as in 0.31.0. With a whole contract the run succeeds, and lists the sources that read a missing table as
  refused. Where the origin of an extract does not answer, the extract's readers are planned over the columns of its copy,
  and the extract alone is refused, if its copy exists; otherwise the run fails.
- **A file that does not compile.** Where the run's own reads show it, as when a column is gone, the run fails with the
  compiler's text. Where the version was loaded without the file, as after a Malloy that no longer takes it, the run builds
  the other files' tables and succeeds, as in 0.31.0. The run's record does not name the tables left out: its log names the
  file, and the load, `/status` and the build plan's `omittedFiles` report it.
- **A run uses the types in the file.** If a table has changed since, the checks at the start of a build and before the new
  table replaces the old one stop the run. It does not make another plan.
- **If the worker cannot make its part,** the run fails and says so. It can be tried again when the cause is a timeout or a
  worker that died. The last good tables stay. There is no second path on the main thread.
- **A simulated build** is planned from the files that the package answers from, not captured again. If the worker cannot
  make its part, the log says why, and the package answers live.
- **When the worker fails a load again of a package,** what was loaded before answers on, with its plan, and `loadErrors`
  has an entry with `stale: true`. Where a loaded version's file says that its tables could not be planned, the package
  has the warning `build-plan-unavailable`: `refuse` sources answer 409, and the others answer live.

**Serving reads no plan.** 0.30.0 keeps one for each loaded version, and compiles it again after an edit of a connection
it uses. In 0.31.0, the maker makes the plan once, together with a version's saves, and writes the facts that serving
needs into the version file: for each stored table, what its address is made from, its columns, its declared freshness,
what it depends on, and why it may not be built where the content alone decides that; and for each `#(index)` field, the
stored tables that its values are read from. Nothing in these facts depends on a connection's settings. A bind works out
each address from the facts and the settings of that moment. So an edit of a connection compiles nothing: [part
7](#7-a-query) takes tables that moved out of use, and the next bind finds the new ones.

### Idle connections

Versions no longer leave memory, so connections need a rule of their own. A package's DuckDB instance opens when a query
first needs it and closes after a fixed idle time. It never closes during a query or a build, or while a bound table exists
only in that instance.

## 9. Packages under development

A watched or unversioned package uses the same path.

- **An edit** compiles the changed file and the files that import it, on the worker, over the saves of the rest. A table that
  is new in the edit has its schema read first; that is the only database read. The package then switches to the new saves in
  one step. An edit that adds or changes an author's SQL compiles the whole package, and no edit costs more than that. Not
  measured on a watched package.
- **An edit that does not compile** leaves the package answering from its last good state, and `/status` reports it as stale.
- **An edit deletes nothing.** A watched package keeps the saves of each edit until a restart removes them.
- **A restart** reads the package's schemas and compiles it once, before ready, because its capture is kept in memory only.

## 10. The API

| Name                                | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loaded`, `serving`                 | this server takes queries for the version. False, with `load_failed`, `bind_failed` or `archived`, when it does not. `load_failed` has two cases, and `notLoadedMessage` says which: after a failed load (one that ran out of time and a full disk included), until a restart, a reload, or an edit that removes the reason; and while `index.malloy` reads a table that cannot be read and the version has no whole contract yet, until a later try reads it. A version that has a whole contract stays `loaded` when a table cannot be read; the queries that read it are refused |
| `saved`                             | the version file is there, so the version answers without compiling                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `startup` in `/status`              | how far the start is                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| 503 `SERVER_STARTING`               | the server is not ready                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| 503 `PACKAGE_MANIFEST_UNAVAILABLE`  | the version's manifest cannot be read                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| 503 `STORED_TABLE_UNAVAILABLE`      | a stored table is lost or has expired, and its source may not answer live. Try again after the rebuild                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `store.directory`                   | where the store is                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `packageLoad.modelCacheMaxBytes`    | the cache's limit                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `packageLoad.rebuildCompiledModels` | makes every save again at the next start: the remedy if a save is ever wrong                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `servedRevision`                    | the same field, with a steadier value ([part 5](#5-what-is-stored-where))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `queryKind`, `viewCount`            | what kind of query met a rollup ([part 8](#rollups))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

No answer depends on what is in memory. `not_requested` and `memory_unloaded` stay in the schema and are no longer sent. The
digest of the bound manifest changes only after the binding row is written.

## 11. How it is built

**It is built new,** not grown out of the 0.30.0 load path. What is kept from that path is named, with the reason.

**0.31.0 ends with more code than 0.30.0.** The job that loads a whole package stays, about 5,500 code lines. It serves no
model. `compile_model` at `file` and `package` scope and `--check` still use it for their checks. They move to the maker in
0.31.1, which then deletes the job. That a release holds no more code than 0.30.0 is a condition of 0.31.1.

**Hashes have one place.** Every key is made in `packages/server/src/service/address/` from the primitives of
[hashing](hashing.md). A new kind of key is added there, with its tag, its parts, a line on that page, and a test that changes
each part. The store, the maker and the cache call no hash function themselves, and `hash_ratchet.spec.ts` holds that.

**The order:**

1. the change to `publisher.db`, and the load test run on 0.30.0 for comparison;
2. the keys, the store and the file format;
3. one fixed folder path for all compiles;
4. the maker, with the guard, and the facts of stored tables;
5. the cache, the records and steps 1 to 3 of a query;
6. stored tables: forms, rollups, the binding row, the new code;
7. the switch of start, publish, bind, query and watch mode to the new path, together with the removal of what then has no caller;
8. the load test on the result, and the cache's default.

No release serves models by two paths.

**Not in 0.31.0:** a build run that compiles nothing on the main thread ([part 8](#the-build-plan)), sharing the common
parts of two saves, a saved build plan, a formula for the number of workers, a second form for a file, and saved models for combinations of rollups.

## 12. The tests

1. **The goal.** A load test measures the highest 10 seconds of CPU after ready against the steady average, on 0.30.0 and on
   the result.
2. **Decisions.** For every test package, each access decision, answer and listing from saves equals that of a fresh compile.
3. **Sharing.** Two versions, and two packages, use one entry with other bindings, connections and given values; then one is
   deleted. Same comparison.
4. **The guard** of [part 4](#4-the-components).
5. **The compiler output digest** ([appendix C](#appendix-c-the-compiler-output-digest)).
6. **The API.** `/status` and every version route answer the same with the cache full and empty.
7. **A crash** between any two steps of a publish or a bind leaves the old state or the new one.

## 13. What must be proved while building

| Condition                                                                                                                                                                                                                | If it fails                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------- |
| A file compiled over saved imports gives the same model as a full compile, with the same access decisions and answers                                                                                                    | a file is compiled together with its imports: same saves, more CPU at a publish |
| A save reads back with the same values and the same shared objects                                                                                                                                                       | the format must learn the value: a model that cannot be saved cannot be served  |
| Two versions and two packages can use one entry, and nothing of one version hangs on it                                                                                                                                  | the value moves to the record                                                   |
| One model for each rollup and file, with all its views and computed measures, gives the same verdicts and answers as a model made for one query. Shown so far only for Malloy's SQL with several views, in a small trial | one model for each view                                                         |
| A report file that imports the model reads the rollup, both on its source and on a renamed one                                                                                                                           | if only the renamed source fails, queries on it answer live                     |
| The predicted schema of an extract follows from the content, the other inputs and the compiler output digest                                                                                                             | its hash goes into the capture list                                             |
| For every test package, the address worked out from the facts equals the one in the build plan                                                                                                                           | the bind works out the part that differs                                        |
| No path is left that serves a model without a save                                                                                                                                                                       | the switch does not merge                                                       |

## 14. Limits

- **The first start is slow** after an upgrade to 0.31.0, an update of Malloy or DuckDB, or the loss of the disk. Keep the
  store's disk over restarts.
- **A query reads its stored tables all together or not at all.** When one table of a query expires, its other stored tables
  are read live for that query too. If one of them may not answer live, the query is refused until the rebuild. An extract
  beside them is still read from its own copy. In 0.30.0 only the expired table was left out.
- **A rollup read through a join or from an extension** answers live.
- **Two `.sql()` texts that cannot be told apart** keep every source of their file from its stored table. The columns of a
  text with a query on a stored source inside it, `%{ x -> { … } }`, are those of the text that the author wrote. Two texts
  with the same words around such queries, whose queries give a column of the same name but of another type, leave open
  which text it was. The file then answers live, or refuses for good what says `refuse`. The path and one line in the log
  give the reason. To revisit: keep each text's own identity through the compile.
- **A source gets no stored table where no database gives the type of a column that it reads.** The table's address could
  not tell when that type changes, so an old table would go on answering
  ([#3267](https://github.com/malloydata/publisher/issues/3267)). The source answers live, or 409 `load-table-unbuilt`
  where it says `freshness.fallback=refuse`. An extract that reads such a table, directly or through a stored source, is
  refused with the reason, because an extract never answers live. Examples are a file or a BigQuery wildcard read through
  another Publisher, and a table name that matches several schemas. A BigQuery wildcard on a direct connection is not one
  of them: BigQuery describes it, so its stored table gets an address that holds the types. A version published on 0.30.x
  keeps its stored tables and extracts after the upgrade, with the fault of that issue, until it is published again. A
  login that may query a table but not list its columns gets no stored table either, as in 0.30.0: grant it that right.
- **An edit of `setupSQL` or a new MotherDuck token** does not unbind a stored table. If it changes the data that the
  connection reads, run a full build.
- **A version that failed for a passing reason,** such as a full disk or a job that ran out of time, stays down until a
  restart or a reload.
- **A version last bound by 0.30.x, or by 0.31.0 before a stay on an older release,** has no binding row that counts, so its
  first start on 0.31.0 needs the manifest. If the link to it has expired, bind the version once more.
- **A stay on an older release goes unnoticed in two rare cases:** that release could not clean up its store when it opened,
  which it only logs; or, on Postgres, it lost its lock, 0.31.0 opened the store and stopped, and it took the lock back
  without a new open. A binding row then counts if the content and the manifest's location are the same.
- **A caller's own query text** is still compiled for each query. Only model files, and texts that Publisher writes from them,
  are saved.

## 15. Where this meets the contract design

The [contract design](inputs-and-contracts.md) owns where a compile's schemas come from, the capture, the retry of a table
that cannot be read, and the permit with its place in a query. This design owns saves, records, bindings and what answers a
query. They share three things: the capture list, the
inputs hash beside the contract, and the facts about the author's SQL in the version file.

## 16. What was kept simple, and what to measure

| Kept simple                                                                                                                                   | What it may cost                                                            | What to measure after the release                                                                      |
| --------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| A query that loses one stored table goes live as a whole                                                                                      | slower queries, or refusals, until a rebuild                                | whole-query live answers and 503s                                                                      |
| Rollups through a join or an extension answer live; one model for each importing file                                                         | slower queries; more compiles at a bind                                     | the share of each `queryKind`; the time of a bind                                                      |
| One compiler output digest: an update of Malloy, of DuckDB or of a library that Malloy pulls in, or a changed patch file, compiles everything | a long start after each such update, also when no model changed             | time to ready at those starts                                                                          |
| The models that Publisher generates to build stored tables are not saved                                                                      | they compile again at each build run and each plan request                  | the time of that compile on a large package                                                            |
| No plan is kept: it is put together from the version file each time                                                                           | the work of a bind for each request and each build                          | plans made a day, and their CPU                                                                        |
| No formula for the workers used before ready                                                                                                  | a first start up to four times longer on four cores                         | time to ready at the first start                                                                       |
| No retry after ready                                                                                                                          | a version stays down after a passing fault                                  | how many, and for how long                                                                             |
| The capture list does not record why a schema was missing                                                                                     | one compile for each new set of missing tables                              | compiles of versions with no contract                                                                  |
| Every SQL input of a version is in the key of each of its files                                                                               | a new version that changes one compiles the whole package again             | files compiled only because of SQL that they do not read                                               |
| A notebook's cells and a report's tiles share their file's one save                                                                           | an edit of one cell or tile compiles the whole file again                   | the time to save an edit in the report builder on a large report                                       |
| What a version adds to an entry is worked out again after each bind                                                                           | a slower first query after a bind                                           | that query's time against later ones                                                                   |
| Saves are read on the main thread, and the JSON text of one file is parsed in one go                                                          | a much larger file holds up other requests longer                           | the longest time the main thread is held; other requests during one load and during two                |
| Over the limit, the entry used longest ago leaves the cache first, however recent that use                                                    | a read from disk at each use, when more versions are in steady use than fit | the share of reads that come from disk, at a sensible limit under a real workload; the time of queries |
| Each entry holds a copy of what it imports                                                                                                    | about 20% of a version's memory in the cache (measured on a laptop)         | memory of the cache                                                                                    |
| Saves are removed only at a start                                                                                                             | disk used by a watched package                                              | size of the store                                                                                      |

## Appendix A: the keys

Each key is `digest([tag, ...parts])`.

| Tag                                                                                   | Parts                                                                                                                                                                                                                                                                                                                                                                           |
| ------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `publisher-compiled-model/1`, for a file, with a notebook's cells or a report's tiles | path; hash of the text; keys of the direct imports, those of a notebook's cells too; fixed name, dialect and schema of each table that the text names; dialect and schema of every SQL input of the version, with the text as the schema has it; dialect of each connection that the text names; hashes of the style files; whether queries are limited; compiler output digest |
| `publisher-compiled-model/1`, for a text that Publisher writes                        | its kind; the key of the file's own model; each stored table, with every field of the binding except a named list (table name, run, times, freshness, the identity of its connections); the block of joins it is made for, if any; compiler output digest                                                                                                                       |
| `publisher-compiled-version/1`                                                        | content hash; inputs hash; compiler output digest                                                                                                                                                                                                                                                                                                                               |
| `publisher-compile-inputs/1`                                                          | every schema the version's compiles were given; where each table is read, and the dialect of each connection, that only its contract has                                                                                                                                                                                                                                        |
| `publisher-served-revision/1`                                                         | version key; manifest digest, or a hash of the binding                                                                                                                                                                                                                                                                                                                          |
| `publisher-build-place/1`                                                             | the files path and the store of the files (S3 endpoint or Azure account) that a build wrote to; no credential                                                                                                                                                                                                                                                                   |

- **A new field of a binding or of a compile request counts** until somebody lists it as "not in the key". A test fails until
  it is sorted.
- **For a compile from live schemas,** the key uses the schemas the compile was given, not a second read. Such a save is never
  taken for a contract.
- **A style file that cannot be read** counts as "unreadable", so the key changes once it can be.
- **The compiler output digest** is made over one checked-in file ([appendix C](#appendix-c-the-compiler-output-digest)).

## Appendix B: the save file

- **One file for each key.** The first line is JSON: the format's number, the key, the sizes, and a hash of what follows. Then
  the content, compressed.
- **Each object is written once** and named where it is used again. Publisher recognizes an inherited access rule because it is
  the same object, and plain JSON would lose that. Node and Bun cannot read each other's binary formats, so neither is used.
- **Writing:** under a temporary name, read back and compared, flushed, then renamed.
- **Reading:** the key, sizes and hash must match. Otherwise the save counts as missing. A field that is not there means a
  damaged save.
- **Nothing that differs from run to run** is in a save, such as how long a compile took. Malloy gives some sources a random
  name, so two compiles of one file can differ in bytes: find a save by its key, never by its content.
- **All compiles run under one fixed folder path,** or equal files would give different output. Paths in messages are turned
  back.
- **A compiled model in memory is never written to.** A test freezes every model. Data kept beside a model in memory may hold
  only what follows from that model alone, and a test lists what is allowed.

## Appendix C: the compiler output digest

One test holds the checked-in file to the truth. It fails when:

- the file differs from the installed versions, or from the hashes of the patch files;
- the fixed models, compiled afresh, do not give the digest that the file holds. The facts that a save keeps about a model
  count too.

The fixed models use every dialect with recorded types and every kind of access rule.

The remedy is to write the file again. That changes the digest, and with it every key. **The test cannot see** a change that
none of the fixed models shows. Whoever makes such a change adds a sentence to Publisher's own list in the file. If that is
forgotten, `packageLoad.rebuildCompiledModels` makes every save again.
