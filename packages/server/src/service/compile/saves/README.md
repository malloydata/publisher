# saves

## Purpose

Keeps compiled models on disk, one file for each key, so that a model compiled
once can be read where it would be compiled again.

What this directory does not do:

- Decide what a key is made of: [`service/address/compiled_model_key.ts`](../../address/compiled_model_key.ts)
  does, and `model_keys.ts` only gathers it. The store checks only that a file was saved for the key asked for.
- Compile, or decide which saves are in use or when one is deleted.
- Keep anything that must last. Any file may be deleted at any time.

The server answers each version that it holds from these files: `service/start/` writes and binds them, and
`toServe` ([`version_to_serve.ts`](./version_to_serve.ts)) gives a package its models from them.

## Interface

**Public files:** `copy_reports.ts`, `kept_versions.ts`, `make_once.ts`, `models_in_memory.ts`,
`save_store.ts`, `version_capture.ts`, `version_file.ts`, `version_maker.ts`, `version_reads.ts`, `version_record.ts`, `version_to_list.ts`,
`version_to_serve.ts` and `whole_saves.ts`.

- [`save_store.ts`](./save_store.ts): `SaveStore(directory)`:
   - `put(key, value)` flushes the file, then renames it into place. It throws
     `NotEncodableError` for a value a save cannot keep exactly, and the file
     system's own error, with its `code`, when the disk refuses.
   - `get(key)` answers the value, or that the save is `missing`, `damaged` (it is
     to be made again) or `unreadable` (the read failed, and the file may be
     sound). The last two carry the error.
   - `has(key)` says whether there is a save this release can use, from the file's
     first line and its size. It throws when it cannot look.
   - `list()` answers each save's size by key, and reads no save.
   - `delete(key)`, and `deleteUnfinished()` for what a killed `put` left.
- [`model_keys.ts`](./model_keys.ts): `ModelKeys(given)`, the keys of one version's
  models before any compiles: `ofFile(path)`. A notebook's cells and a report's tiles are in their
  file's one save. It parses the texts for their imports and
  tables. It throws `InputsNotWholeError`, with all of them, when a text names
  tables of which `given.inputs` says nothing.
- [`given_schemas.ts`](./given_schemas.ts): `GivenSchemas(inputs, connections)`,
  the schemas a version's compiles are given and, as `inputs`, the same list for
  its keys. `over(compile)` compiles over them. When the compile asks for a schema
  the list lacks it throws `InputsNotWholeError`, and for one that could not be
  read, `InputsRefusedError`. Nothing is saved then, not even the failure.
  It gives the dialect of a connection only where the file's key holds it: the key
  holds that of each connection its text, or a file it imports, names.
- [`saved_model.ts`](./saved_model.ts): what a save holds. `savedModelOf` checks a
  compiled model and works out its facts, and `savedFailureOf` says why a text does
  not compile. An error that is not the text's is thrown, and never saved.
- [`make_saves.ts`](./make_saves.ts): `makeSaves(job)`, the one job that compiles model
  files. It answers `made`, for each file the key and what came of it; or `missing`,
  what has to be read first. A file with no save is `refused`, with the inputs it
  reads that could not be read, or `unsaved`, with any other reason that is not known
  to be the text's fault. A job with a `trial`, edited texts, saves nothing and
  answers what would be saved. [`package_files.ts`](./package_files.ts) reads
  the package's files for it.
- [`whole_saves.ts`](./whole_saves.ts): `makeWholeSaves(job, read)` reads
  what is `missing` and makes the saves again until nothing is. An input that
  cannot be read, or that takes more than `MOST_READS` rounds to reach, leaves the
  files that read it `refused`. It runs on the load worker
  (`PackageLoadPool.makeSaves({ packagePath, job, read })`), as `runSavesJob`, which
  checks the shape of what it is sent; `savesAnswerOf` checks the answer's. `read`
  runs on the main thread. As for a load, the worker waits for it and does nothing
  else, and the time counts in `packageLoad.jobTimeoutMs`: a `read` needs an end of
  its own. Give each connection's `dialect` with the job where it is known, which
  saves a round.

   **Extracts.** Hand the job what the extract binder found, as `extracts`: `bound`,
   the files its scan read (`boundFiles`), and `rewrites`, the texts it writes
   (`rerootedTexts`). A file that declares an extract then reads its target, never
   the live query, and one that declares an extract the scan did not bind fails. `queries`
   are the extracts' own queries, and `definitions` the texts that several of them
   follow, each sent and compiled once (`ownQueries`): the job compiles a query when a
   file reads its target
   ([`extract_targets.ts`](./extract_targets.ts)), over the same inputs that `read`
   answers. It then asks `read` for the target with what the query gave (`compiled`),
   and `read` answers its columns as a table has them, not those of a table built
   before, with the target's name as declared for its `tablePath`. Then the save is
   the same in every package, and holds no address. What the query reads is asked for
   with `forExtract`, and is no input of these files. Where a contract lacks it,
   the target has no columns, and the files that read the target are `refused`, or
   the version is captured, as for any other input. The main thread
   still compiles each extract's query, for the check of the extract at a load and to
   write the `rewrites`.

   **Stored tables.** Give the job `storedTables`, and each table input its `types`,
   and the version's file also holds the plan of its stored tables
   ([`plan/stored_tables.ts`](../../materialization/plan/stored_tables.ts)). From it
   a table's address follows with no compile, by `storedAddressOfFacts` and the
   connection's identity as it is then. The plan is in no save that versions share,
   for it depends on every file of the package. A version whose tables could not be
   planned holds `failed`, though its models are saved.
   The answer's `askedTables` names each table whose types the plan asks for, and
   which of them have none (`untyped`): only what reads one of those is refused. A
   version published before 0.31.0 keeps its addresses, so its job says
   `keepsUntyped`: it asks for what 0.30 asked for, and an address holds no more.

   **Build models.** A build run asks for what its version's file lacks with `buildModels`: the
   generated models of the stored tables and the key checks of the run
   ([`plan/build_models.ts`](../../materialization/plan/build_models.ts)). They cross
   as plain data, each table with what its address is made of, and are kept nowhere. The job fails where a file has no save, since a
   run has nothing else to build from. `VersionMaker.buildModels` sends the job, behind
   the loads.

   **The key of a version.** `compileInputsHash` holds the inputs and the texts
   written for extracts, since the columns an extract's query gives are in no input,
   and all that the plan of the stored tables was made from.
   Writing those texts compiles, so a start never does it: it reads the hash from
   the version's row. Whoever writes the row takes the hash from `writeVersionFile`.
   Where a row has none, and it is worked out from what was kept when the version was
   published, that must hold the digests of the written texts (`rewritten`) too.

- [`version_maker.ts`](./version_maker.ts): `VersionMaker(pool)`, one for the whole
  server. `make(version)` has a worker make the saves, writes the version file, and
  answers its key or why there is none. It never rejects, so one version that fails
  stops no other. Ask for all versions at once: the pool runs as many as it may, and
  those in the `background` wait for the others of their package.
  A `signal`, or that of the package load it runs in, cancels a version.
  `write(version, models, given)` has a worker compile the models that answer from the
  tables bound to a version (`writtenModelsOf` in `service/materialization/`), but for
  those that have a save, and answers those that got none. It asks `given` for the
  version's inputs only when one has to be compiled.
- [`copy_reports.ts`](./copy_reports.ts): what each such model leaves unserved and why, a small save
  of its own beside the model's, so that a bind reads it and no model.
- [`written_saves.ts`](./written_saves.ts): the job that compiles them, each from the
  save of its file. A model that does not compile is saved with the reason.
- [`kept_versions.ts`](./kept_versions.ts): what a start does with the versions of
  the store. `makeKeptVersions` makes those that lack a file or a save, on a full
  disk after deleting what nothing lists, and gives a reason fit for callers for
  each that has none. `deleteUnlisted` deletes the files that nothing lists, only
  while no job makes a save. A version file that was written just now (`written`)
  is not read again.

- [`version_capture.ts`](./version_capture.ts): `captureVersion`, the one compile
  of a version that may read its databases. The load worker makes the saves, a
  `Capture` of `service/inputs/` answers it, and the result is the contract's text or
  what is in its way. Its first job names the tables whose types the plan of the
  stored tables asks for, and a second one plans them over those types.
  Reading may take half of the job's time. A new publish that is
  not whole is refused, and then nothing of it is to be written. `savesOver` is the
  same with no contract; the capture itself uses it. It is here, as
  `service/inputs/` may not import this directory.

- [`version_to_list.ts`](./version_to_list.ts): `toList(directory, saves)`, what
  `Package.listVersion` works out a version's `listing` from, for the hook `list` of a
  `VersionToMake`. It reads one save at a time and opens no connection.

- [`version_to_serve.ts`](./version_to_serve.ts): `toServe(record, models, make)`, a
  held version as `Package.ofVersion` reads it. Each call to `use` keeps the models
  that it names in memory until its work ends.

- [`version_file.ts`](./version_file.ts): `VersionFiles(directory)`, one file for each
  version: `put(key, version)`, which answers what it read back, and `get(key)`, which also says whose saves are
  `gone`. Its `store` lists and deletes them. `writeVersionFile` (`whole_saves.ts`)
  writes one after its saves, on the main thread, where DuckDB parses the authors'
  SQL. A version with an `unsaved` file gets none, and is made again at the next
  start. `emptySavesIfAsked(directory)` is for the start, before anything else reads
  the folder: it deletes all when `packageLoad.rebuildCompiledModels` is on.
- [`make_once.ts`](./make_once.ts): `MakeOnce(store)`, one for the whole server.
  `ensure(key, make)` and `read(key, make)` call `make` when there is no usable
  save, once for all who ask at the same time. When a read fails they read again,
  then give the caller the error: a failed read never leads to a compile.
- [`models_in_memory.ts`](./models_in_memory.ts): `ModelsInMemory(store, cache)`,
  one for the whole server. `use(files, run, signal)` has the models of `files` in
  memory while `run` works, reads each once for all who ask, and one save at a time.
  Its `makes` is the server's `MakeOnce`.
- [`version_record.ts`](./version_record.ts): `VersionRecord`, what is always in
  memory of a version: the keys of its saves, the names they export, and what is
  bound to it (its tables, and how its sources compare strings), replaced in one
  step. It holds no model.
- [`model_entry.ts`](./model_entry.ts): `ModelEntry`, one model in memory: what the
  save held, its query model, built at first use, and at most 32 copies, each counted.
  `model()` and `copy(…)` give a model that `over(runtime)` puts on a query's own
  connections.

`put` encodes synchronously, which can take a second for a large model: call it on
a worker. `get` can run on the main thread. It gives a turn of the event loop after
each step, and many while it puts the objects together. Its longest step is the
parse of one save's text.

What a caller must know:

- **One directory, one kind of file.** `list()` cannot tell a version's own file
  from a saved model, and skips folders. So version files go in a second
  `SaveStore`, on the `versions/` folder inside the first one's directory.
- **Two saves of one key can differ**, in size and in the names Malloy draws at
  random. That is no reason to compile.
- **`list()` includes files of a format this release does not know**, which a
  later release left before a rollback. Ask `has(key)` whether a usable save
  exists. Otherwise nobody makes the save that nobody can read.
- **A key needs all the version's inputs.** Every SQL text the version reads is in
  the key of each of its files, because only a compile tells every SQL text a file
  reads. While they are not all known, a parse finds the missing tables of every
  file and the SQL texts that are written out ([`sql_texts.ts`](./sql_texts.ts)), so
  a file that reads nothing else compiles once. An SQL text with a source or query
  inside it, `%{ … }`, is found by compiling, so a file with one compiles again,
  once for each step in a chain of such texts, and so do the files it imports.
- **One object gives the schemas and makes the keys.** Whoever saves makes its
  `ModelKeys` from the `inputs` of the `GivenSchemas` that it compiles over, never
  from another list.
- **A job that makes a version's keys again is given what they were made from**: the
  contract's inputs, and from the version file the SQL texts that could not be read
  (`refusedSql`) and what was worked out for its extracts (`extracts`), which no
  contract holds. The extract texts are read from the file when a job needs them, not
  kept with the held version. A refused text says its connection's
  dialect only where neither the contract nor the connection as it is now does. The job still compares
  the key, and saves nothing over stored tables where it is another. That finds a wrong
  record of the texts or of the targets' columns. The extracts' own queries are in no
  key, so a wrong one shows only where it gives other columns, or fails the job: then
  `madeAgain` makes the version as one that has no file.
- **The version file says where each table is read** (`readAt`), for each name that asks
  for it, **and the dialect of each connection** (`dialects`). The tables that only an
  extract's own query reads are among them, from the contract; an extract's target is
  not, for its address is another in each package. Environments share a version file,
  so its key holds both lists: what the inputs do not say, which only the contract has,
  is in the inputs hash beside them. A file without the lists counts as missing.
- **A lost save can get another key.** `madeAgain` (`kept_versions.ts`) then makes the
  version as one that has no file. Where a query asked for the save, its `make` throws
  `LoadedAnewError`: the version is loaded under its new key, and the caller asks again.
  Where that load fails, `HeldVersions.bindEvery` tries it again in rounds, and no query does.
- **An extract's origin is not opened to write its texts.** The extract's query compiles
  over the contract's columns, on a stand-in with the dialect that the contract says
  (`ExtractEnvironment.standIn`). So the texts, and the keys, are the same whether the
  origin opens or not: they have the query's labels, and a named query's order. Where
  the contract lacks what the query reads, no file with that extract answers until it is
  captured; the version is not loaded before where the origin's dialect is not known either.
- **A new shape of `extracts` needs a new key.** Only a job that makes saves falls back
  on a job without the record. A run, and a write over stored tables, fail over a record
  that this release cannot use. So whoever changes the shape changes
  `VERSION_OUTPUT` too.
- **`pathOf` goes by the package's folder on disk**, never by how a URL is
  spelled. An import that names a version's own folder (`../1.0.0/base.malloy`) is
  refused in every version: in 1.0.0 for naming its own folder, in 2.0.0 for
  leading out of the package. By its spelling it is outside the package in both,
  and they would share a key, and so one of the two reasons.
- **Keys are made on a worker, where models are compiled.** `ModelKeys` parses
  every text of a version. A start, or a load of a version that is saved, takes
  the keys from the version's own file.
- **The key and the compile are given the same bytes** of each text. Read a file
  once, and hand both what was read.
- **A failure is saved too, so a check that changes needs new keys.** Under the old
  key a text stays refused after its check was made looser, and a text saved before
  a stricter check is never looked at again. A change that no fixed save shows needs
  a sentence in `changes` of `service/address/compiler_output.json`. So does a
  change of the plan of stored tables, in `planChanges`: a version's file keeps its
  plan, and a plan that failed, under the same key.
- **A failed compile is the caller's to record.** `MakeOnce` forgets it, so
  whoever serves queries records it on the version, and no query asks again while
  the record stands (`SavedFile.lost`, noted by `version_record.ts`).
- **`make` works for everyone who waits**, not for the request that came first: no
  signal, deadline or identity of that request. It always settles, by the compile
  job's own deadline and when the worker dies. Who gives up just stops waiting.
- **`read` decodes once for each caller.** So a query asks `ModelsInMemory`, where
  one read serves everyone.
- **To make a sound save again, delete it first.** `ensure` and `read` accept it
  as it is.
- **A file that stays unreadable is not made again.** Only the versions that need
  it fail, and the reason they give names the file: deleting it is the remedy.
- **Keys need one fixed root.** The key of a text Publisher writes holds its
  tables' `sourceIDs`, which are `name@file URL`. Unless every version compiles
  under the same root, no two versions share such a save, and nothing reports it but
  `written_saves.spec.ts`.
- **A model over stored tables holds no table's name**, only its handle, so a build
  that only renames tables compiles nothing.

## Domain model

- **Key**: a sha256 in hex. It names the file.
- **Save**: one line of JSON (the format's number, the key, the sizes, and a hash
  of what follows), then the content as text, compressed.
- **Format**: a number in the file, not in the key, so a later release can read
  older files. A format this release does not know reads as `damaged`.
- **Object graph**: the content's text. An object reached by more than one path is
  written once and is one object again when read. Access rules recognise an
  inherited rule because it is the same object, so this is a matter of
  correctness, not only of size. What must share objects goes into one save.

## Architecture

| File                   | Does                                                              |
| ---------------------- | ----------------------------------------------------------------- |
| `object_graph.ts`      | a value to text and back, with its sharing; compares two values   |
| `save_file.ts`         | text to one file's bytes and back: first line, hash, compression  |
| `save_store.ts`        | the files of one folder                                           |
| `model_keys.ts`        | the key of each model of a version, from its texts and inputs     |
| `given_schemas.ts`     | the schemas compiles are given; no model when one is missing      |
| `saved_model.ts`       | what a save holds: a model and its facts, or why there is none    |
| `make_saves.ts`        | compiles what has no save, checks it, saves it                    |
| `whole_saves.ts`       | the worker's job: reads what is missing, until every file is made |
| `version_capture.ts`   | the saves and the contract of one version, by one capture         |
| `package_files.ts`     | the package's files, each read once                               |
| `stored_tables_job.ts` | what the plan of the stored tables is made from                   |
| `copy_reports.ts`      | what those models leave unserved, which a bind reads              |
| `written_saves.ts`     | the models over a version's stored tables, each from its file     |
| `make_once.ts`         | one compile for each key, with everyone else waiting for it       |
| `models_in_memory.ts`  | the models in use, read one save at a time                        |

Rules that hold here:

- A value the text cannot give back exactly (a date, a class instance, `NaN`, a
  hidden property) is refused, never saved as something close. One exception: an
  object with no prototype reads back as a plain object.
- The bytes of a save are read back and compared with the value before they are
  written.
- A file is written beside its place, flushed, and renamed into it
  (`writeFileDurably` in `service/core/`), so a reader sees a whole file. The
  rename is tried again while Windows refuses it because someone reads the file.

## Where to start reading

`SaveStore`, then `unpackSaveInTurns` in `save_file.ts`, then the header of
`object_graph.ts`. `saved_models.spec.ts` saves and reads back every model of
the example and test packages.
