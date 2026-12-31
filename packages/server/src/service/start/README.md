# start

## Purpose

The work that a start does before the server is ready: each version in the store
gets its compiled models on disk and its record in memory, bound to its stored
tables. No model is loaded into memory. The tables of a version are read only while it
has no contract: it is captured before the server is ready, within a limit. A managed database is
opened only where a version that extracts into it lacks its file, or where it holds a
stored table. A warehouse is asked only for the columns of the stored tables that are
bound. After ready, it captures the versions that have no whole contract yet, and
tries again what could not be loaded.

It also holds what the server answers from later on: a version that is published,
placed, reloaded or bound again goes through here, and so does a package that has no
version.

It does not own the saves (`service/compile/saves/`), the version rows and
contracts (`storage/`), or how a table is bound (`service/materialization/`).

## Interface

**Public files:** `server_versions.ts`.

- [`server_versions.ts`](./server_versions.ts): `holdVersions`, called once by the
  composition root, before the store starts. It gives the store its start work and
  the holder that `Environment.heldVersions` answers from.

- [`start_versions.ts`](./start_versions.ts): `startVersions`, called once, after
  every environment is registered and before the server is ready. It answers one
  entry for each version, with its `state`:

   | State             | Means                                                       |
   | ----------------- | ----------------------------------------------------------- |
   | `loaded`          | it has a record; `missing` names what could not be read     |
   | `no_contract`     | it waits for its first capture                              |
   | `lacks_input`     | its contract lacks what a compile reads: a capture reads it |
   | `contract_unread` | its contract cannot be read or used: nothing captures it    |
   | `failed`          | with a `reason`, and `triesAgain` when that may pass        |

- [`away.ts`](./away.ts): `Away`, the connections that did not answer in one round of
  binds, so that the others of the round do not wait for them too.
- [`opened_once.ts`](./opened_once.ts): `OpenedOnce`, which asks each connection once
  whether it answers, so that those captures do not wait for the same one again.
- [`held_versions.ts`](./held_versions.ts): `HeldVersions`, what the server holds of
  each version. `bindEvery` binds again, by a timer and with the limits of a start,
  each version whose bind could not read its manifest or a table. It reads only what
  is not bound, and a version whose tables stay away waits longer each time.
  `captureFound`, called before the server is ready, captures each version that has no
  contract, several at once and each for a limited time. `captureWaiting`, called once the server is ready, captures each version that needs
  it, one after the other; `captureAway`, after it, repeats that for 5 minutes for what
  a database did not answer. A version that was loaded from its part, what an earlier
  capture could read, waits for its first query. A query's `triedByQuery` starts a try of one that still
  needs a capture, that `failed` for now or is `contract_unread`: the first at once,
  then after a minute, doubled each time, up to a day, or 5 minutes where a database
  did not answer. A reload's `tryNow` waits for
  one. A publish that ends during a try wins.

**A change has two steps.** `prepare` makes the record of a new version, of another
bind or contract of one, or of a package with no version, and nothing answers from it
yet. The caller writes its row, then calls `hold`, or else `drop`; one of the two must
follow, since the removal of files waits for it. Both are under the version's lock.
`hold` never rejects: a bind that ran out of time is tried again later. A dry run
(`dryRunIn`) is of files in a folder of its own and is never held.

- `rebind` binds what is held to other tables, in place. With `keepsServing` it goes on
  answering from the tables that it had when the bind fails.
- `connectionsChanged` takes the tables on an edited connection out of use at once, and
  binds again. It also covers what is held while a bind runs, and what was prepared
  before the edit.
- `served` gives what a package answers from, and with `runInputs` what a run of it is
  planned from ([`run_inputs.ts`](./run_inputs.ts)): the version's file, the settings
  of the moment and the build models that the load worker makes for that run. Where the
  contract is not whole, the run first captures what it lacks, for itself alone.
- `serveAll` makes each held version answer before a request names it.

**A package with no version** is held by a row that no store has, with
[`UNVERSIONED`](../core/identity.ts) for its id. Its capture is kept in memory and is
the `known` of the next one, so a save reads only new tables. It has no contract, so
no check holds it and no query tries it again: the environment loads it again when the
database did not answer. Where one answers already, a load that lacks more than that
one did is refused, and that one stays. A run captures it anew for itself, and what
answers stays as it is.

What a caller must know:

- `bind` has no default. A start without one would leave stored tables unbound, and
  nobody would see it.
- One that `no_contract` or `lacks_input` names is made by a capture after ready. It
  does not count in the progress. Take care that no capture replaces a contract that
  is `contract_unread`: it would take today's schema for the published one.
- One version never stops the others: what fails of it ends in its own state.
- `inStore` names every row of the store, also of an environment that is not
  registered. Undefined, when the store cannot say, deletes nothing.
- Nothing else may make a save while it runs: it deletes what no version lists.

## Domain model

**What a version is made from.** Its contract alone: the whole one that 0.31.0 or
later wrote, or the one that an earlier release captured, or that its host keeps.
A whole one has the hash of the inputs, so its file is found without a compile.

**An earlier contract.** When it holds every input that the version's compiles ask
for, its text stays as it is and its row gets the hash. When it lacks one, the
version waits. When only the native types of a table lack, over which it stores
something, it answers, and what is stored over that table has no address: `missing`
names it, and the row gets no hash until a capture has read them. When this release cannot read a part of it, it gets no hash, and the
version says so. One at a host's location gets no hash: its version is worked out at
each start, and its saves are found.

**A capture.** It reads what the compiles ask for and the contract does not hold.
When all could be read, the contract is kept, once, and the version is whole. When
not, the version answers with the files that compile, its row keeps what was asked
for, and each later try begins from the contract that the row has. A later try takes
the place of what answers only when it answers more. No address of a stored table
moves: what a release before 0.31.0 did not know of a table's types is not used for
the address of one that it built. A version that its host accepted before, and that has
no contract, does not say which release built its tables. The manifest that its host
names does: the capture takes the rule that finds those tables, and keeps no contract
while the manifest cannot be read.

**What is deleted.** Version files and saves that nothing lists, once every version
is bound, or was captured or tried. Before that, only a full disk deletes. Either spares what a row of the
store or of a binding may use: a version file whose key is not known, by its content.

## Architecture

| File                                                 | Does                                                                                                                                              |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`server_versions.ts`](./server_versions.ts)         | joins the parts below to a server                                                                                                                 |
| [`start_versions.ts`](./start_versions.ts)           | the steps, in order, and the progress                                                                                                             |
| [`load_versions.ts`](./load_versions.ts)             | makes, reads and binds the versions given to it                                                                                                   |
| [`held_versions.ts`](./held_versions.ts)             | what is held of each version, and its later tries                                                                                                 |
| [`kept_contracts.ts`](./kept_contracts.ts)           | from a version's row to its key, or to what makes it                                                                                              |
| [`live_checks.ts`](./live_checks.ts)                 | the checker of the inputs, over the environments and the store                                                                                    |
| [`capture_saves.ts`](./capture_saves.ts)             | reads what a version's files ask for, and makes its saves and its version file                                                                    |
| [`capture_new.ts`](./capture_new.ts)                 | the capture of a version that is being published, and of a package with no version                                                                |
| [`capture_kept.ts`](./capture_kept.ts)               | the capture of a version that is in the store                                                                                                     |
| [`capture_by_manifest.ts`](./capture_by_manifest.ts) | the capture of an accepted version whose release is not known                                                                                     |
| [`version_folder.ts`](./version_folder.ts)           | a version's model files, and what its `publisher.json` decides                                                                                    |
| [`bind_at_start.ts`](./bind_at_start.ts)             | the bind that the server hands in: from the manifest, its last row, or the runs. It also asks how the sources of the bound tables compare strings |

It is a module of its own because it needs both the environments and the saves, and
no module that the environments import may import the saves.

## Where to start reading

1. [`start_versions.ts`](./start_versions.ts).
2. [`service/compile/saves/README.md`](../compile/saves/README.md): what a save and a
   version's file are.
