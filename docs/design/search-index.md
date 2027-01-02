<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The search index: its key, its place, and when it is built

What a ranked `get_context` call searches is made from rows that the server stores: vectors, values read for `#(index)`
dimensions, and text written by the chat model. This page says how a row is found, where it is kept, who builds it, and why. What an
operator sees is in [configuration](../configuration.md#embeddings) and [local state](../local-state.md#the-search-indexs-file).
Paths start at `packages/server/src/`.

## In short

| Question         | Answer                                                                                                                                                    |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Key              | What the row was made from. The environment and the package are the row's **owner**, and its version is in neither                                        |
| Place            | One table in a DuckDB file of its own, `publisher.db.derived`, beside `publisher.db`. A file of another shape, or a damaged one, is made again            |
| Who builds       | A load, a bind of new data, and a check once a minute. Never a request                                                                                    |
| At a load        | The stored rows are read and the index is made before the package serves. Only what is missing is sent for, afterwards, in a queue of one build at a time |
| While incomplete | `get_context` answers `indexing`, with no sources                                                                                                         |

## The key

A row is found by the hash of everything it was made from (`service/address/derived_keys.ts`):

- **A vector:** the provider, the address that is called, the model, the width, the document prefix and the text.
- **A value read:** the source's compiled definition, the connections and the bound data, the givens, the dimension, and for a source that
  reads files of the package, a digest of the version's data files.
- **A source summary:** the prompt, the input, the provider and the model.

So two versions share what they have in common, an edit that is put back costs nothing, and two models stand side by side.

**The address is in the key** because two servers can give different models one name. Without it their vectors are mixed, and the ranking is
wrong with no sign of it. A move to another address embeds each text once more, also when it serves the same model: a needless
embedding costs a little, and nobody notices a wrong mix. A header is not in the key, since it can hold a secret that changes. So one
model name must mean one model.

**The owner is the package in its environment,** and not the whole server. A delete must remove everything, and no environment may read
values that another one's database gave.

## The place

The rows are in a file of their own because they can be made again and the server's records cannot. Damage to this file, or a heavy
write to it, never touches the records. A copy of the records holds no value read from a database.

- **It never stops a start.** A file that does not open is deleted and made again, with one warning and a count.
- **Damage found later** makes the process stop using the file and build in memory. It leaves a mark, and the next start makes the file
  again. Nothing is deleted under a running server.
- **It never changes liveness or readiness.**
- **It has no migrations.** A new shape of payload is a new key, and a new shape of the table is a new file.

Rows go in three ways: a package's rows go before its record when it is deleted; a whole build deletes the values that it did not want at once,
and other rows 30 days after they were written; and a start deletes the rows of packages that nothing names.

The chat model's doc parts and questions stay in two tables of `publisher.db`.

## When a build runs

**One rule: a load reads what is stored, and what is missing goes to the queue** (`retrieval/index/engine_state.ts`).

1. **Before a package serves,** after its bind, the index is made from stored rows alone. This sends nothing and reads no database, so a load never waits for
   a provider. If a vector or a value read is missing, no index is made. Since the package may never serve, nothing is deleted.
   A dimension that was tried and could not be read has a row that says so: the index is made without its values, and a build that tries it again is queued.
   So a database that is always down costs its own values, and not the whole answer after each restart.
2. **When it serves,** that index is in force at once. Text of the chat model's that is missing, and values that came due, queue a build behind
   it. With no index, the first build is queued.
3. **A start makes its indexes last.** While the server starts, no load makes an index. Once every load of the start has ended, whether it failed or not, the
   indexes are made one at a time, and then the server is ready. An index reads all the models of a package again, which takes about as much memory as a compile,
   so beside the compiles it would raise the peak. A package that loads after ready gets its index at its own load, as in 1 and 2.
4. **A bind of new data** queues a build.
5. **Once a minute** a check looks at each served package and queues what is due: a build that failed, a key that arrived, vectors made at an
   address that is no longer the one called, and values to read again.

**When the provider's address moves, a search answers `indexing` at once,** as after a change of the model. The older vectors and a search text embedded at
the new address do not compare, and a ranking made of both would be wrong with no sign of it. If the build at the new address fails, the search answers with
that error until one lands.

**A search starts nothing.** It leaves a mark in memory. The check reads values again only for a package with that mark, so a server that
nobody asks keeps no database awake. Values that came due while the server was down are read once at the load, or the first answers after a long stop
would stay as old as the stop.

**Only the version that is `latest` has an index.** A version gets one before it becomes `latest`.

**Why `indexing`, and not a ranking by keyword, while vectors are missing:** an agent does not ask again when it got an answer, so a weaker
ranking would pass unnoticed.

## The time on the main thread

Making the index from rows is cheap. Making the catalog that it is made from is not: a compiled source holds a copy of each source that it joins, so a
chain of joins makes every step longer. Two things keep it short: a source's definition is hashed only if it has an `#(index)` dimension,
and the event loop gets a turn at each entity, and between two of the joined copies in one source.

**A build can run while the package serves,** so its longest block counts and not only its total. These start one, and never a search:

- a bind of new data, such as a build of a stored table that the package reads;
- `#(index)` values that came due, if someone searched the package since they were last read;
- a build that failed or left values unread, when its wait is over;
- an embedding or chat model key that arrived or changed, or an embedding provider whose address moved;
- the first build of a package whose index could not be made from stored rows, such as the first one after an upgrade.

Each makes the whole catalog again, also when one value list changed.

Measured on an Apple laptop with generated packages, before and after:

| Package                                                          | Before | After  |
| ---------------------------------------------------------------- | ------ | ------ |
| 50 sources of 80 fields, each joined to the one before, no index | 5.1 s  | 0.04 s |
| The same, one source in ten with an `#(index)` dimension         | 5.1 s  | 0.47 s |
| The same, every source with one                                  | 5.1 s  | 5.1 s  |
| 200 sources of 110 fields, no joins, no index                    | 1.1 s  | 0.13 s |
| The same, every source with an `#(index)` dimension              | 1.1 s  | 1.15 s |

With every source indexed and a turn between two sources only, the longest block was 0.23 s for the chain of joins and 0.17 s for the 200 sources. A whole
build from stored rows, with vectors of 768 numbers, now holds the main thread for less than 40 ms at a time in the first, and for up to about 50 ms in
the second, where that is the read of 22,800 vectors from the file.

Not measured: Linux, and a real large package.
