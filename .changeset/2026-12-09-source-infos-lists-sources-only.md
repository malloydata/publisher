---
"@malloy-publisher/server": minor
---

BREAKING: a model's `sourceInfos` lists its sources only, not its named queries

**[breaking] The model read's `sourceInfos` no longer carries an entry for each named query.** A `query: q is …` in a model was listed in `sourceInfos` as if it were a source, with its output columns as the source's fields, while the same response's `sources` left it out. `sourceInfos` now has one entry per source the model can resolve (its own sources and the ones its imports selected), the same set as `sources`. Named queries stay in `queries`, where they were already listed. The same applies to each cell of a `.malloynb` notebook.

**Who is affected:** a client that read a named query's output columns from `GET …/models/{path}`'s `sourceInfos`. **What to do:** find the query in `queries` instead, or run it and read the result's schema. Nothing changes for a client that reads only sources. See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).
