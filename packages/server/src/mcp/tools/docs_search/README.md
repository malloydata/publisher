# mcp/tools/docs_search

## Purpose

The bundled search index behind the `search_malloy_docs` tool, and the script that builds it. The index covers the Malloy language documentation only (docs.malloydata.dev), not Publisher's own docs. It is committed, so the server needs no network to search.

The tool itself (input schema, search, answer) is [`../docs_search_tool.ts`](../docs_search_tool.ts).

## Interface

- [`malloy_docs_index.json`](malloy_docs_index.json): the prebuilt asset, imported by `../docs_search_tool.ts` and loaded once at module init with `lunr.Index.load`.
- [`build_docs_index.ts`](build_docs_index.ts): a script, run by hand from a Malloy docs checkout when the docs change. Nothing imports it.

```bash
bun run packages/server/src/mcp/tools/docs_search/build_docs_index.ts <docs-dir> [out.json]
```

`<docs-dir>` is the documentation root of a `malloydata.github.io` checkout (`src/documentation`). The output defaults to `malloy_docs_index.json` in this directory.

## Domain model

The asset's shape: `builtFrom` (the docs path it was built from), `docCount`, `index` (serialized lunr postings over `title`, boosted 4x, and `body`), and `store`, keyed by doc id, with each page's `title`, `path`, `url` and a one-line `excerpt`. Page bodies are not shipped.

## Architecture

The script walks every `.md` and `.malloynb` file, takes the title from the first `#` heading (else the file name), maps the path to a `https://docs.malloydata.dev/documentation/...` URL, and keeps the first prose line (up to 280 characters) as the excerpt. It depends only on `fs`, `path` and `lunr`.

At query time `../docs_search_tool.ts` sanitizes the query (`sanitizeLunrQuery` from `../../../retrieval/shared`), searches the index, and skips any hit whose id is missing from `store`.

## Where to start reading

1. [`build_docs_index.ts`](build_docs_index.ts): how the index is built.
2. [`../docs_search_tool.ts`](../docs_search_tool.ts): how it is searched.
