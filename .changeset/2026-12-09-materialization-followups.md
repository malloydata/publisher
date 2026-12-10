---
"@malloy-publisher/server": minor
---

Stricter `#(extract)` keys, and follow-up fixes to extracts and stored tables

**[change] A key written under an `#(extract)` key that takes one value fails the load.** `refresh.extra="x"`, or any key written under `into=`, `refresh=`, `watermark=`, `merge_key=`, `lookback=`, `freshness.window=` or `freshness.max=`, was read silently and did nothing. It now fails the load as `extract-unknown-key`, naming the key as written: `refresh.extra= is not read on #(extract): refresh= takes one value, not keys of its own`.

**What to do.** Remove the key the message names. A package that loaded before and now fails has such a key; nothing it did changes when it is removed.

**[change] A `query_metadata` value must be a string, on every layer, and fails as `query-metadata-invalid`.** A number, a boolean or a date (`query_metadata.cost_center=42`, `=@true`, `=@2024-01-01`) on `#(materialize)`, `#(extract)`, a model file's `## query_metadata`, a source's `#@ query_metadata`, or in publisher.json's `queryMetadata`, was carried as text with no warning, or dropped with one. Query metadata is a bag of string properties, so each now fails the load with one code, `query-metadata-invalid`, and one message: `` `query_metadata.<name>` must be a plain name with a string value ``. A property name that is not plain (`cost-center`, `1abc`, a nested `a.b`) or a list value fails the same way on every layer: on `#(materialize)` and `#(extract)` it was `materialize-invalid` or `extract-invalid`, and on `##`, `#@` and publisher.json it loaded, so this is breaking there too. A `storage=` declaration rewritten to an extract is refused the same way. A quoted value or a bare word reads as before.

**What to do.** Quote the value exactly as written: `query_metadata.cost_center="0042"`; on a `##` or `#@` line the failure's rewrite says so. A client that keyed on `materialize-invalid` or `extract-invalid` for a `query_metadata` property reads `query-metadata-invalid`.

**[fix] A nested deletion on a retired `storage=` declaration is honoured.** A later note's `#@ -freshness.window` (or `freshness { -window }`, or `-query_metadata.team`) now removes that key from the `#(extract)` the declaration is rewritten to, as the tag parser removes it from the declaration. It was carried before.

**[fix] A source a `.malloynb` notebook declares with `#(filter)` gets the `deprecated-filter-annotation` warning**, once, naming the notebook, as a `.malloy` file's does. It got none before. The package still loads.

**[fix] A stored table or an extract whose data file is gone answers 409 `STORED_DATA_MISSING`.** A query that read a stored table or an extract whose data file was deleted from its database's storage, on disk or in an object store (S3, GCS, Azure, HTTP), answered 400 `Query execution failed`, quoting the file's path, which told the caller to fix a query that was fine. It now answers 409 with `reason: STORED_DATA_MISSING`, naming the source it read and no path, in the answer and in the log; a retry fails the same way until the table is rebuilt. A missing file a query names itself still answers 400.