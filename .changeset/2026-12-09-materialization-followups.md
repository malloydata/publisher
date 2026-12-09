---
"@malloy-publisher/server": minor
---

Stricter `#(extract)` keys, and follow-up fixes to extracts and stored tables

**[change] A key written under an `#(extract)` key that takes one value fails the load.** `refresh.extra="x"`, or any key written under `into=`, `refresh=`, `watermark=`, `merge_key=`, `lookback=`, `freshness.window=` or `freshness.max=`, was read silently and did nothing. It now fails the load as `extract-unknown-key`, naming the key as written: `refresh.extra= is not read on #(extract): refresh= takes one value, not keys of its own`.

**What to do.** Remove the key the message names. A package that loaded before and now fails has such a key; nothing it did changes when it is removed.

**[change] A `query_metadata` value must be a string.** On `#(materialize)` and `#(extract)`, `query_metadata.cost_center=42`, `query_metadata.billable=@true` or a date was carried as text with no warning. Query metadata is a bag of string properties, so a number, a boolean or a date now fails the load as `materialize-invalid` or `extract-invalid`: ``query_metadata.cost_center` must be a plain name with a string value``. A quoted value or a bare word is read as before. A retired `storage=` declaration rewritten to `#(extract)` carries such a value as the string it reads as (`query_metadata.cost_center="42"`), with a `storage-rewritten-key` warning.

The same holds on a model file's `## query_metadata` and a source's `#@ query_metadata`: a number or a boolean there fails the load as `annotation-old-key-form`, with the quoted rewrite.

**What to do.** Quote the value: `query_metadata.cost_center="42"`.

**[fix] A nested deletion on a retired `storage=` declaration is honoured.** A later note's `#@ -freshness.window` (or `freshness { -window }`, or `-query_metadata.team`) now removes that key from the `#(extract)` the declaration is rewritten to, as the tag parser removes it from the declaration. It was carried before.

**[fix] A source a `.malloynb` notebook declares with `#(filter)` gets the `deprecated-filter-annotation` warning**, once, naming the notebook, as a `.malloy` file's does. It got none before. The package still loads.

**[fix] A stored table or an extract whose data file is gone answers 409 `STORED_DATA_MISSING`.** A query that read a stored table or an extract whose data file was deleted from its database's storage, on disk or in an object store (S3, GCS, Azure, HTTP), answered 400 `Query execution failed`, quoting the file's path, which told the caller to fix a query that was fine. It now answers 409 with `reason: STORED_DATA_MISSING`, naming the source it read and no path, in the answer and in the log; a retry fails the same way until the table is rebuilt. A missing file a query names itself still answers 400.