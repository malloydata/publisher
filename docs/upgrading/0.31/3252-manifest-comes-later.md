---
section: operators
breaking: yes
situation: A version published on 0.30.x is placed on a 0.31.0 server that holds nothing of it, without its manifest, and the manifest is bound later. It has a `#(materialize)` source over a column whose type 0.30.x did not know, such as a BigQuery wildcard's or one of an `.sql()` text
before: the bind finds each stored table that the manifest names
after: the bind does not find the stored tables over such columns. The rows stay right, but the source is answered live, or 409 `load-table-unbuilt` with `freshness.fallback="refuse"`. Every other stored table is found
action: remove the version from the server and place it again with its manifest named in the same request, or publish the package as a new version and build it. A placement over the version that the server already holds does not help
check: After the bind, look for the warning `load-table-entry-missing`. The log line "The manifest has no entry for a stored table, and has entries that the version does not know" names the source and says what to do. In the package's `materializationSummary`, the source is `awaiting_build` with the same words in `message`.
---
