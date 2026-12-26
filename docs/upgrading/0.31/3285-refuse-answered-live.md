---
section: authors
breaking: no
situation: A query covered by `freshness.fallback="refuse"` that no stored table can answer, where it reads the source through an extension with `except:` or `include { … }`, an extension in another file, an extension written in the query or in a join, or a join to an extension; or where the rollup, stored view or stored query it calls has no address, since it reads a `virtual()` source or a table whose columns could not be read at the load
before: answered live, with rows, although the documentation promised a refusal
after: some queries that 0.30.x answered are now refused: 409 `SOURCE_REFUSED`, as for the source itself: `load-table-unbuilt`, `load-table-withdrawn` or `load-table-expired`. A query that declares a source in its own text is refused also when that text holds the name of such a source only as a field, or for a source it does not read. While its table serves, nothing changes. Under `freshness.fallback="live"`, or none, each still answers live
action: build the table before its first query and keep it within its bound, or declare `freshness.fallback="live"` where a live answer is acceptable. Where columns could not be read, reload the package once the database answers, and then build it
check: Find each source, rollup, view and named query declared `freshness.fallback="refuse"`, and then those that the package's `materializationSummary` does not report as `bound`, or whose `*-not-built` warning has `neverLive` `true`. Queries on whatever extends or joins such a source are now refused as well. A stored view called on another source than the one that declares it (an extension or a renaming of that source), and a source that is built on a stored query, are never answered from the stored table and still answer live.
---
