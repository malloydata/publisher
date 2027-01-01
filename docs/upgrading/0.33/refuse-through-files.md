---
section: authors
breaking: yes
situation: A source declared `freshness.fallback="refuse"`, and a query through a file that does not import the file that declares it (`c.malloy` imports `b.malloy`, which extends a source of `a.malloy`); or, under any fallback, a file that imports by name an extension of a stored source (`import { y } from "c.malloy"`)
before: the query can run live while the source has no table that can answer, and no warning says so. Under any fallback, a query in a file that imports such an extension by name can run live though the table is good
after: it answers `409 SOURCE_REFUSED` then, and the source's table otherwise, from the first start on 0.33.0, with no republish. Where nothing in a file leads to the table, it answers `409` even when the table is there: in a file that imports only a named query on such a source (`import { q } from "b.malloy"`), or a source that reaches the stored one through a join written in place (`join_one: j is s extend { … }`) or through a query in another file (`source: rows is s -> { … }`, extended in the file that is imported). Under any fallback, a file that imports by name an extension of a stored source (`import { y } from "c.malloy"`) is now answered from that source's table too. The package's `warnings` carry one `freshness-refuse-through-files` for each file with such sources
action: for a source declared `refuse`, build the table before the upgrade, or go back to `freshness.fallback="live"`, the default. Where nothing in a file leads to the table, import the stored source into that file too: no build repairs that
check: Look for each source declared `refuse` that another file extends, joins or queries, and for the files that import only that other file, or only a named query of it.
---
