---
section: authors
breaking: yes
situation: A source declared `freshness.fallback="refuse"`, and a query through a file that does not import the file that declares it (`c.malloy` imports `b.malloy`, which extends a source of `a.malloy`)
before: the query can run live while the source has no table that can answer, and no warning says so
after: it answers `409 SOURCE_REFUSED` then, and the source's table otherwise, from the first start on 0.33.0, with no republish. A file that imports only a named query on such a source (`import { q } from "b.malloy"`), and not the source, answers `409` even when the table is there, and so does one that imports by name a source whose join extends a stored one in place (`join_one: j is s extend { … }`). Under any fallback, a file that imports by name an extension of a stored source (`import { y } from "c.malloy"`) is now answered from that source's table too. The package's `warnings` carry one `freshness-refuse-through-files` for each file with such sources
action: build the table before the upgrade, or go back to `freshness.fallback="live"`, the default. Where a file imports only a named query, import the source that it runs on too, and where a join is written so, import the joined stored source: no build repairs either
check: Look for each source declared `refuse` that another file extends, joins or queries, and for the files that import only that other file, or only a named query of it.
---
