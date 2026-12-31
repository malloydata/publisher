---
section: authors
breaking: yes
situation: A source declared `freshness.fallback="refuse"`, and a query through a file that does not import the file that declares it (`c.malloy` imports `b.malloy`, which extends a source of `a.malloy`)
before: the query can run live while the source has no table that can answer, and no warning says so
after: it answers `409 SOURCE_REFUSED` then, and the source's table otherwise, from the first start on 0.33.0, with no republish. The package's `warnings` carry `freshness-refuse-through-files` for each such source
action: build the table before the upgrade, or go back to `freshness.fallback="live"`, the default
check: Look for each source declared `refuse` that another file extends, joins or queries, and for the files that import only that other file.
---
