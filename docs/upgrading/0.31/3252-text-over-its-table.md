---
section: authors
breaking: yes
situation: A source declared `freshness.fallback="refuse"` whose stored table is built and good, while its model text does not compile over that table. The usual case is a `.sql()` source in the same file that embeds it bare, `%{ x }`
before: its queries are answered live, and the package warns `served-copy-not-served`
after: its queries, and those on a source that extends or joins it, answer 409 `SOURCE_REFUSED` with `load-table-withdrawn` and the reason, such as `sql_embed_bare`. Neither a retry nor a rebuild repairs it. The other sources answer as before, and so does this one under `freshness.fallback="live"`, or none
action: change the text as the package's `served-copy-not-served` warning says, and publish a new version. For `sql_embed_bare`, embed the source as a query, `%{ x -> { select: * } }`; the columns are then the source's fields, not those of its SQL
check: Find `served-copy-not-served` warnings that name a source declared `freshness.fallback="refuse"`.
---
