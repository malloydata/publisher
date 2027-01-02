---
section: authors
breaking: yes
situation: A source, persisted view or named query declared `freshness.fallback="refuse"` whose table can never be built as the model is written (it reads a given, say)
before: its queries run live, on the warehouse, also where the query joins a source that is answered from its table
after: they answer `409 SOURCE_REFUSED` with `load-table-unbuilt` and the reason's code. One that refines a stored source is answered from that source's table while it can answer. On a connection that can hold no table, and over an extract's copy, nothing changes
action: change what the reason names and publish that as a new version, or go back to `freshness.fallback="live"`, the default
check: Look for `*-not-built` warnings with `neverLive: true` in each package's `warnings`: 0.32 already reports them.
---
