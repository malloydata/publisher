---
section: authors
breaking: yes
situation: A model file whose stored tables could not be planned, with a source that declares `freshness.fallback="refuse"`, itself, by the package's default, or for a rollup, view or stored query over it
before: its queries run live, and no warning says so
after: they answer `409 SOURCE_REFUSED` until the file plans, and a `build-plan-incomplete` warning names the file
action: change the file so that it plans (a stored query that reads a given can go in a model file of its own), or go back to `freshness.fallback="live"`
check: Look for `omittedSources` and `omittedFiles` entries with a `*_companion_failed` reason in each package's build plan.
---
