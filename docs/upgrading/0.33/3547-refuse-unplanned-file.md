---
section: authors
breaking: yes
situation: A build plan that leaves out a stored table (`omittedSources`, `omittedFiles`) of a source that declares `freshness.fallback="refuse"`, itself, by the package's default, or for a view, stored query or rollup over it
before: its queries run live, and no warning says so
after: they answer `409 SOURCE_REFUSED` until a plan has it, and a `build-plan-incomplete` warning names the file. One left out only when it is bound is refused (`address_unresolved`), with no such warning
action: change what the reason names (a file that does not plan: a stored query that reads a given can go in a model file of its own), or go back to `freshness.fallback="live"`. For `upstream_check_incomplete` do nothing: the server reads the table again
check: Look for `omittedSources` and `omittedFiles` entries in each package's build plan.
---
