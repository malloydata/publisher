---
section: operators
breaking: yes
situation: A stored source is built over one, or both, of two stored sources that have the same SQL and tables of their own
before: the build could read the other source's table
after: it reads the table of the source that it names. A build that reads both computes them from what they are built from instead, live, and logs a warning, also when both say `freshness.fallback="refuse"`, and when a host sends the table of only one of them. One that reads either and also joins the other counts as reading both, even when its query does not use the join. For a build that reads one of them, a host that sends the table of only the other source has the build refused, as for any missing table
action: build such a table again. A host sends the table of the source that is read, as `dependsOn` names it
---
