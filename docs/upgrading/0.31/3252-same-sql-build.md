---
section: operators
breaking: yes
situation: A stored source is built over one, or both, of two stored sources that have the same SQL and tables of their own
before: until 0.30.2, the build could read the other source's table. From 0.30.2, a build that reads one of the two reads that source's table. A build that reads or joins both, also through a join that its query does not use, still read the first one's table for both, as did one over a source that joins the other
after: it reads the table of the source that it names. A build that reads both computes them from what they are built from instead, live, and logs a warning, also when both say `freshness.fallback="refuse"`, and when a host sends the table of only one of them. One that reads either and also joins the other counts as reading both, even when its query does not use the join. For a build that reads one of them, a host that sends the table of only the other source has the build refused, as for any missing table
action: build such a table again; building both tables in the same run is no longer needed. A host sends the table of the source that is read, as `dependsOn` names it
---
