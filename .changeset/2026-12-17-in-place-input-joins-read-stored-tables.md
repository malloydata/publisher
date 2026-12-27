---
"@malloy-publisher/server": minor
---

A stored query source whose input is written in place reads the stored tables its joins name

**[breaking] A `#(materialize)` or `#@ persist` query source whose input is written in place, such as `source: s2 is trips extend { join_one: s1 on … } -> { … }` with `s1` stored, now builds as one over a named input (`source: trips_j is trips extend { join_one: s1 on … }`, then `source: s2 is trips_j -> { … }`) always did.** Its build reads `s1`'s table rather than recomputing `s1` from its origin. The build plan lists `s1` among `s2`'s upstreams (`dependsOn`) and builds it first, and a change to `s1`'s build moves `s2`'s address. Until now `s1` was recomputed inside `s2`'s build, and the plan named no edge between them, though docs/materialization.md ("Joined stored sources") promised the table.

**Who is affected:** a package with such a source, and a host that orchestrates its builds. Each such `s2` moves to a new address and rebuilds once. It can now be refused at plan as `stored_join_cycle` when its builds and `s1`'s read each other's tables, or read `s1` from its origin under `joined_side_not_rerooted` when its build does not compile over `s1`'s table. Its numbers may shift slightly, because the join now reads `s1`'s stored snapshot rather than its live rows. A host that supplies exactly the listed upstreams must now include `s1`'s table. **What to do:** nothing for the rebuild; check a plan diff for the new edges and any `stored_join_cycle` refusal, and have an orchestrating host supply every upstream `dependsOn` names. See docs/upgrading-to-0.27.md.
