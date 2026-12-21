---
"@malloy-publisher/server": patch
---

A build plan lists every stored table a build reads among its upstreams

**Who is affected:** hosts that walk a build plan's `dependsOn` to choose the upstreams of an orchestrated build or to bound a table's freshness, for packages with a `#@ persist` source that reads another stored source through a stored parent's join or through an alias.

- **[fix] A stored table a build reads through a generated copy is one of its upstreams (#2650).** A stored parent's build copy, and the copy of a joined stored source, declare those sources again in generated files, so a build that read a table through one of them reached it only there, and the plan left it out of the reader's `dependsOn`. Four shapes did: a join that the stored parent's `where:` reads, to a stored query over another stored source (`rollup` read `counts`, its edges named `base_c`); a chain of three (`rollup is top -> { … d.c.order_count … }` read `daily`, its edges named only `top` and `counts`); a carried join to a stored query over another stored source; and an alias of a stored source (`total is counts_alias -> { … }`, `counts_alias is counts`, read `counts` with no edge). The build plan now lists each table the build reads, and a wrong upstream that only stood in for one (`base_c` above) is no longer listed. Answers and the build SQL are unchanged, no table's address moves, and nothing new is refused: an orchestrated build that supplies exactly the listed upstreams, refused before with `its persisted upstream '…' (…) has no table this build can read`, now builds. **What to do:** nothing; a host that walks `dependsOn` now supplies the table the build reads.
