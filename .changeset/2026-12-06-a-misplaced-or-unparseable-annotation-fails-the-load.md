---
"@malloy-publisher/server": minor
---

A note on a Publisher route where the route does not attach, or whose tag does not parse, fails the load

**[breaking] Every annotation route Publisher reads now says where it attaches, and a note written anywhere else fails the publish and the load with the route's `-invalid` code.** Before, it loaded and did nothing. `#(secure)` on a source (`secure-invalid`), `#(index)` on a source, a named query or a given (`index-invalid`), `#(materialize)` on a view or a named query (`materialize-invalid`), `#(rollup)` on a named query (`rollup-invalid`), `#(classification)` on a source (`classification-invalid`), `#(carries)` on a field (`carries-invalid`), `#(markdown)` on a field and a floating `(text)` written with one `#` (`markdown-invalid`), `#(dbmeta)` on a given or the model (`dbmeta-invalid`), `#(authorize)` or `#(access_filter)` on a given (`authorize-invalid`, `access-filter-invalid`), `#@ persist` on a measure, a dimension or a join, and `#@ preaggregate` on a named query, a given or the model (`persist-invalid`). Where a route's own reader already refused a placement (a gate on a field, a rollup on a dimension, an extract on a field), it still does, in its own words. A note is judged where it was written, never where Malloy copies it (an unannotated join of an annotated source, for one). The fields declared inside a join's `extend {}` and in an inline query source (`t extend { … } -> { … }`) are checked too, so a `#(access_filter)` or `#(authorize)` on such a field, which no gate check read and which loaded silently, now fails as `access-filter-invalid` or `authorize-invalid`. A finding in a `.malloynb` code cell names its line in the file; markdown cells are never read.

**[breaking] A `#(dbmeta)` or `#(index)` tag that does not parse fails the load as `dbmeta-unparseable` or `index-unparseable`.** Before, the description was silently dropped, and the index tag's keys read word by word.

**[fix] An `#(index)` on a non-public measure, view or join now warns `entities-not-a-dimension`, as on a public one; it still never fails the load.**

**[new] `docs/annotation-reference.md` lists every route: where it attaches, its payload, its keys and its codes,** generated from the route registry. The names `#(test)`, `#(dbt)`, `#(ingest)` and `#(contract)` are reserved for what is coming: nothing reads or checks them yet, so a package that uses one as its own tag still loads, and a near miss of one (`#(tests)`) is warned about. `#(text)` is never taken for a misspelling of `#(test)`.

**Who is affected:** a package with an owned-route note in a place nothing reads, or a `#(dbmeta)` or `#(index)` tag that does not parse. **What to do:** move the note to where its route attaches (the error names the place and the route's placements), or delete it; fix the tag's syntax.
