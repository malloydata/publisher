---
"@malloy-publisher/server": patch
---

Publisher warns about annotations that sound like an access rule and are not one

These words now warn when they are written as an annotation, `#(word)` or `##(word)`: `access`, `allow`, `auth`, `authorization`, `authorized`, `authz`, `classified`, `classify`, `confidential`, `deny`, `mask`, `masked`, `permission`, `permissions`, `phi`, `pii`, `private`, `protected`, `redact`, `restrict`, `restricted`, `rls`, `row_access`, `row_filter`, `row_level_security`, `secured`, `security` and `sensitive`. None of them is a Publisher annotation, and the warning names the annotation to use, such as `#(classification)` or `#(authorize)`. An annotation that belongs to another tool keeps its word with the tool's name in it: `#(acme/private)` never warns.

These warnings, and the near misses of `#(authorize)`, `#(access_filter)`, `#(secure)`, `#(classification)` and `#(carries)`, carry a second code, `annotation-access-near-miss`. It is in the new `codes` list on a package warning, after `annotation-near-miss`, which `code` still holds. A near miss of one of those five routes on a field that a view, a named query or a source written as a query outputs warns too, and the warning says where the annotation goes. So do those near misses and the listed words before a `run:` statement or inside the query it writes, in a model or a notebook cell, and on a field that a query's own `extend` declares.

One of those five routes spelled right warns as well when it is written where annotations of its kind do not go, inside a query or on a `type:`: `#(secure)` on a `run:` statement or in a view's stage, or `#(authorize)` on a field a query's own `extend` declares or on a `type:`. It carries the same two codes, and the warning names the place to put it. The listed words and the near misses warn on a `type:` and its fields too.

A rule written inside another annotation, as in `#(doc) Orders. #(authorize) false`, is part of that annotation's text. It warns as `annotation-rule-in-text` when it would work on a line of its own, and the warning says to give it one. Text that only names a rule does not warn, and a rule in backticks never does.

Nothing that loads today is refused. Each other warning says what 0.31.0 will do: it fails the load on an `annotation-access-near-miss`, versions already published included, and for any other near miss, and for `#(agent-hidden)`, it refuses a new publish while a version already published keeps loading.
