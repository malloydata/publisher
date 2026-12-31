---
"@malloy-publisher/server": patch
---

A package warns where an access rule over an `#(extract)` should compare a plain, stored column

An access rule over an extract is applied to the extract's copy. Write it over plain, stored columns of real tables that the extract's query selects as they are: `tenant = $TENANT`, not `lower(tenant) = $TENANT`. The package warns with `access-rule-over-extract` where a rule, or a condition or join beside it, is written another way, naming the source and the extract. The warning matters for access control: change what it names before you rely on the rule. Extracts are built and read as before. See [docs/extracts.md](docs/extracts.md#what-an-access-rule-over-an-extract-may-compare).
