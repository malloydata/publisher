---
id: known-red-query-fixture
tags: known-red
package: p
---

# Fixture: a whole-step known-red mark on a query

Loaded directly by scenario_md.spec.ts against a stub server, so the spec can
show that a mark covers a wrong answer but not a query that errors. It lives
outside `hammer/scenarios/` on purpose, so scenario discovery never picks it up.

## Query a (known-red)

```malloy
run: daily -> { select: x }
```

Expect:

| x |
| - |
| 1 |
