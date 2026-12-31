---
section: authors
breaking: yes
situation: A `#(rollup)` over a live source whose table can never be built, and whose fallback is `refuse`, its own or the package's default
before: the queries that it would have answered run live, except for the reasons `upstream_unread` and `address_unresolved`
after: they answer `409 SOURCE_REFUSED`: those it covers, or, where only its measure is known, each query that aggregates that measure, also through a join
action: change what the reason names, or set `freshness.fallback="live"` on the rollup
check: Look for `rollup-not-built` warnings with `neverLive: true` in each package's `warnings`.
---
