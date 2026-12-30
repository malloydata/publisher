---
section: operators
breaking: no
situation: `publisher_deprecated_usage_total{feature="malloynb"}`
before: each `.malloynb` a load or reload read
after: each `.malloynb` a load or reload ignores. Same label, same per-file count
action: nothing: a dashboard keeps working, and its series now counts files still to rewrite
---
