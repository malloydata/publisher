---
section: authors
breaking: yes
situation: A `.malloynb` anywhere in a package
before: compiled cell by cell, listed and served as a linear report, warned `deprecated-malloynb-notebook`
after: ignored: not compiled, not a model, not a report, not served. The package still loads, and warns `malloynb-ignored` once per file, with its path in `subject`
action: rewrite it as a linear `.malloy` report ([reports.md](../../reports.md#old-malloynb-files)), then delete it. An agent with the `malloy-reports` skill does this on request
check: List the `.malloynb` files in your packages: read `publisher_deprecated_usage_total{feature="malloynb"}` on 0.32.x, or search the package directories for `*.malloynb`. Rewrite each as a linear `.malloy` report and delete it.
---
