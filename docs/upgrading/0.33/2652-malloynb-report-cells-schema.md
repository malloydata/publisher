---
section: clients
breaking: yes
situation: `ReportManifest.notebook`, the `ReportCells` schema, and `NotebookCell.runQuery`, `newSources` and `queryInfo`
before: in the spec
after: removed; a generated client loses the `ReportCells` interface and those fields
action: stop reading them
check: Clients: search for `notebook` on the report read, `ReportCells`, `runQuery`, `useModelGivens` and the removed warning codes.
---
