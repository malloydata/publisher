---
"@malloy-publisher/server": patch
---

A query through a refused extract's nested rows answers `EXTRACT_REFUSED`

An extract whose target holds a `nest:` result is refused alone (`extract-type-unmapped`). A query that read through its nested rows (`group_by: by_status.status`) failed to compile with an error naming the nest (`'by_status' cannot contain a 'status'`) instead of answering 409 `EXTRACT_REFUSED`, as a query of its top level already did. It now answers `EXTRACT_REFUSED` with the refusing finding. docs/extracts.md also says that a refusal for what an origin holds stays until the package loads again, so reload the package once its origin is fixed.
