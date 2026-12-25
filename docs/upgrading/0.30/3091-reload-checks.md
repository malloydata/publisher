---
section: clients
breaking: no
situation: A reload (`?reload=true`) of a published version
before: answers the version as it is, reading nothing
after: checks the version's tables for drift, then answers it, still with `reloadMode: unchanged`; as before, it does not pick up a new column
action: allow the reload the time its schema reads take; publish a new version to use a new column
---
