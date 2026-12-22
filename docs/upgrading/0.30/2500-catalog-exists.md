---
section: clients
breaking: no
situation: Two admin creates of one DuckLake catalog at the same time
before: the slower create could fail with DuckLake's own error, and was retried
after: the creates run one after the other, and the second answers 409 with the code `CATALOG_EXISTS`
action: treat `CATALOG_EXISTS` as the catalog already being there; do not retry the create
---
