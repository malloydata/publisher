---
section: authors
breaking: yes
situation: A package that is served with no version, as watch mode serves one, and a `name=` that places a stored table in a schema or dataset that does not exist. The same for a BigQuery build that reads datasets in two locations
before: the source is left out of the build and answered live, also with `freshness.fallback="refuse"`. After the schema is made, the package has to be reloaded
after: the load gives the same warning, but the source stays in the build: a run builds the other tables, and names this one under `manifest.failures` with the schema that is missing or the two locations. With `freshness.fallback="refuse"` a query on it answers 409 `load-table-unbuilt` until it is built; any other source is answered live. After the schema is made, the next run builds it with no reload
action: create the schema or dataset, or correct `name=`, and run the materialization. For two locations, copy each side into one database with `#(extract)`
check: Find `*-not-built` warnings whose reason is `container_not_found` or `cross_connection_location`, on sources declared `freshness.fallback="refuse"`.
---
