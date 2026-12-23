---
section: authors
breaking: yes
situation: A `#(materialize)` source written to a schema that does not exist, or whose BigQuery datasets are in two locations
before: the source is refused at each load of the version
after: the publish warns, and the table's build fails
action: create the schema, or move the dataset, then build again; no reload is needed
---
