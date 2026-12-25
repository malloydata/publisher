---
section: authors
breaking: yes
situation: A `#(materialize)` source written to a schema that does not exist, or whose BigQuery datasets are in two locations, and an `#(extract)` that reads it
before: the source and the extract are refused at each load of the version
after: the publish warns, naming both, and both builds fail; the extract's readers still answer 409, never the origin's rows
action: create the schema, or move the dataset, then build again; no reload is needed
---
