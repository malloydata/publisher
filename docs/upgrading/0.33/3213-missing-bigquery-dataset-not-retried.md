---
section: clients
breaking: no
situation: A build whose query reads a BigQuery dataset that is not in the location the job ran in (`Not found: Dataset … was not found in location …`)
before: the source's failure carries no `retryable`
after: the failure carries `retryable: false`. The code and the message are the same, and a missing table (`Not found: Table …`) still carries none
action: a host that retried such a failure stops: the build fails the same way until the model, the dataset or the connection's location changes
---
