---
section: clients
breaking: no
situation: A build whose query reads a BigQuery dataset that is not in the location the job ran in (`Not found: Dataset … was not found in location …`)
before: the source's failure carries no `retryable`
after: the failure carries `retryable: false`. So does a source that failed only because such a source did, when every failed source it reads says so, and the run's `metadata.errorRetryable` is `false` when every source failed that way. In telemetry the failure's class is `deterministic`, where it was `unclassified`. The code and the message are the same, and a missing table (`Not found: Table …`) still carries no `retryable`
action: a host that retried such a failure stops: the build fails the same way until the model, the dataset or the connection's location changes
---
