---
section: clients
breaking: no
situation: A build whose query reads a BigQuery dataset that is not in the location the job ran in (`Not found: Dataset … was not found in location …`)
before: a table's failure carries no `retryable`, and an `#(extract)`'s carries `retryable: true`. A scheduled run whose failures included such an extract was fired once more
after: both carry `retryable: false`. So does a source that failed only because such a source did, when every failed source it reads says so. The run's `metadata.errorRetryable` is `false` when every failure is of this kind, where it was absent, or `true` when one of them was an extract; a scheduled run that failed so is not fired again until its next time. In telemetry the failure's class is `deterministic`, where it was `unclassified`. The code and the message are the same. A missing table (`Not found: Table …`) is as before: no `retryable` for a table, `true` for an extract
action: a host that retried such a failure stops: the build fails the same way until the model, the dataset or the connection's location changes
---
