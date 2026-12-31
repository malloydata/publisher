---
section: clients
breaking: no
situation: A build whose query reads a BigQuery dataset that is not in the location the job ran in (`Not found: Dataset … was not found in location …`)
before: a table's failure carries no `retryable`, and an `#(extract)`'s carries `retryable: true`. A run with such an extract among its failures had `metadata.errorRetryable: true`, and a scheduled one was fired once more
after: both carry `retryable: false`. So does a source that failed only because such a source did, when every failed source it reads says so. The run's `metadata.errorRetryable` no longer counts such a failure as one a retry could help: it is `true` only when another failure is retryable, `false` when every failure is one that a retry cannot help, and absent otherwise. So a run with such an extract goes from `true` to `false` or to absent unless another failure is retryable, and a run of such tables beside failures that a retry cannot help goes from absent to `false`. A scheduled run is fired once more only on `true`, so one that lost it is not fired again until its next time. In telemetry the failure's class is `deterministic`, where it was `unclassified` for a table and `transient` for an extract. The code and the message are the same. A missing table (`Not found: Table …`) is as before: no `retryable` for a table, `true` for an extract
action: a host that retried such a failure stops: the build fails the same way until the model, the dataset or the connection's location changes
---
