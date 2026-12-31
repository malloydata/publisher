---
section: operators
breaking: yes
situation: A stored secret of a connection cannot be decrypted, because `store.secretsKey` changed or is missing
before: a package that reads the connection does not load. The error names the connection, the field and `store.secretsKey`
after: the package loads, and only the files that read the connection are refused, with the same error: 424 `CONNECTION_SECRET_UNREADABLE`. `loadErrors` in `GET /status` has the same words, also for a version whose compiled models still answer from stored tables
action: set the key that the secrets were stored under, or save the connection's secret again. Do not take a package that loaded for one whose files all answer; look at `loadErrors`
---
