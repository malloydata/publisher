---
section: clients
breaking: yes
situation: `GET …/versions/{versionId}/contract`, or a reload with `strict=true`, of a published version whose stored contract has a text that a publish would not accept
before: the contract is answered
after: the route answers 404, and the reload 400. The version goes on answering queries
action: publish the package as a new version. If that is refused, its answer says what to change. Store the new contract
---
