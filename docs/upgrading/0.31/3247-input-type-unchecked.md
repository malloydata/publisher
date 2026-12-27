---
section: clients
breaking: yes
situation: You read the finding `load-input-type-unchecked`: a type that a model declares for an input has a column that the check cannot declare, such as `json`
before: the finding was in the version's `inputFindings` and in `/status`, and in the 424 `INPUTS_REFUSED` of a capture load
after: it is never sent. A version whose recorded contract has such a type is not loaded: requests on it answer 424 `CONTRACT_UNREADABLE`, and `/status` lists it in `loadErrors`
action: branch on `CONTRACT_UNREADABLE` in place of the finding. Take the column out of the declared type, or cast it, and publish a new version
---
