---
section: operators
breaking: yes
situation: The input contract that a published version was recorded with cannot be read or used at a load: its file is gone or was replaced, `contractLocationRoots` no longer admits its location, it does not decode, or a type that a model declares has a column that the check cannot declare, such as `json`
before: the version compiled live and unchecked, with the warning `load-contract-unreadable` or `load-input-type-unchecked`, and its queries were answered
after: the version is not loaded, and is never compiled live instead. Requests on it answer 424 `CONTRACT_UNREADABLE`, with the cause in `detail.reason`, or 424 `CONTRACT_LOCATION_NOT_ALLOWED`, and `/status` lists it in `loadErrors`. While the storage does not answer, it is 503 `CONTRACT_UNAVAILABLE`, and the server tries again. A contract that a later release wrote, as after a rollback, stops nothing
action: put the contract file back or send the right one as `contractLocation`, admit its location again, or publish a new version. A reload does not help
check: Before the upgrade, find versions with the warning `load-contract-unreadable` or `load-input-type-unchecked` in `GET /api/v0/status` or in their load findings.
---
