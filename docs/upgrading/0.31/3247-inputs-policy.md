---
section: operators
breaking: no
situation: A server behind a host that names the contracts of its versions
before: a break refuses the sources that read the input, whoever captured the contract
after: the same by default, while `refuseOnDrift` is on. With `inputs.policy` `host`, a break against a contract that the server captured itself is only reported, except for a source with an access rule. With `require`, queries on a host's version also answer 424 `CONTRACT_REQUIRED` until the host has named its contract
action: set `PUBLISHER_INPUTS_POLICY=host` on each such server
---
