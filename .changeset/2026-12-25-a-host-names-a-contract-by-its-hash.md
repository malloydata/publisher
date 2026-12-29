---
"@malloy-publisher/server": patch
---

A host names a version's input contract by its hash, also at a signed link

`contractHash`, the sha256 of the contract file's bytes, is now checked on a publish, manifest bind and reload that names a `contractLocation`. A server reads the file once and keeps it, and one that has it reads nothing. `contractLocation` may also be a signed `https://` link, under an `https://` root of `contractLocationRoots`, always with `contractHash`. `GET …/versions/{versionId}/contract` answers `contractFile`, the exact text to store, with its `contractHash` and `capturedAt`; its 404 lists in `missingInputs` what keeps the version from having a whole contract. A location that cannot be read now answers 503 `CONTRACT_UNAVAILABLE`, and `detail.reason` says what was wrong.

The new setting `inputs.policy` is for a server behind a host. With `host`, a break against a contract that the server captured itself is only reported. With `require`, queries on a host's version also answer 424 `CONTRACT_REQUIRED` until its host has named the contract. The default is `standalone`.

**Two things change under every policy.** A source with an access rule is refused with 409 `SOURCE_REFUSED` when its input breaks the contract, also with `refuseOnDrift` off, which until now refused nothing. And a named contract in a later `formatVersion` than the server reads answers 424 `CONTRACT_UNREADABLE`, where the version was served live before. See [docs/inputs.md](https://github.com/malloydata/publisher/blob/main/docs/inputs.md#2-contracts).
