---
"@malloy-publisher/server": minor
---

BREAKING: an unbuilt extract answers 409 `EXTRACT_AWAITING_BUILD`, and an extract's entry names its place in `destination`

**[breaking] The 409 a reader of an extract with no generation bound gets is now `reason: EXTRACT_AWAITING_BUILD`, renamed from `EXTRACT_NOT_BUILT`.** A client or router that retries or routes on the old code must match the new one. The message is unchanged.

**[breaking] `ExtractStatus.state` `not_built` is now `awaiting_build`**, the word a stored table's serve verdict already uses for "nothing bound yet". The other states (`bound`, `refused`, `expired`) are unchanged.

**[breaking] An extract's manifest entry and its `ExtractStatus` name the storage destination in `destination`, renamed from `storageDestinationName`.** The value is unchanged: the name of the storage destination over the target connection's catalog, the same field name the build instruction already uses. For this release only, an extract's entry that still names its destination in `storageDestinationName` is accepted on input and bound as if it named it in `destination`. Publisher writes only `destination`, and the old name stops being read in the next release. `storageDestinationName` stays on `ManifestEntry` as a retained field, for an earlier release's storage entry, which is never bound. An extract's plan entry still reports its target's kind in `origin`; its `extract` block is what marks it as an extract.

**Who is affected:** a control plane that builds, binds or reports extracts. **What to do:** read and echo `destination` on extract entries (a host that still sends `storageDestinationName` keeps working for this release), read `awaiting_build`, and match `EXTRACT_AWAITING_BUILD`, all in the same upgrade. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md).
