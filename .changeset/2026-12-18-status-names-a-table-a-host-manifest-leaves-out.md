---
"@malloy-publisher/server": patch
---

`/status` names a stored table a host's bound manifest leaves out

**[new] A version bound to a host's manifest reports `load-table-entry-missing` on `/status` `inputFindings` for each stored table its build plan holds that the manifest binds no table for.** Before, such a source answered by its `freshness.fallback` (live, or refused under `refuse`), and the miss showed only as an `awaiting_build` serve verdict on the package's own status read. The finding is a warning and refuses nothing. Its `message` and `why` name nothing, as every `/status` finding's; the new host-only field `manifestEntry` (`x-audience: host`) names the source, its `sourceEntityId` and its connection. It clears once a bound manifest binds a table for it. A standalone server, whose run store binds what it has built, never reports it. See [docs/inputs.md](docs/inputs.md#appendix-a-codes-and-warnings).
