---
"@malloy-publisher/server": patch
---

A published version whose `.sql()` source cannot be read fails its load, and the next request tries again

**[fix] A refused login, a removed connection or a connection moved to another database type no longer leaves a model file refused.** When a published version loads with no copy already serving, as after a restart, a file whose schema read fails should fail the load, so that the next request tries again. That held for a `.table()` source but not for a `.sql()` one: its file was refused with `MODEL_REFUSED`, as if its text were wrong, and stayed refused after the connection worked again. Both kinds of source now behave the same.

**A version whose `.sql()` source cannot be read, or whose SQL is itself wrong, now fails its load, where before only that file was refused and the rest of the version served.** Malloy reports both cases alike, so Publisher cannot tell them apart. A version with a complete input contract reads the schema from the contract, so a refused login or wrong SQL does not fail its load unless `refuseOnDrift` is off. Publishing follows the same rule: a publish with `strict=false`, or one a host places without a contract, answers 424 and registers nothing when a `.sql()` source cannot be read, as it already did for a missing `.table()` table. Before, it was accepted with that file refused. **What to do:** fix the connection, and the next request loads the version. If the SQL is wrong, publish a corrected version. See [docs/inputs.md](docs/inputs.md#5-serving-and-refusal).
