---
"@malloy-publisher/server": patch
---

A run keeps the copy of an extract whose table is away

**[fix] A full materialization run no longer drops the copy of an extract that it cannot build now.** Where the server started while a table that an extract reads was missing, a run ended as a success without building the extract, and its readers then got 409 `EXTRACT_REFUSED`. The notes of 0.31.0 list this as a known problem. It mostly concerned versions published before 0.30.1, and extracts over a SQL text (`connection.sql(...)`).

- The run now fails for that extract, with the reason, and its readers are answered from the copy that it has. The run builds the other extracts and tables as before.
- The package warns of it from the start (`extract-refused`).
- The next run after the table is back builds the extract. No reload is needed.

A run that ended as a success with nothing built can therefore now end as `FAILED`. An extract that the package no longer declares still loses its copy, and one that is refused for good is not built, as before.

A stored table whose version has no input contract is no longer said to need a new version while its database could not be read: the message says to try again.
