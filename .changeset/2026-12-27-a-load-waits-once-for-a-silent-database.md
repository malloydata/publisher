---
"@malloy-publisher/server": patch
---

A package with extracts waits once for a database that does not answer

A publish, a reload or a watched start of a package with extracts could wait without end for a database that took the connection and then never answered: a request ended only at the load's limit, with a 504, and a watched start did not finish. Now each read has 30 seconds. After one that got no answer, the package's extracts wait little more for that database, however many of them read it, until it answers again. The answer then says that what the package reads could not be read. In a watched package, that was told before as an extract that the load did not bind.
