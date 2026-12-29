---
"@malloy-publisher/server": patch
---

A compile check ends when a database does not answer

A compile check that had to read a table's columns from a database that never answers did not end. In a package edited in place, every later check and reload of that package waited behind it. Now each read of a check of a file, or of text to append, has 30 seconds, and one that the check gave up is an error. A check of a whole package still ends at the load's own limit, with a 504 `PACKAGE_LOAD_TIMEOUT` after about 4.5 to 5 minutes. An extract that could not be checked because its database did not answer is a warning with the code `extract-origin-unreachable`; before, nothing said so.
