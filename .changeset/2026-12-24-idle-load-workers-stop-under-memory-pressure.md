---
"@malloy-publisher/server": patch
---

A server refusing queries for memory stops its idle package-load workers

With `memory.maxBytes` set, a server past its high-water mark refuses queries and package loads until its memory falls to the low-water mark. The threads that load packages kept their memory all that time, though the loads they exist for were being refused, and with several of them a server could go on refusing for minutes. It now stops the ones with nothing to do each time it gives memory back, and starts one again for the next load. That load takes longer, about a second more for a large package in our test, and it may read the columns of its tables from the database again, because the stopped thread was what remembered them. There is nothing to set.
