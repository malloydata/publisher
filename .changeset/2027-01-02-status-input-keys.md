---
"@malloy-publisher/server": patch
---

`GET /status` does less work at each poll on a server with many packages

Each poll hashed the SQL text or the table path of every input again, and looked twice at how the inputs of each version stand. It now hashes each of them once and looks once. What `/status` answers is unchanged.
