---
"@malloy-publisher/server": patch
---

Problem messages in the model and report lists are redacted like other messages

`GET …/models`, `GET …/entities`, `GET …/reports`, one report's own answer and the MCP tools `list_reports` and `show_report` redact the message of a file that does not compile, as the other answers do. So do the package's warnings, the report of its search index, and a search's warning that quotes a message.
