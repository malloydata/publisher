---
"@malloy-publisher/server": patch
---

The built-in logs package has a page that shows what the server did

With `--logs-enabled`, open `/environments/logs/packages/logs/index.html` on the REST port. It lists the MCP tool calls the server answered, newest first: when, the tool, the caller, how long it took, and how it ended. Click a call to see what it asked for, in plain form: a `get_context` call's search targets (type, text and example values) and scopes, or an `execute_query` call's Malloy and model. Below that are the queries the call ran, with each one's source, time, where it was answered from and error code. A Summary page counts calls by tool and queries by source, and lists the slowest calls.

`logs.malloy` gains the views the page reads: `tool_calls` `call_list`, `call_detail` and `slowest`, and `queries` `for_call`. The stored tables are unchanged. See [docs/local-state.md](docs/local-state.md#the-logs-store).
