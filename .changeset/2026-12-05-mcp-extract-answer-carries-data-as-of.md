---
"@malloy-publisher/server": patch
---

execute_query tells an agent how old an extract answer is

**[feature] On an answer that read an extract, MCP `execute_query`'s compact `path.servedBy` carries `dataAsOf`: the oldest `dataAsOf` among the extracts the query read.** The answer is no fresher than that instant. No other answer carries it; the full per-extract list stays on the REST path report (`path.servedBy.extracts[].dataAsOf`). See [docs/ai-agents.md](https://github.com/malloydata/publisher/blob/main/docs/ai-agents.md).
