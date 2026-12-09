---
"@malloy-publisher/server": minor
---

`#(agent-hidden)` has no effect: a marked source is visible to agents and retrieval

**[breaking] `#(agent-hidden)` and `##(agent-hidden)` are ignored.** A source marked `#(agent-hidden)`, or declared in a model file marked `##(agent-hidden)`, now appears in `get_context`, retrieval and the agent catalog exactly like an unmarked source, and its fields get their own cards. The mark still parses, its placement is still checked, and every note on it, in every spelling, warns `deprecated-agent-hidden`, with a message saying it has no effect and is ignored. A mark where it does not attach (a field, a query's output) still warns `agent-hidden-invalid`.

**[deprecated] The entities API's `agentHidden` is always `false`.** It stays on every source in `GET …/entities` (and the v1 spec) for compatibility, is marked deprecated, and is removed no earlier than 0.24.0.

| Before | Now | What to do |
|---|---|---|
| `#(agent-hidden)` on a source kept it out of `get_context`, retrieval and the agent catalog; the source stayed queryable by name | Ignored, warns `deprecated-agent-hidden` | Remove the mark. To keep a source from agents, leave it out of the package's `index.malloy` `export { … }` ([docs/discovery-and-access.md](docs/discovery-and-access.md)); a curated-out source is not queryable by name either |
| `##(agent-hidden)` on a model file did the same for each source the file declares | Ignored, warns `deprecated-agent-hidden` | As above |
| Entities `agentHidden: true` on a marked source | `agentHidden: false` on every source; deprecated | Stop reading it; it is removed no earlier than 0.24.0 |
