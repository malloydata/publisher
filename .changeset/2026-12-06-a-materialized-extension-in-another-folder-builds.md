---
"@malloy-publisher/server": patch
---

A `#(materialize)` source whose extension in another folder is also materialized now builds

**[fix] A `#(materialize)` source whose extension in another folder is also materialized now builds.** For example, `latency/turns.malloy` declares `agent_turns`, and `joined/turn_activity.malloy` declares `turn_activity is agent_turns extend {…}`, both materialized. Before, `agent_turns`' generated build resolved its own file's imports from `joined/` instead of `latency/`, failed with `ENOENT`, and was not built, so every source reading it answered live. **What to do:** nothing.

**[fix] Two failures the server log named without saying why now carry the compiler's message:** a source whose re-root does not compile in the served copy (`detail`), and a source whose generated build does not compile (`problem`, with `problemFile` and `problemLine`, the file and the line number the problem is at). **What to do:** nothing.
