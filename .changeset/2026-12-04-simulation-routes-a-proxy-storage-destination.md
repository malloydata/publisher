---
"@malloy-publisher/server": patch
---

Simulation routes a source stored in a proxy storage destination, as the host would

**[fix] Under simulated materialization, a `storage=` source whose destination is a `publisher` proxy to the host's lake is now routed to its table, as the host would route it.** Before, its served copy did not compile ("Cannot determine dialect for connection …", then every column reported missing), so every such query came back `served_copy_not_served` where the host serves it from storage. That is every `storage=` source under a Credible author's config, where the destination is a proxy. A host declares only DuckLake destinations, so the served copy now compiles against the DuckLake dialect without looking the proxy up. The query is reported served from the table (`mode: simulated`, `measuredOn: live`) and its rows are read live, as for any simulated table. Whether the host has built the table is not knowable locally, and the item's `destination` fact says so. A local DuckLake destination whose catalog no build has created yet routes the same way. A source on one of this server's own connections that names a proxy destination is still answered live, since no host builds it.

**[fix] Two failures the server log named without saying why now carry the compiler's message:** a source whose re-root does not compile in the served copy (`detail`), and a source whose generated build does not compile (`problem`).

**[fix] A `#(materialize)` source whose extension in another folder is also materialized now builds.** For example, `latency/turns.malloy` declares `agent_turns`, and `joined/turn_activity.malloy` declares `turn_activity is agent_turns extend {…}`, both materialized. Before, `agent_turns`' generated build resolved its own file's imports from `joined/` instead of `latency/`, failed with `ENOENT`, and was not built, so every source reading it answered live. The generated build failure logs also now name the file and the line the problem is in (`problemFile`, `problemLine`).
