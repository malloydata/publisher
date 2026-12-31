---
"@malloy-publisher/server": patch
---

A Trino connection whose server URL has a path and whose port is set apart reaches its coordinator

**Who is affected:** a `trino` connection whose `server` names a path (a gateway that routes to a cluster by prefix, `https://gw.internal/clusterA`) and that sets `port` separately. The port was appended after the path (`https://gw.internal/clusterA:8443`), so no request reached the coordinator. It now goes in the URL's authority, before the path (`https://gw.internal:8443/clusterA`), for live queries and extracts alike. A server with no path keeps its URL exactly as before.
