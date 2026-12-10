---
"@malloy-publisher/server": patch
---

Report controls and suggest lists name every given a tile reads, by the name the file binds

**[fix] A report shows a control for each given its tiles read.** A tile whose view reads a given only through a joined source's `where:` now gets a control for it before the tile is compiled, as it already did after; until then, a tile whose reads are not yet known widens the control row to every given the file binds rather than leaving one out. A given renamed on import (`import { H is G }`) now gets its control under the name the file binds it with, and a `suggest { query=… }` over a query that reads it names it in `givenNames`, where before it named nothing.
