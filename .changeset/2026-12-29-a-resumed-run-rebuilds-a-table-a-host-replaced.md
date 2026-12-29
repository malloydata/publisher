---
"@malloy-publisher/server": patch
---

A run resumed after a restart builds a table again when another build has replaced it (#3210)

A resumed run keeps the tables that it had already built. It recognized them by the definition and the build number in the table's mark, which a host's own build of the same table can share, and then reported the earlier build's time for the newer rows. It now also checks who built the table and when, and builds it again if that is not its own build.
