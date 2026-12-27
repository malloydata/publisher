---
"@malloy-publisher/server": minor
---

A stored build's staging table is named for its generation

**[breaking]** **Operators:** a stored build writes its staging table as `<name>_<address, 8 characters>g<generation, 3 base-36 characters>` (0.27.x: `<name>_<address, 12 characters>`), the same 13 characters, so no table name Publisher chose changes length. A staging table a crash left for one generation is never the one the next generation writes. A tool that recognizes Publisher's staging tables by their name needs the new pattern; Publisher still drops a leftover under the old one.
