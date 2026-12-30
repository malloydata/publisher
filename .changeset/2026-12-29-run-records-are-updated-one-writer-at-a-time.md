---
"@malloy-publisher/server": patch
---

The cleanup of renamed tables no longer overwrites what another run records meanwhile (#3210)

After it drops the tables that a renamed source left behind, the cleanup updates the records of the package's runs. For a package with no version it wrote them back as they were before the drops. It now reads each record again first, and changes only its own part.
