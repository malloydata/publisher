---
"@malloy-publisher/server": patch
---

A package's search index takes less memory

The keyword part of a package's search index is now kept as one list of fields per word, where it was one map of words per field. Searches give the same results, in the same order. In a test with made-up text, the keyword part of a package with 5,000 fields went from 17.9 MiB to 2.2 MiB. A server that got 60 medium-sized test packages, published 4 at a time, peaked at about 3,150 MiB, where it was about 3,475 MiB.
