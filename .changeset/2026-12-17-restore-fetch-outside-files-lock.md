---
"@malloy-publisher/server": patch
---

A version whose files are fetched again no longer holds up a delete or a publish of it while it downloads

**[fix] A lazy load that finds a version's folder missing fetches it again holding no lock.** Until now it held the folder's lock for the whole download, so a delete of that version, or a publish placing it, waited for the download to finish or time out. The download now runs first, and only the placement takes the folder's lock, re-checking there that the version still wants what was fetched: a version deleted meanwhile places nothing and answers 404, as it did when the delete won the lock; a folder placed meanwhile is kept and the download discarded. A load of a version whose folder is in place takes the folder's lock no longer. **Who is affected:** servers whose version folders can go missing (a fresh disk, a replica restored from the store alone). **What to do:** nothing.
