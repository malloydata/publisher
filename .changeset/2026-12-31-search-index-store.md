---
"@malloy-publisher/server": patch
---

The search index is kept in a file of its own, and a change of embedding address is noticed (#3553)

What `get_context` searches is now stored in `publisher.db.derived`, beside `publisher.db`: the vectors, the values read for `#(index)` dimensions, and the source summaries. Each row is found by everything it was made from.

- **Another embedding address, or another provider, embeds again.** Before, two servers that gave different models one name had their vectors mixed, and the ranking was wrong with no sign of it.
- **Putting a change back costs nothing.** An edited doc, or another model, no longer writes over the vectors that were there. A vector that no build wanted for 30 days is deleted.
- **A text that several fields share is embedded once.**
- **Damage to this file cannot stop the server.** It is made again, with one warning and a count in the new `publisher_derived_store_faults_total{fault}`.

Upgrade cost: the first build of each package's index embeds its texts, writes its summaries and reads its `#(index)` dimensions once more. `publisher.db.derived` holds values read from your databases: keep it out of git and out of copies that you share.
