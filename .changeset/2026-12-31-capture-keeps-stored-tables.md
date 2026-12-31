---
"@malloy-publisher/server": patch
---

A stored source keeps its table through a short database fault while its version waits for another input

A version that was accepted with `strict=false` is captured again while an input that it could not read is awaited. If the column types of another table could not be read in that same capture, a stored source over that table answered live, or was refused with `freshness.fallback=refuse`, until a later capture read them. Now what cannot be read at that moment counts as it was last read, and the awaited file still begins to answer. The version has no whole contract until all of it is read, and the input is in `missingInputs` until then.

While such a version waits, a connection whose settings were corrected counts from the next capture on. Before, that was only once the awaited input could be read, or after a restart. A table that changed meanwhile counts once the version answers more. Before, a restart alone could be enough. Until then what reads the change is refused, as with a whole contract.
