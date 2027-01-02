---
"@malloy-publisher/server": patch
---

An extract is built in the run that builds its stored source

**[fix] An `#(extract)` over a stored table that has a maximum age is built in the same run as that table.** A table has one when its source says `freshness.max` or `freshness.window`, or takes the window of `materialization.freshness.window` in `publisher.json`: a window without a `freshness.max` is a maximum age of twice the window. Before, the extract's build failed in every run that built the table (`no stored table answers its query (served: served_copy_stale)`). On a standalone server the extract then answered 409 `load-table-unbuilt` until a run that kept the table. With a `materialization.schedule`, whose runs build every table again, it answered 409 after each of them. No answer held wrong rows.

**What to do:** nothing with a schedule: the next run builds the extract. Without one, start a run of the package if such an extract answers 409. If a run takes longer than the table's maximum age before it reaches the extract, the extract still fails in it: give the table a longer one.

Also in 0.32.9.
