---
"@malloy-publisher/skills": patch
---

A latency run suggests reuse, a new source for a gated one, and what is automated

- `workload_from_logs.py` finds two more kinds of likely automated run: a monitor with some late or missing runs, and a test suite of a dozen questions or more that shares its caller id with everyone. Rows need a `question` for the suite, and for a question only one caller asks. It prints the logged figures with and without them, and says when most of the time is likely automated. `--test-question` and `--not-test-question` take the owner's word. A question one person asks about once a day is no longer called a test.
- `workload_from_logs.py --reuse-windows 600,3600,86400` counts the logged runs, and their time, that would not reach the warehouse if the calling application reused an answer for that long. It counts a run only when every given it names has a logged value.
- When an access gate blocks every table on a source, `simulate`, `R options` and `R end` name the gate's fields and the source's share of the slow runs. The run only suggests a new source with the same gate. `improve-latency.md` has the checklist for the person who writes it, and no script checks that list.
- In a package with an access gate, `simulate --candidate`, `R candidate`, `R predict` and `R measure --confirm` refuse a latency edit that changes the model's code or an access annotation: a person must write it. The dry run also refuses a table the edit adds that needs an import; a table that was there before stays, with a note.
- A rewritten workload line can carry `when_empty`, the query its caller runs when the new source has no row for a key newer than its last build. A replay runs both and counts the time, jobs and bytes of both.
- An unset `freshness_hours` is printed as assumed, and a latency reply leads with the largest saving and labels each number counted, predicted or measured.
