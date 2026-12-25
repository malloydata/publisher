---
"@malloy-publisher/server": patch
---

A BigQuery build that a crash interrupted is cleaned up in a project with a long job history

After a server is killed during a build, the next load finds the statement it left running, cancels it, and resumes a standalone run. On BigQuery that lookup read the project's whole job history (180 days). A connection whose `maximumBytesBilled` was smaller than that read had the lookup refused, so the run stayed `FAILED` and was never resumed. The lookup now reads only the jobs created since a day before the run, and at most the last 7 days. If it still fails, the warning in the log gives BigQuery's reason. The connection's account needs `bigquery.jobs.listAll`, as before; [docs/local-state.md](docs/local-state.md) now says so.
