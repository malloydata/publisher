---
"@malloy-publisher/cli": patch
"@malloy-publisher/create-malloy-package": patch
"@malloy-publisher/server": patch
---

A package location's token stays out of log lines, flags read `--flag=value`, and `malloy-pub materialize --wait` counts the extracts it built

- The log lines that start or fail a GitHub, GCS or S3 package download, the watch-mode warnings and the "Invalid package path" error printed the location as written. A GitHub location with a token in it (`https://<token>@github.com/…`) printed the token. They now leave out the userinfo, query and fragment. **If you ran an earlier release with a token in a package location, rotate the token:** the old log lines are not rewritten.
- A flag that takes a value reads `--flag=value` as well as `--flag value`. Before, `--port=4001` was skipped with a warning. The scaffolder reads the joined form too, for a workspace whose start script pins a server that does (0.26.0 or later); below that it still treats `--host=<addr>` as dropped and warns.
- `malloy-pub materialize --wait` on a package of extracts printed `materializes nothing` after a run that built them. It now says how many extracts the run built, and a run's built count leaves out entries it only carried forward.
