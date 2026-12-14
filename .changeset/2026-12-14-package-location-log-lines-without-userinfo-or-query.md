---
"@malloy-publisher/server": patch
---

A package location's userinfo, query and fragment stay out of download and clone log lines

The log line that starts a GitHub, GCS or S3 package download, the line that fails it, the watch-mode warnings and the load's "Invalid package path" error named the location as written, so a GitHub location with a token in its userinfo (`https://<token>@github.com/…`) printed the token. A location is now named as the URL parser reads it, without userinfo, query or fragment (a GitHub location keeps its `/tree/<ref>`), and a logged `location` or `manifestLocation` field is cut the same way. A location that is not an `http(s)` URL is named as written. The extract refusals that name a URL use the same cut.

If you ran a release with a token in a package location, rotate the token: the log lines it appeared in are not rewritten.
