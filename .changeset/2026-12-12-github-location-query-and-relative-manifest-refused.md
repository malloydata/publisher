---
"@malloy-publisher/server": minor
---

A GitHub package location with a `?` query, and a relative `manifestLocation` on an unversioned PATCH, are refused

**Who is affected:** callers that publish a package, or configure one, from a GitHub URL with a `?` query (`https://github.com/<owner>/<repo>/tree/<ref>?…`), and callers that PATCH an unversioned package with a relative-path `manifestLocation` that names a file under the server's working directory.

**Before:** a GitHub location's query was not refused. It stayed in the ref, the repository or the package name, so a location ending `…/tree/<ref>?…` (no directory after the ref) named a ref no repository has and was cloned at the default branch, with a warning, and the publish answered 2xx. A PATCH of an unversioned package read a relative `manifestLocation` against the server's working directory and bound it when the file was there.

**Now:** a publish answers `400` (`A GitHub package location takes no query`), and a configured package with such a location fails to load, only that package. An unversioned PATCH holds `manifestLocation` to the form a version's routes already require: `gs://`, `s3://`, `https://`, `file://` or an absolute path, else `400`.

**Migrate:** write the branch or tag as `…/tree/<ref>` with no query, and give `manifestLocation` as an absolute path or a URI.
