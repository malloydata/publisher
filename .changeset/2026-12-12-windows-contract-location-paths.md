---
"@malloy-publisher/server": patch
---

On Windows, a `contractLocation` can be a local path

A version's `contractLocation` on a Windows server was refused whenever it was a local path, because every Windows path holds a backslash, and a `contractLocationRoots` root could not be a Windows path at all. A local `contractLocation` is now a path as the server's platform reads it (`C:\contracts\v1.json`, or a `file://` URL of one), still refused through a `..` or `.` segment or a symlink that leads out of its root, and `contractLocationRoots` takes a drive path such as `C:\contracts`. On Windows a segment that ends in a dot or a space is refused too, and a location is inside its root only with the root's case. A `gs://` or `s3://` location is checked as before: no percent-encoding, backslash or empty segment. On Linux and macOS a local path may now hold a literal `%` or `\`, which name a file of that name, still held inside its root; before, they were refused. See [docs/inputs.md](https://github.com/malloydata/publisher/blob/main/docs/inputs.md) and [docs/configuration.md](https://github.com/malloydata/publisher/blob/main/docs/configuration.md).
