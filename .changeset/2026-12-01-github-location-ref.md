---
"@malloy-publisher/server": patch
---

A GitHub package location is cloned at the branch or tag it names

A `location` of the form `https://github.com/<owner>/<repo>/tree/<ref>/<path>` is now cloned at `<ref>`. Before, every GitHub location was cloned at the repository's default branch, whatever ref it named, so `tree/v0.18.8/…` served `main`. A location naming the default branch, such as `tree/main/…`, is unaffected. A location naming a ref that does not exist now fails to load, with git's error, instead of silently serving the default branch.

The server's bundled example packages are fetched at the release's own tag, so a release serves the examples it was tested with. See [docs/configuration.md](docs/configuration.md).
