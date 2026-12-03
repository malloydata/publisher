---
"@malloy-publisher/server": patch
---

A GitHub package location is cloned at the branch or tag it names

A `location` of the form `https://github.com/<owner>/<repo>/tree/<ref>/<path>` is now cloned at `<ref>`. Before, every GitHub location was cloned at the repository's default branch, whatever ref it named, so `tree/v0.18.8/…` served `main`. A `<ref>` that is not a branch or a tag of the repository, such as a commit SHA, a deleted branch, or `tree/main` on a repository whose default branch is `master`, is still cloned at the default branch, as before, and the server logs a warning naming it.

The server's bundled example packages are fetched at the release's own tag, so a release serves the examples it was tested with. See [docs/configuration.md](docs/configuration.md).
