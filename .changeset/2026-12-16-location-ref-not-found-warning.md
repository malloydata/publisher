---
"@malloy-publisher/server": patch
---

A GitHub `/tree/<ref>` that is no branch or tag warns on the package

**[new] A package whose GitHub location names a `/tree/<ref>` the repository has no branch or tag for (a commit SHA, a deleted branch, a typo) now says so in its `warnings`, with code `location-ref-not-found` (#2225).** Such a location has been cloned at the repository's default branch since refs were honored, with a warning in the server log only, so the package's owner could not see that it was served from somewhere other than the ref they named. The version now records the branch it was cloned at in its `gitRef` (the ref named, or the default branch it fell back to), which `GET …/versions` already returned as a reserved, always-null field, and the warning is read from it on every load: a later boot that restores the version from the store warns too, not only the boot that cloned it.

**Who is affected:** owners of packages published from a GitHub `/tree/<ref>` location. **What to do:** name a branch or a tag in the location, or drop the `/tree/` segment to serve the default branch. A version published before 0.27.0 has no `gitRef` and does not warn until it is published again. See [docs/configuration.md](https://github.com/malloydata/publisher/blob/main/docs/configuration.md) and [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| `warnings` of a package (`GET …/packages/{pkg}`) whose version was published from a GitHub `/tree/<ref>` location whose ref is no branch or tag of the repository | Nothing; the version was served from the default branch, and only the server log warned | A `warnings` entry with code `location-ref-not-found`, on every load of the version (#2225) | Name a branch or a tag in the location, or drop the `/tree/` segment. A version published before 0.27.0 has no `gitRef` and never warns, even after a reload or a republish of the same content: publish a new version to have its ref checked |
| `gitRef` of a version (`GET …/versions`) published from a GitHub `/tree/<ref>` location | Always `null` (reserved) | The branch or tag it was cloned at: the ref named, or the default branch it fell back to. Still `null` for any other location, and for a version published before 0.27.0 (#2225) | Nothing |
