---
section: authors
breaking: yes
situation: From 0.30.1, an `#(extract)` whose build does not match its live query ([what to do](#an-extract-that-does-not-match-its-live-query))
before: the extract is built, and queries on it answer from its copy
after: the package loads and the rest of it serves, but that extract is refused: an `extract-refused` warning names it, it is not built, no copy of it is read, and queries on it answer 409 `SOURCE_REFUSED`. An extract that copies it is refused with it
action: make the change its warning names, publish a new version and build it
check: In the same `--check` output, an `extract-refused` warning with the code `extract-invalid` or `extract-caller-dependent` is an extract that does not match its live query.
rollback: On 0.29.x and 0.30.0 an [extract that does not match its live query](#an-extract-that-does-not-match-its-live-query) is built and read again, with no warning. Make the same change before you roll back.
---

### An extract that does not match its live query

This comes with 0.30.1, for everyone on 0.30.0 or earlier. Each load now compares the SQL of an extract's build
with the SQL of its live query, and refuses an extract whose two differ.

**What you see.** The package loads and the rest of it serves. An `extract-refused` warning names the extract and
what to change. Queries on that extract answer 409 `SOURCE_REFUSED`. An extract that copies a refused one is refused
with it.

**What to do.** Make the change the warning names, publish a new version and build it. The 409 ends then, not before.

**What does not change.** Every other extract keeps its text, its address and its rows, and none is built again
because of this.

**The comparison is of SQL, not of rows.** Two queries written in two ways that return the same rows do not match.

**While an extract could not be compared,** as when its database is down, it is not built. Queries on it answer from
its copy, or 503 `BUILD_PLAN_REFRESHING` with `Retry-After` where the comparison has to come first. The server compares
it again by itself. To compare it at once, load the package again with `?reload=true`. This also works on a published
version, although the answer says `unchanged`.
