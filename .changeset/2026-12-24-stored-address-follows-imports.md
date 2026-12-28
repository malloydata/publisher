---
"@malloy-publisher/server": patch
---

A stored table's address follows an imported name to the file that declares it

A stored table's content address is made from the text that defines the table: its own declaration
and every definition that declaration reads. An imported name is now followed the way Malloy
resolves it: through a file's `export { … }`, over any number of files, and through renames. It is
followed whatever characters are in a file's name or in a folder above the package, and from an
import with a comment inside it. The address now also holds the givens that another given's default
reads. Where two sources or two givens share a name, it holds which one each name stands for.

**[breaking] Some tables are rebuilt once.** A stored table gets a new address (or its first, if it had none),
and is answered live until its next build, if its definition:

- reaches a source through a file that re-exports it;
- reaches a source through a file name, or a folder above the package, that holds a space, an accent
  or a similar character;
- reads two sources, or two givens, that share a name, or several givens of which one is imported
  under another name;
- reads an imported `query:` whose source name its own file gives to another source;
- reads a given whose default reads another given.

With `freshness.fallback="refuse"` such a source refuses until that build instead of answering live.
Every other stored table keeps its address and its rows.

**A definition that reads a name no import resolves has no address.** No table is built for it
(`address_unresolved`), and it is answered live.

**[breaking] An extract is compared with its live query.** Each load now compares the SQL of an
extract's build with the SQL of its live query. An extract whose two differ is refused alone: the
package loads with an `extract-refused` warning that says what to change (`extract-invalid` or
`extract-caller-dependent`), the extract is not built, its readers answer 409 `SOURCE_REFUSED`, an
extract that copies it is refused with it, and the rest of the package serves. Make the change the
warning names, publish a new version and build it. No other extract changes: each keeps its address
and its copy.

To see which extracts are refused, run the new version in
[check mode](docs/configuration.md#check-mode-for-ci) over your config, or read the package's warnings.

**An extract that could not be compared is not built**, as while its database is down. Its readers get
its copy, or a 503 `BUILD_PLAN_REFRESHING` with `Retry-After` where the comparison has to come first.
The server compares it again by itself until it could; a reload compares it at once.
