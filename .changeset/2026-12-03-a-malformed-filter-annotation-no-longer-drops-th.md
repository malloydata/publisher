---
"@malloy-publisher/server": patch
---

A malformed `#(filter)` annotation no longer drops the well-formed filters beside it

**[fix] One malformed `#(filter)` annotation on a source no longer turns off every filter on it (pre-existing, 0.18.10 and earlier).** The notes were parsed together and the first bad one threw, so the source got no filters at all: required filters stopped being required, supplied filter values were ignored, and queries answered unfiltered, with no error and nothing in `Package.warnings`. Now each note is parsed on its own:

- **A malformed note is dropped alone** and the source's well-formed filters still apply. The package carries a `filter-unparseable`, `filter-unknown-key` or `filter-invalid` warning naming the note (`warn`).
- **A malformed note that is `required` or `implicit`**, including one that misspells the flag (`requried`, `implict`) or gives it a value that is not false (`required=true`), makes the source answer no query until it is fixed: each query is refused with the same 400 a missing required value gets (`required_filter`), saying which filter cannot be applied, and a second `filter-invalid` warning, an `error`, says so. Answering without a filter the author declared required is what this fix stops; an `implicit` filter is set by infrastructure such as row-level security, whose value would otherwise match no filter and restrict nothing.
- **A `#(filter)` written between `source:` and the source's name** is filed by Malloy where filters are not read, so it still does not apply; the package now carries a `filter-invalid` warning for it. Move the note above the `source:` statement.

**Who is affected:** a package whose source has a malformed `#(filter)` beside well-formed ones. Its queries now apply the well-formed filters, so a query that omits a required filter's value answers 400 where it answered unfiltered. A source whose required or implicit filter itself is malformed answers 400 to every query until the annotation is fixed. Check `Package.warnings` for `filter-unparseable`, `filter-unknown-key` and `filter-invalid` after upgrading.

Covers #2208
