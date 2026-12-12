---
"@malloy-publisher/server": minor
---

An extract whose query has no room for its outputs' classes fails the load

**[breaking] A package with an `#(extract)` whose query is too short to carry its outputs' classes no longer loads.** It fails with `extract-notes-no-room`, naming the extract and how many lines its query needs. The copy writes each output's notes on lines of the query's own text, one line break per note, so no later line in the file moves. Before, when the query had too few lines, the copy was read without its notes, and its outputs' `#(classification)` classes were silently dropped: a `#(carries)` over it, and every report of the package's classes, read the copy as unclassified.

**Who is affected:** a package with an extract written on one line, or on fewer lines than it has classified outputs, such as `source: obs_short is obs -> { group_by: st; aggregate: total is birds }` where `st` or `birds` carries a class. A view target called at the head of a definition in its own file (`source: x is s -> v …`) is affected too, since that call has one line.

**What to do:** spread the extract's query over at least the number of lines the error names, for example one output per line:

```malloy
#(extract) into="credible.obs_short"
source: obs_short is obs -> {
  group_by: st
  aggregate: total is birds
}
```

For a view target, make the call that starts `<source> -> <view>` from a file that imports the view's file whole. See [docs/extracts.md](docs/extracts.md#findings).
