---
"@malloy-publisher/server": patch
---

An extract's copy keeps each output's class, so a `#(carries)` over it loads

Each output of an `#(extract)` copy now carries exactly one `#(classification)`, the class a live query gives it. That is its own class if it declares one, else the class it inherits, else the class of the fields it reads. Before, an aggregate output such as `aggregate: total is birds` carried no class, so a `#(carries)` on the source refused the load. An output that declared a class over an inherited one carried both, which counted as malformed.

A class written on a query output now replaces the one it inherits, live as well as on the copy. Before, the two were read as two annotations, and the output was reported malformed. The stored table of a `#@ persist` or `#(materialize)` source keeps one class per column the same way, so a source whose output declares its own class is answered from its table rather than live.

The copy writes each output's notes on lines of the query's own text, one line break per note. When the query has too few lines for them and they include a class, the load now fails with `extract-notes-no-room`, naming the extract and how many lines it needs. Before, the copy was read without its notes, so its classes were silently dropped. See [docs/extracts.md](docs/extracts.md#findings).
