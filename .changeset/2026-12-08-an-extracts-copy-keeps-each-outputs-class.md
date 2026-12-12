---
"@malloy-publisher/server": patch
---

An extract's copy keeps each output's class, so a `#(carries)` over it loads

Each output of an `#(extract)` copy now carries exactly one `#(classification)`, the class a live query gives it. That is its own class if it declares one, else the class it inherits, else the class of the fields it reads. Before, an aggregate output such as `aggregate: total is birds` carried no class, so a `#(carries)` on the source refused the load. An output that declared a class over an inherited one carried both, which counted as malformed.

A class written on a query output now replaces the one it inherits, live as well as on the copy. Before, the two were read as two annotations, and the output was reported malformed. The stored table of a `#@ persist` or `#(materialize)` source keeps one class per column the same way, so a source whose output declares its own class is answered from its table rather than live.

An extract whose query has too few lines for its outputs' classes now fails the load, and an extract output that is a plain copy declared below the class it copies also carries that class; a changeset of its own describes each break.
