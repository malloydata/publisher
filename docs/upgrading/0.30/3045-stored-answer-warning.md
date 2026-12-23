---
section: operators
breaking: no
situation: A stored answer on which an inherited filter could not be proven
before: counted as a denial only
after: the package warns `materialization-answer-unproven`, and `publisher_query_answer_unproven_total{leg}` counts each query another table or live answered for it, which the denial metrics do not count
action: to have the table read, declare the filtered base as a named source in a file of its own and `import` that file in the one callers query; the base need not be exported. A `#(rollup)` on an unexported source can still be answered live
---
