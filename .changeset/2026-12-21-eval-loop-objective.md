---
"@malloy-publisher/server": patch
---

Eval skills: an improve-quality run can work for the first search, not only for right answers

`R begin` and `eval.py optimize` take `--objective`. The default, `answer_quality`, stops as before once every working question is right on every try. With `first_search`, right answers alone do not stop the run while the first search still misses a working question and a search edit can act on it. The objective is set once, when the run begins, and a resume keeps it.
