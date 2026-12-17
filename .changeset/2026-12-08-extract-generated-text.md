---
"@malloy-publisher/server": patch
---

An extract whose outputs carry a multi-line `#|` note loads, and a window calculation's unconstrained numeric names the calculation

A hand-written `#(extract)` is re-rooted on its stored copy at load, its outputs carrying the notes they carry live. A block note (`#|…|#`) was written into that text without the `|#` that closes it, so the rest of the file read as the note and the load failed with "Missing '}' at EOF". It showed when the note was on an output of the query's last stage (a note in an earlier stage is not an output's), and on an extract read by another extract. The note is now written with its own closer at the start of a line and its body indented under it, so no body text can close it early or be read as anything but the note, and it reads back as written.

On Postgres, a `calculate:` output over a numeric (`lead(x)` over a `numeric(20,6)`) is still refused `extract-numeric-unconstrained`, since Postgres returns a bare `numeric` from any window function, but the finding now names the window functions it calls (also inside another expression, as in `round(lead(x), 2)` or `lead(x) - lag(x)`) and its fix casts the whole calculation's result: `(lead(x) { … })::"numeric(38,9)"`, with the scale to pick.
