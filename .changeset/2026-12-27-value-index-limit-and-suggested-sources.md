---
"@malloy-publisher/skills": patch
---

The skills say how many values a local index holds, and a latency run predicts the sources it suggests

- `malloy-document` says to count a field's values before tagging it `#(index)`: a local index keeps at most 5,000 per dimension, and a search for one it left out returns a wrong near match or nothing. Over the limit, tag the name on the fact source, index a slice with a given, or raise `retrieval.fcj.valueCap`.
- `eval-diagnose` and `eval-improve` check whether the index left a value out when a question misses a stored value.
- `improve-latency` runs `simulate --tables` on each new source it suggests for a person to write, and ranks it with the other options.
