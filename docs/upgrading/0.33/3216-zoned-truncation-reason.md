---
section: authors
breaking: no
situation: A stored query-shaped source whose every column is a time truncation computed in the time zone of its query (set there, or taken from the source that the query runs on)
before: the package's warning for the source, reason `column_types`, says `no cast reads column … as declared`
after: the same warning, with the same reason, says `column … is a time truncation computed in the time zone of the source's query, and a read of its table would compute it again in another`. The source answers live, as before
action: none, unless a host matches on the warning's text
---
