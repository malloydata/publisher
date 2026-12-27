---
section: authors
breaking: yes
situation: A publish of a new version, or a strict reload, while the columns or the column types of a table that the package reads cannot be read: the login may not describe the table, or the read failed. A table that the login may query, and that only the database's catalog does not list for it, is another case: its publish goes on, with the package warning `upstream-types-unread`
before: where only the database's own column types could not be read, the publish succeeds with the package warning `upstream-types-unread`
after: 424 `INPUTS_REFUSED`, with a finding that names the table and its connection, and nothing is published. 503 with `Retry-After` when the database had no room or could not be reached. A placement with `strict=false` is accepted, with the warning
action: grant the connection's login the right to describe the table, or send the publish again when the database answers
---
