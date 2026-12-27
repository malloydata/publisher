---
section: clients
breaking: no
situation: A column of a table is gone or has another type, and a source of that table does not read it (it leaves the column out with `accept:` or `except:`, say)
before: the source answers 409 `SOURCE_REFUSED` where another source of the version reads the column
after: the source answers, and `/status` does not list it as refused. The sources that read the column answer 409, as before. So does each with an access rule in reach, or with a SQL expression such as `sql_number()`, whichever columns it shows
action: none
---
