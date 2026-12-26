---
"@malloy-publisher/server": patch
---

A `.sql()` source with two output columns of one name is checked by how many there are

**[fix]** On Postgres, `SELECT a.*, b.*` can give two columns named `id`. No query can read either, and the source's other columns answer.

- A later load compared both with the type of the first, so it refused an unchanged source when their types differ. It no longer does.
- When one of the two was dropped, the other could be read as the type of the dropped one, with a wrong value. The source is now refused until the column is back or a new version is published.

To read such a column, give it a name of its own with `AS <name>` in the SQL text.
