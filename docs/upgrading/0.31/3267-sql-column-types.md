---
section: authors
breaking: yes
situation: A column that a `.sql()` source returns changes its type in the database, and Malloy reads both types alike, such as `DECIMAL(18,2)` that becomes `DOUBLE`
before: nothing is reported, and the source can answer other numbers ([#3244](https://github.com/malloydata/publisher/issues/3244))
after: for a version published on 0.31.0, the column is compared by the database's own type where Publisher can read that type from the database itself on the connection; otherwise by Malloy's type, as before. Compared by the database's own type, the source is refused with `load-type-field-mismatch`, or keeps answering with a warning where the new type is wider (`load-type-field-widened`). A version published earlier is checked as in 0.30.x
action: publish the package again to have its `.sql()` sources checked this way. After a refusal, change the column back, or publish a new version that accepts the new type
---
