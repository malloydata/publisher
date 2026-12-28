---
section: operators
breaking: yes
situation: A stored source joins another stored source, whose table was changed since it was built
before: the build read the joined table as it was, unchecked
after: the build is refused, with the code `schema_incompatible`, when a column that the joined table was built with is gone from it or has another type, a wider one included, or when that table is gone. A stored source built directly over such a table already was. A join that the build's query does not read refuses nothing. When the database does not answer the read of the table's columns, the build fails, says so and can be tried again. When the table's own build recorded no column types, as one from an earlier release can, the build goes on, with a warning in the log
action: build the joined source's table again, then the source that joins it
---
