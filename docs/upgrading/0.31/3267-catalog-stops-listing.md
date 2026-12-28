---
section: operators
breaking: yes
situation: A database's catalog stops listing a table, or a column of it, that a published version reads, and the login may still query it
before: the sources that read it keep serving, by the types that Malloy reads
after: every source that reads that table is refused, also one that does not use the missing column, since a change of its type could go unseen. A query's error names the source, and those of its fields that are affected and that the caller may list. `GET …/versions/{v}/inputs` names the table and the column, and says that the database's catalog no longer lists it. Sources that read only other tables keep working
action: do one of two things. Give the connection's login the right to see the table or column in the catalog again: the sources then answer again, with no publish. Or publish a new version of the package, which accepts the column as it is
check: Find connections whose login may query a table that the catalog does not list for it.
---
