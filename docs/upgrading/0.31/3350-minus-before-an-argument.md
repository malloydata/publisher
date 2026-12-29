---
section: authors
breaking: yes
situation: A version that is already published has a minus directly before an argument in raw SQL in a query, such as `sql_number("${a}-${b}")`, on a `managed` DuckLake connection
before: the package does not load
after: the package loads, and each query and each build that reaches that SQL is refused with 409 `SOURCE_REFUSED`; its other queries answer. A new publish is refused, as before
action: put a space after the minus, or the argument in brackets, and publish a new version
---
