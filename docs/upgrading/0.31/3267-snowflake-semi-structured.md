---
section: authors
breaking: yes
situation: A `.sql()` source on a Snowflake connection returns an `OBJECT`, `ARRAY` or `VARIANT` column
before: a check samples rows of the text, so it sees a type that changes inside such a column, and a column that becomes `VARIANT`
after: a check does not run the text, so it sees neither, and the source keeps answering
action: cast the values that you read to their types in the text, such as `payload:amount::NUMBER(18,2)`, and publish a new version when you change such a column
---
