---
section: clients
breaking: yes
situation: A decimal column becomes the database's default decimal, which holds less, or a SQL Server `FLOAT` becomes `REAL`
before: the source keeps answering, with the warning `load-type-field-widened`
after: the source keeps answering, with the warning `load-type-field-narrowed`. Any other narrower type is refused, as before
action: where you match on `load-type-field-widened`, also expect `load-type-field-narrowed`: a value may have been rounded
---
