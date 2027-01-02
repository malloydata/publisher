---
section: clients
breaking: yes
situation: (0.33.1) A live query that reads a column which was a number when the package was published and holds text in the database now
before: 200, with null for text that is no number and 0 for empty text, and no message
after: 502 `The database returned a row that does not fit the result's schema`, as for any other value of the wrong type. Text that reads as a number, such as `12`, still answers, and so does null
action: publish the package again, to read the column as text, or make the column a number again in the database
check: Look on `GET /api/v0/status` for `load-type-field-mismatch`. It names the sources whose column types have changed since they were published.
---
