---
"@malloy-publisher/server": patch
---

A live query no longer answers null or 0 where a number column holds text

**[breaking] A live query that reads text in a number column answers 502 instead of 200.** When a column was a number as the package was published and became text in the database later, a query that read it answered 200 with null for the text, or 0 for empty text. It now answers 502 `The database returned a row that does not fit the result's schema`, as for any other value of the wrong type. Text that reads as a number, such as `12`, still answers, and so does null.

**What to do:** where a query now answers 502 with that message, publish the package again, to read the column as text, or make the column a number again in the database.
