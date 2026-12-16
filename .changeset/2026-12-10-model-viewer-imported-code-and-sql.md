---
"@malloy-publisher/sdk": patch
---

The model viewer shows an imported view's Malloy, and the SQL a view ran

On the Console's model viewer (`PUBLISHER_MODEL_PAGE=viewer`), a view, measure or dimension declared in a file the model imports, such as a source an `index.malloy` imports, said "No Malloy code to show". The viewer now reads each field's declaration from the package's `GET …/entities`, under the same surface rules as the model read, and falls back to the file's text. An open view or named query now switches between **Result**, **Malloy** (formerly **Code**) and **SQL**. The SQL is the one its result ran, so it carries the given values and the source's access filter. **What to do:** nothing.
