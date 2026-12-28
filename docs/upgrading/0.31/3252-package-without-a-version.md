---
section: authors
breaking: yes
situation: A package that is served with no version, as watch mode serves one, and a table or a `.sql()` text that it reads cannot be read
before: the package's first load fails as a whole: 503 when the database did not answer, which `loadErrors` in `GET /status` lists once the retries end, and 424 when the table is not there or the database refuses the text
after: at a first load only the files that read it are refused, with the same status, and the others answer. A file with a `.sql()` text or a table name that Publisher does not allow on DuckDB is refused alone too, and never answers; a publish of it is refused, with `strict=false` as well. The refusal does not say what the database said: `loadErrors` in `GET /status` does. `loadErrors` lists the package at once, with `transient: true` when the database did not answer, so `GET /health/readiness?strict=true` answers 503 earlier than before. The package is loaded again by itself when the database did not answer; otherwise a save or a reload finds the correction. A reload that can no longer read a table is refused, as before: the package goes on answering from its last load, and `GET /status` lists it with `stale: true`
action: read the refusal of the file that you query, or `GET …/packages/{pkg}/models`, and not only whether the package loaded
---
