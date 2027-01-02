---
"@malloy-publisher/server": patch
---

An environment can have its published versions follow a BigQuery connection to another project (#3514)

An environment has a new field `tableMoves`, on create, update and read and in `publisher.config.json`. With `refuse`, the default, what reads a table name that now leads to another project is refused, until the project is set back or a new version is published. With `follow`, the published versions are compiled for the new project in the background and read the table of that name there. Meanwhile what reads the name answers 503 `INPUT_CHECK_PENDING`, never from the old project. In both modes the readers of an extract, and of each extract that copies it, answer 409 `SOURCE_REFUSED` while a table name of it leads to another project and is not followed.

Each version keeps its contract. A table in the new project that does not have the version's columns is judged as drift is, and a name that cannot be followed is refused. Stored tables and extracts of the old project are not read for the new one: build them again. Until then a stored source is answered live, or as its `fallback` says, and the readers of an extract are refused. What a host's binding record refuses stays refused wherever its name is read: `GET …/inputs` lists it under the handle of the version's contract, with the table that is read now as its `relation`. The server logs each version that moved, with the old and the new table of each name.
