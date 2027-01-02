---
section: operators
breaking: no
situation: The store of the search index (embeddings, `#(index)` values, source summaries)
before: six tables in `publisher.db`
after: the file `publisher.db.derived`, beside `publisher.db`, except for the chat model's doc parts and questions. The first start empties the old tables. The first build of each package's index embeds its texts, writes its summaries and reads its `#(index)` dimensions once more; until that is done, a search of the package answers `indexing`, and queries answer as usual. The file is made again when it is damaged, and a backup does not need it
action: check that your ignore files and your copies of the server root treat `publisher.db.derived*` as they treat `publisher.db`, because it holds values read from your databases. `publisher.db*` covers both
rollback: 0.32.x builds its search index again, in `publisher.db`, and never reads `publisher.db.derived`. Delete that file and its `.wal` if you stay on 0.32.x, because it holds values read from your databases.
---
