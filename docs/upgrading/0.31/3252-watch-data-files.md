---
section: authors
breaking: no
situation: A package that watch mode serves, and a data file in it (CSV, JSON, Parquet, Excel) that its models read
before: only a save of a model reads the file's columns again. After a save of the data file alone, a column that became text can answer null ([#3293](https://github.com/malloydata/publisher/issues/3293))
after: a save of the data file loads the package again
action: none
---
