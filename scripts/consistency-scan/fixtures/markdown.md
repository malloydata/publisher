<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A guide with a retired form in its example

```malloy
source: raw is duckdb.sql("SELECT 1 AS x")
#@ persist { name="daily" }
query: daily is raw -> { select: * }
```
