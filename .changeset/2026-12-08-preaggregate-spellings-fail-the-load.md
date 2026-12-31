---
"@malloy-publisher/server": minor
---

`#@ preaggregate` and `#(preaggregate)` fail the load, each naming the `#(rollup)` line to write

**[breaking] `#@ preaggregate` and `#(preaggregate)`, the retired spellings of `#(rollup)`, now fail the publish and the load as `rollup-invalid`.** Before, each was read as `#(rollup)` with a `deprecated-preaggregate-annotation` warning. The error names the note as written, its file and line, and the exact rewrite:

```
orders.malloy line 7: `#@ preaggregate grain="category, region"` is no longer read: `#@ preaggregate` is retired; write `#(rollup) grain=["category", "region"]`. [rollup-invalid]
```

| Written | Write instead |
| --- | --- |
| `#(preaggregate) grain=["a"] name="s.t"` | `#(rollup) grain=["a"] name="s.t"`: the same keys |
| `#@ preaggregate grain="a, b"` | `#(rollup) grain=["a", "b"]` |
| `#@ preaggregate grain=["a"] name="s.t" freshness.window="1h"` | `#(rollup) grain=["a"] name="s.t" freshness.window="1h"`: `grain`, `name` and every `freshness.*` key carry over one to one, beside the directive or inside it (`#@ preaggregate { grain="a" }`) |
| `#@ preaggregate grain=["a"] namespace="s"` | `#(rollup) grain=["a"] name="s.by_a"`: `namespace=` is retired too (below) |
| `#@ preaggregate grain=["a"] storage="lake"` | `#(rollup) grain=["a"]`: `storage=` is left out, since a rollup is built in its base's own warehouse |
| `#@ preaggregate grain=["a"] name=@env.TABLE` | `#(rollup)` with the same keys, and `name=` written by hand: a value that reads the environment is not carried |
| `#@ Preaggregate`, `#(PREAGGREGATE)` | the same: the word is read in any case |
| a key `#(rollup)` has no equivalent for, such as `#@ preaggregate grain="a" refresh="full"` | `#(rollup) grain=["a"]`: the message names the key it leaves out |
| `#@ -preaggregate` | nothing: remove it, and the lines above it that it cleared |

A rollup the rewrite declares plans the same rollup and builds under the same table name the retired spelling built under, so no table rebuilds. The `deprecated-preaggregate-annotation` warning, and the `preaggregate_annotation` label on `publisher_deprecated_usage_total`, are no longer produced. The wire name `preaggregate` in build plans and API fields is unchanged.

**[breaking] `namespace=` on `#(rollup)` fails the publish and the load as `rollup-invalid`,** in any case and beside any other key, `name=` included. Before, it was read with a `deprecated-rollup-namespace` warning, which is no longer produced. The message names the `name=` to write, its container the namespace and its leaf `by_<grain>`:

```
#(rollup) on measure "total" of source "orders" has namespace="analytics", which is retired: write name="analytics.by_category" in its place. A name= leaf cannot spell the readable name namespace= gave the table, so the table is renamed: it is rebuilt once under the new name, and the old one is dropped once the new one serves [rollup-invalid]
```

No `name=` leaf keeps the table's name: `namespace=` built it under Publisher's readable name, whose parts are joined by `__`, which a leaf may not hold. So the table stays in its schema and is renamed, rebuilt once, with the old one dropped once the new one serves.

**[breaking] A `#(rollup)` in a `.malloynb` cell has its keys checked,** as in a `.malloy` file: an unknown key fails the load as `rollup-unknown-key`, and `namespace=` as `rollup-invalid`. Before, nothing read them there, and the load went on.

**[breaking] A retired-spelling note that writes two different grains fails as `rollup-invalid`, naming both** (`#@ preaggregate { grain="a" } grain="b"`): one line is one rollup, so write one `#(rollup)` line per grain.

**Who is affected:** a package that writes either spelling. **What to do:** publish it against this release (or a staging server) and apply each rewrite the error prints; `compile_model` at `file` scope reports the same errors at their line. `grep -rn -i -e 'preaggregate' -e 'namespace=' --include='*.malloy' .` finds them first. See [docs/materialization-migration.md](https://github.com/malloydata/publisher/blob/main/docs/materialization-migration.md#preaggregate).
