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
| `#@ preaggregate grain=["a"] namespace="s" freshness.window="1h"` | `#(rollup) grain=["a"] namespace="s" freshness.window="1h"`: `grain`, `name`, `namespace` and every `freshness.*` key carry over one to one, beside the directive or inside it (`#@ preaggregate { grain="a" }`) |
| `#@ preaggregate grain=["a"] storage="lake"` | `#(rollup) grain=["a"]`: `storage=` is left out, since a rollup is built in its base's own warehouse |
| `#@ preaggregate grain=["a"] name=@env.TABLE` | `#(rollup)` with the same keys, and `name=` written by hand: a value that reads the environment is not carried |
| `#@ Preaggregate`, `#(PREAGGREGATE)` | the same: the word is read in any case |
| a key `#(rollup)` has no equivalent for, such as `#@ preaggregate grain="a" refresh="full"` | `#(rollup) grain=["a"]`: the message names the key it leaves out |
| `#@ -preaggregate` | nothing: remove it, and the lines above it that it cleared |

A rollup the rewrite declares plans the same rollup and builds under the same table name the retired spelling built under, so no table rebuilds. The `deprecated-preaggregate-annotation` warning, and the `preaggregate_annotation` label on `publisher_deprecated_usage_total`, are no longer produced. The wire name `preaggregate` in build plans and API fields is unchanged.

**Who is affected:** a package that writes either spelling. **What to do:** publish it against this release (or a staging server) and apply each rewrite the error prints; `compile_model` at `file` scope reports the same errors at their line. `grep -rn -e '#@ *preaggregate' -e '#(preaggregate)' --include='*.malloy' .` finds them first. See [docs/materialization-migration.md](https://github.com/malloydata/publisher/blob/main/docs/materialization-migration.md#preaggregate).
