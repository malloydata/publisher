---
"@malloy-publisher/server": minor
---

`#(index)` checks its values, not only its keys

**[breaking] A value `#(index)` does not take now fails the publish and the load as `index-invalid`,** naming the file, the line, the text it read and the fix, with the message every other freshness declaration gives:

- `freshness.fallback="fail"`: "`freshness.fallback="fail"` is no longer supported; remove it, or use "live" or "stale_ok"".
- Any other `freshness.fallback=` than `"live"` or `"stale_ok"`.
- A `freshness.window=` that is not a whole number greater than zero and one unit (`s`, `m`, `h`, `d` or `w`), such as `"24H"`, `"0h"`, `"1.5h"` or `"24 hours"`.
- A `refresh=` other than `"full"` or `"incremental"` (case-sensitive).

**[breaking] A property nested under an `#(index)` key, such as `refresh="full" { x=1 }`, now fails as `index-unknown-key`.** A key's value takes no properties of its own; before, they were never read.

**[breaking] A value written on the `freshness` group itself, `freshness="24h"` or `freshness="24h" { window="6h" }`, now fails as `index-invalid`:** `#(index)` reads only `freshness.window=` and `freshness.fallback=`, so write those.

**Who is affected:** a package with such a value on an `#(index)` note, which loaded before because only the key names were checked. **What to do:** apply the fix the error names. See [annotation-reference.md](../docs/annotation-reference.md#index).
