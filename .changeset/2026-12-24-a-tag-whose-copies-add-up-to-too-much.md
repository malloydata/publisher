---
"@malloy-publisher/server": patch
---

A tag whose copies or references add up to too much is refused

A tag can copy another with `:=`, as in `# b := $a`, or refer to it with `=`, as in `# b=$a`. A tag may now make at most 500 copies that hold 2,000 properties and values in all, and the tags of one query's result at most 10,000. A tag with several thousand properties and references is refused too. Ordinary tags, copies and references included, read as before.

Past that, a query is refused with a 400 and a package does not load. Both say "The annotations were not read: the copies (`:=`) and references (`$`) in an annotation add up to more than a tag may hold." If you see it, write fewer of them, or copy smaller tags.
