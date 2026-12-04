---
"@malloy-publisher/server": patch
---

Text that only looks like an extract no longer breaks a package that declares none

**[fix] A notebook that mentions `(extract)` no longer fails its package's load (0.18.13).** Any `.malloynb` holding the text `(extract)` anywhere, a markdown cell included, was refused as an `extract-in-notebook` finding, and the whole package failed to load. Now only an extract note in a code cell is refused, as Malloy reads one: not text in prose, a comment or a string.

**[fix] A model whose comment or tag only looks like `#(extract)` compiles again on the main thread (0.18.13).** A file holding `// #(extract …)` in a comment, a tag on another route such as `#(extract-later)`, or a malformed one such as `#(extract into=…)` loaded and queried, but `compile_model` (`POST …/compile`) refused it as "could not be loaded", as did every other compile that runs outside the load worker. A comment's `(extract)` did the same once the file was edited and not yet reloaded. Both the load's scan and those compiles now read a file as declaring an extract only when Malloy reads an extract note in it.

**[change] `#[extract]`, `#<extract>` and `#{extract}` declare an extract, as `#(extract)` does.** Malloy routes all four spellings to `extract`, and Publisher already enforced `#[authorize]` and the like as gates. These three spellings were not read as declarations by the load, and a compile outside the load worker refused the file instead. A package that uses one now binds it, or fails its load with the finding a miswritten `#(extract)` gets.
