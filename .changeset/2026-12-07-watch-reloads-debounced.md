---
"@malloy-publisher/server": patch
---

Watch mode recompiles a package once after its files go quiet

A save that touches several files of a package in a watched environment (an editor's save-all, a formatter, a `git checkout`) used to recompile the package twice: once at the first file's event, while the rest were still being written, and again after the last. The recompile now starts when no file of the package has changed for 200 ms, and each further change restarts that window, so the burst costs one recompile that reads the final files. A change that lands while a recompile runs still queues exactly one more, and a package is never recompiled twice at once. Packages debounce independently. A change to a package asset (HTML, CSS, an image) still raises its live-reload event at once. Stopping watch mode, or watching another environment, drops any recompile still waiting for its window.
