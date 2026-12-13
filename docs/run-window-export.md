<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Exporting a window of materialization runs

`exportRunWindow` writes the runs that started in a window, `[from, to)`, to one
JSON file under the server's root, `exports/<name>.json`.

- The window's end is exclusive, so adjacent windows never export the same run.
- At most 1,000 runs are written per call; a larger window is refused with a 400.
- The export name is checked like a package name, so it cannot leave the root.
- A failed write is an error the caller sees, never a silent zero.
