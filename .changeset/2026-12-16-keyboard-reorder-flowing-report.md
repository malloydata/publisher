---
"@malloy-publisher/sdk": patch
"@malloy-publisher/server": patch
---

The report builder reorders a tile on a report that flows from the keyboard

**[fix] Option/Alt and an arrow key move the selected tile on a grid report whose tiles flow.** They moved only a placed tile (one with `row` and `col`), so a report whose tiles flow could not be reordered without a pointer. On such a report, Left or Up now moves the selected tile one place earlier and Right or Down one place later, keeping the rows' shape as a drag does, as one undo step. A placed tile still moves one cell. **What to do:** nothing. See [docs/reports.md](docs/reports.md).

Fixes #1458
