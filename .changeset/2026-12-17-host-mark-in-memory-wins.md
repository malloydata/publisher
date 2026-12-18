---
"@malloy-publisher/server": minor
---

BREAKING: a version a host owns only in this server's memory is treated as host-owned everywhere, not just while loaded

**[fix] Row and memory no longer disagree about who owns a version.** When a host's bind marked a version host-owned but the registry row could not be written, the mark lived only in memory until the next bind wrote it. Meanwhile a loaded copy acted host-owned (auto runs refused, a clear served live), but every site that read the row alone did not: a reload after a memory unload bound this server's own run store, the scheduler kept scheduling auto runs, and a run of the version while it was not loaded was counted as served. Every such site now asks the same owner, so a mark held in memory wins over a row that lacks it. **Who is affected:** hosts whose store writes failed during a bind. **What to do:** nothing; bind the version again to write the mark. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#2-api-clients-and-hosts).
