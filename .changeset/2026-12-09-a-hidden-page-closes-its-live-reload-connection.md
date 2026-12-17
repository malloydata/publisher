---
"@malloy-publisher/server": patch
---

A hidden page closes its live-reload connection

A data app page now closes its live-reload stream when its tab is hidden, and opens a new one when the tab is shown again. A browser allows six connections to one server across all its tabs, and each open page held one. With a few background tabs open, every new Publisher page froze until tabs were closed. A page that comes back after a change was saved while it was hidden reloads, because the stream now sends the package's change count as each event's id. See [docs/html-data-apps.md](docs/html-data-apps.md#live-reload).
