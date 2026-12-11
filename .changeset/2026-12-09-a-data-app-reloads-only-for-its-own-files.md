---
"@malloy-publisher/server": patch
---

A data app reloads only when its own files or the model change

In watch mode, an open data app used to reload on any change in its package, so writing an unrelated file into `public/` threw away the page's filters. The live-reload `changed` event now names the changed file by its path in the package (`{"paths":["public/app.js"]}`). A page reloads when that file is a model, `publisher.json` or anything else outside `public/`, or a file the page loaded. A page served by an older runtime still reloads on every change. See [docs/html-data-apps.md](docs/html-data-apps.md#live-reload).
