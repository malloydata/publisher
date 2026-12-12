---
"@malloy-publisher/server": minor
---

A data app opened at its short URL with `?versionId=` redirects to that version's URL

`GET /environments/<env>/packages/<pkg>/<page>.html?versionId=<v>`, for a version the package has, now answers `302` to `/environments/<env>/packages/<pkg>/versions/<v>/public/<page>.html` instead of `200`. The redirect is `Cache-Control: no-store` and keeps the rest of the query string. Before, the page came from `<v>` but its relative assets (`./app.js`, stylesheets, images) resolved against the short URL and loaded from `latest`; at the versioned URL they come from `<v>` too. Only an HTML page (or a directory's `index.html`) redirects. Every other file at the short URL, a `versionId` that is no version of the package, and the short URL without `versionId` are served directly, as before.

**Migration.** A browser follows the redirect, so a page opened in one needs no change. A client that does not follow redirects must follow this one, or request `…/versions/<v>/public/<file>` directly. A gateway or proxy in front of Publisher that allows only the paths it knew must route `…/versions/<v>/public/…` to Publisher, or a page opened with `?versionId=` stops at the redirect.
