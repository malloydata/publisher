---
"@malloy-publisher/server": patch
"@malloy-publisher/sdk": patch
---

A read-only Code view on the model and report pages

A `.malloy` file's page has a **Model** / **Code** switch in the header, and a report's page a **View code** button. The Code view (`?view=code`) shows the file's Malloy, highlighted. Its `import` paths link to the imported files, and `?source=<name>` scrolls to that source's declaration. In a package in watch mode it also shows the files and text the package's `index.malloy` hides; a published version shows only what it publishes. The SDK exports the view as `ModelCode`. When the Console is shown inside a frame, its sidebar starts collapsed.
