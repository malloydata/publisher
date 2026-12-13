---
"@malloy-publisher/sdk": patch
---

The package page lists a package's private model files, for its author

In a package whose `index.malloy` decides what it publishes, the Console's package page now lists every model file to the package's author: the files `index.malloy` does not export are marked **Private**, and `index.malloy` is marked **Public** and listed first. Clicking a private file opens its code. Its Model view, which cannot query a private file, now says so and links to the published sources the file declares (or to every published source, for a file that publishes none of its own), each in `index.malloy`. The Explorer now opens on the source a link's `?source=` names. The author is the same reader the Code view shows hidden files to: an unversioned package in the environment the server watches (`--watch-env`). Everyone else, and every published version, sees only the published files, as before.

`<Package>` takes two new optional props for this: `includeHiddenFilesAndSources`, which lists the hidden files and marks each row, and `onOpenModel`, which is called with a model's `path` and `isHidden` so the host can open a hidden file where it can read it.
