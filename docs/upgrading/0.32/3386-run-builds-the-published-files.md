---
section: operators
breaking: no
situation: You edit a published version's files by hand, under `publisher_data/<environment>/<package>/<version>/`, and then run a build
before: the run builds the files as they are on disk, so it builds the edit
after: the run builds what was published, and does not see the edit. A watched package, and a package with no version, still build their files as edited and loaded
action: ship the edit as a new version. Change `version` in `publisher.json` and publish the package again. While you develop, serve the package with `--watch-env`
---
