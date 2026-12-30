---
section: operators
breaking: no
situation: You edit a model file of a published version by hand, under `publisher_data/<environment>/<package>/<version>/`, and then run a build
before: the run builds the model files as they are on disk, so it builds the edit
after: a run does not build the edit. It builds what was published, or fails and says that the files of the package changed. A watched package, and a package with no version, still build their files as edited and loaded
action: put the published file back, and ship the edit as a new version. Change `version` in `publisher.json` and publish the package again. Or serve the package watched, with `--watch-env`
---
