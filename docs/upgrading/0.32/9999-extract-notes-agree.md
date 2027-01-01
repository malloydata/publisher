---
section: operators
breaking: no
situation: (0.32.8) The first start on 0.32.8, with stored package versions
before: a start after the first one on a release takes the usual time, and a published version is served as it was checked when it was published
after: the first start on 0.32.8 plans every stored version again before the server is ready, so it takes longer than usual, once. After 0.32.3 or later it does this from the saved models and compiles again only files of packages that have an `#(extract)`. Each version is checked then, so one whose `#(classification)` and `#(carries)` notes do not agree can stop answering. Its entry in `loadErrors` of `GET /api/v0/status` names the source and the field
action: allow for the longer start in a startup limit that waits for readiness. For a version that stops answering, correct the notes that the message names and publish the package as a new version
check: Run the new release with `--check` over your packages, and correct what it reports before you upgrade.
---
