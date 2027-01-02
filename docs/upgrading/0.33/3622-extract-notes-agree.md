---
section: authors
breaking: no
situation: Coming from 0.32.7 or earlier: a package with an `#(extract)` whose outputs have a `#(classification)`, and a `#(carries)` over its copy that does not agree with them
before: up to 0.32.7 the copy can lack those classes, so the package is published and served. From 0.32.8 it is refused
after: it is refused when it is published, as the same source is without the `#(extract)`. A stored version is checked at the first start, and can stop answering. Its entry in `loadErrors` of `GET /api/v0/status` names the source and the field
action: correct the notes that the message names, and publish the package as a new version
check: Run the new release with `--check` over your packages, and correct what it reports before you upgrade.
---
