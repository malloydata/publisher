---
section: clients
breaking: no
situation: `sourceContentSha` of a package that holds a `.malloynb`
before: hashed the `.malloynb` files
after: no longer hashes them: it changes once on the upgrade, and an edit to one no longer moves it. Other packages keep their sha
action: nothing
---
