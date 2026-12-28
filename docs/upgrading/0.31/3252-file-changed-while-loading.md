---
section: authors
breaking: yes
situation: A package that watch mode serves, and a model file with an `#(extract)` that is saved while the package loads
before: the load goes on with the new text, so it could mix two states of the package
after: the load can fail once with 424 and "changed while the package was loaded. Load it again." Watch mode loads the package again by itself for the save
action: none in watch mode; after a reload that you asked for, send it again
---
