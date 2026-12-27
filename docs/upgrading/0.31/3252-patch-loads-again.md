---
section: authors
breaking: yes
situation: A package that watch mode serves, and a `PATCH` of its `explores`, `queryableSources`, `scope`, `materialization` or `manifestLocation`
before: the change applies to the models that were loaded last
after: the change is written to `publisher.json` and the package is loaded again from its folder as it is then. An edit there that no load has read yet is served too. When the folder does not load, the `PATCH` is refused with the load's errors, `publisher.json` is as it was before, and the package goes on answering from its last load
action: when such a `PATCH` is refused, correct what the errors name and send it again
---
