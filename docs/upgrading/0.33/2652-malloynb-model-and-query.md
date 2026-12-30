---
section: clients
breaking: yes
situation: `GET …/models/{path}` and `POST …/models/{path}/query` on a `.malloynb`
before: the notebook's model; a cell's `run:` ran
after: `404`, as for any file that is not a model
action: query the rewritten report's path
---
