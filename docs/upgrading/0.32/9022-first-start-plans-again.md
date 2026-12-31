---
section: operators
breaking: no
situation: (0.32.x) The first start on the patch, with a package that has stored tables
before: a start after the first one on a release takes the usual time
after: the first start on the patch plans the stored tables of every stored version again before the server is ready, so it takes longer than usual, once. After 0.32.3 or later it does this from the saved models: it compiles no model file, and it keeps the saved models when the tables' database cannot be reached. After an earlier release it also compiles every stored version once. Meanwhile `GET /health/liveness` answers 200 and `GET /health/readiness` answers 503
action: allow for it in a startup limit that waits for readiness
---
