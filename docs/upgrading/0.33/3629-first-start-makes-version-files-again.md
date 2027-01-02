---
section: operators
breaking: no
situation: (0.33.1) The first start on 0.33.1
before: a start after the first one on a release takes the usual time
after: the first start on 0.33.1 makes the file of every published version again (its listing, and the plan of its stored tables) before the server is ready, so it takes longer than usual, once. It does this from the saved models: after 0.33.0 it compiles no model file, and no stored table is built again. Meanwhile `GET /health/liveness` answers 200 and `GET /health/readiness` answers 503
action: allow for it in a startup limit that waits for readiness
---
