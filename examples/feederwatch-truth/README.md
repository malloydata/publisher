<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# feederwatch-truth

Truth package for the eval set beside it. `truth.malloy` was scaffolded from
`feederwatch/` -- one source per raw table the model reads -- and must now be
finished by hand: add the package's scope filters as raw predicates and any
raw-column dimensions the goldens will group by. Add nothing else.

Two rules:

1. **Never serve this on the answerer's Publisher.** It is served by a second
   server the answerer has no route to. Serving both from one config puts gold
   within the answerer's reach.
2. **Never import the model under test.** A truth query that reuses a model
   measure lets a bug in the model certify its own golden.

Every golden's `canonicalQuery` runs here. `verify_goldens.py --set <set>`
re-derives them before each run.

The data is not committed. `examples/feederwatch/scripts/fetch.sh` downloads it and copies the
Parquet files into `data/` here as well as into the model package.
