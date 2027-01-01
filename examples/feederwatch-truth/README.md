<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# feederwatch-truth

The raw tables that the goldens of `../feederwatch-evals/quality` were checked against.
`truth.malloy` has one source per raw table that `../feederwatch` reads, and the model's one scope filter as a
raw predicate. It has no measure and no join.

Two rules:

1. **Never serve this on the answerer's Publisher.** It is served by a second
   server the answerer has no route to. Serving both from one config puts gold
   within the answerer's reach.
2. **Never import the model under test.** A truth query that reuses a model
   measure lets a bug in the model certify its own golden.

Every golden's `canonicalQuery` runs here.

The data is not committed. `examples/feederwatch/scripts/fetch.sh` downloads it and copies the
Parquet files into `data/` here as well as into the model package.
