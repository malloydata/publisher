---
id: repository
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Follow REVIEW.md on every review: on the first review (and on `full review`), walk its checklist in
order and raise every finding, nits included, in that one review; on a later review, comment only on
lines changed since the last review, with no nits. Every finding is an inline comment on the line
where the fix goes, architecture and rollout findings included; only when no changed line fits does
it go in the review body, with the file and line. Each starts with one of REVIEW.md's labels written
exactly: `Must fix (blocking)`, `Nit` or `Follow-up`, then ` · `, then `introduced`, `made worse` or
(Follow-up only) `pre-existing`. The summary does not replace an inline comment. Publisher runs as a
local server, a standalone deployment behind a gateway, and a worker driven by a control plane such
as Credible's; name the mode a finding affects. The Malloy language, compiler, dialects and database
connections are upstream in malloydata/malloy. AGENTS.md files document Publisher for agents that
use it, not rules for this repository. Plans and designs for upcoming work live in `docs/`, each
with a status line at the top (proposed, decided, plan of record, shipped); when a pull request
implements part of one, read it and say where the change departs from it.
