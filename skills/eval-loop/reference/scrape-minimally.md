### Scrape, minimally

Importing an existing corpus IS the scrape step: copy the set from its home
(for example a benchmarks checkout) into `evals/<set>/` and convert to the
ledger shapes. **`skill:eval-import` is that job in full** -- how to classify
what arrived with each question, why nothing imports as a verified value, and
the seal that makes a later edit to a question detectable. Read it whenever the
questions came from outside, which is most of the time. While importing:

- Freeze each case's `split`: `dev` or `holdout`, and on a set large enough
  to spare the cases, `test`. A `test` case is never diagnosed and decides
  nothing in the acceptance check, so its pass rate is the one number the loop
  was not tuned on: quote that one. Holdout is read by every acceptance check,
  so over many edits it stops being unseen. Diagnose and improve read
  working cases only; the acceptance check runs working and holdout. On a
  small set a holdout is too few cases to mean anything (three working and
  seven holdout from ten cases says nothing); there, keep one working group,
  which the keep rule guards by other means (`sizing-a-set.md`), and grow
  the set.
- Tag each case with what it tests: the behaviour (`near-twin-sources`,
  `ambiguous-doc`, `dimensional-value`) and, once diagnosed, the layer that
  failed. Tags are the set's own vocabulary; no list is prescribed. A tag is
  what lets a targeted run pick its cases by name (`slices.json`).
- Later, each diagnosed-and-fixed failure becomes a new frozen dev case, so a
  fixed bug cannot silently return.

Scraping from production logs (chat transcripts, retrieval traces) is the
other supported source, and usually the better one: real traffic asks what
people actually ask. Where your logs physically live is a host concern; look
for a host-specific log-fetching skill. `reference/log-scrape.md` is the
adapter contract, and `skill:eval-import` takes over once you have the text;
its `reference/case-format.md` covers what a log pull needs that a question
list does not.

Scraping is not the only thing logs are good for. Where the agent ALREADY ran
on another host, its session can be scored by this loop rather than re-asked:
`reference/replaying-a-logged-session.md` covers that, and what a run may
claim depends on what the source recorded.

Prefer variety over volume when you sample, from either source. Cases that
differ in grain, source, filter shape, and phrasing are what move a
measurement; a second sample of the same case is nearly free of new
information.
