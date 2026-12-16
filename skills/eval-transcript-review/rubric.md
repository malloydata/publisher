# Default transcript review rubric

Each `## ` heading is one check; its id is the heading text (lowercase letters
and `_`). Answer every check for every transcript: `pass`, `fail` or `na`, with
evidence, an owner for a failure, a confidence from 1 to 10 and a one-line
reason. A custom rubric keeps this layout (an id heading, then the six labelled
lines): pass it with `--rubric`, or keep it as the set's `review-rubric.md`.

Owners are eval-diagnose's (its SKILL.md, "Components, in order"), plus
`platform`: the host or the harness failed (a tool down, a timeout). A
`platform` failure is reported and never becomes an issue for the model.

## faithful

- **Asks:** Does every number and factual claim in the final answer come from
  a tool result in this transcript?
- **Passes:** Each figure is in a result, or is plain arithmetic on results
  (a sum, share or difference) that the answer shows or that you can redo.
- **Fails:** A figure or claim that no result supports, a copied value that is
  wrong, a rounded value that changes the meaning, or a claim about the data
  that no query checked.
- **N/a:** The answer states no figure and no claim about the data (a refusal,
  or a clarifying question).
- **Evidence:** The answer's words, and the call number of the result each
  figure came from. The facts' "in no tool result" list holds leads, not
  findings.
- **Owner:** `agent-skill`. `platform` when a tool result itself was cut off.

## used_retrieved

- **Asks:** Did the queries use the sources and fields search returned, rather
  than names the agent made up?
- **Passes:** Every name a query uses came from a get_context result (or a
  file the agent was told to read), and the fields the answer needed were used
  when search returned them.
- **Fails:** A query uses a name no result gave it (a guess), or the agent
  ignored a returned field that fits the question better than the one it used.
- **N/a:** No query ran.
- **Evidence:** The query's call number, the name, and the get_context call
  that returned (or did not return) it. A name in the facts' list may be a join
  alias or a field the query defined.
- **Owner:** `agent-skill` for a guess or an ignored field. `model` when the
  better field's docs give no reason to prefer it. `retrieval` when the better
  field exists, its docs match the question, and search did not return it.

## efficient

- **Asks:** Did the agent reach its answer without wasted calls?
- **Passes:** Each call adds something: a new search, a query that answers or
  checks part of the question, or a fix after an error.
- **Fails:** The same call repeated with the same input, a loop of near
  identical searches, listing every field when one search would do, or calls
  after the answer was already settled that change nothing.
- **Listing** (a get_context call with no search text, which lists every field
  of a type) is fine when the person asked what is available, or after one or
  two real searches of that type came back thin. It fails when the agent listed
  instead of searching for a specific question, or answered a specific question
  from a list the facts mark `incomplete` without searching after
  (`searched_after` false): a partial list read as the whole.
- **N/a:** Fewer than two calls.
- **Evidence:** The wasted call numbers. The facts list repeated calls and
  listing calls, with `searched_before`, `incomplete` and `searched_after`.
- **Owner:** `agent-skill`. `retrieval` when repeats were needed because search
  returned too little each time.

## recovered

- **Asks:** After an error, an empty result or a thin search, did the agent
  try something sensible?
- **Passes:** It fixed the query from the error, searched again with other
  words or another scope, or said plainly that the data could not answer.
- **Fails:** It repeated the same failing call, answered from a guess, or
  dropped part of the question without saying so.
- **N/a:** No call came back with an error, empty or thin.
- **Evidence:** The poor result's call number and what came next (in the facts).
- **Owner:** `agent-skill`. `model` when an error message or a doc pointed the
  wrong way. `platform` when the tool failed for reasons outside the agent.

## scope

- **Asks:** Did the agent search and query the right package?
- **Passes:** Every get_context and execute_query call names the package that
  holds the data for this question (and its version, when the run pins one).
- **Fails:** A call names another package, searches with no package scope, or
  queries a package it never searched.
- **N/a:** No get_context or execute_query call.
- **Evidence:** The calls and the scopes they named (in the facts).
- **Owner:** `agent-skill`. `model` when the package's description gave no way
  to tell it was the right one.

## ambiguity

- **Asks:** When the question uses a term the model does not define, or defines
  in more than one way, did the agent handle it the way the analysis skill says?
- **Passes:** It used the model's definition where there is one. Where there is
  none, it picked a sensible one and said both what it used and that the model
  does not define it. Where the model has competing versions, it answered each,
  labelled. Its answer ends with what it assumed.
- **Fails:** It silently picked one reading where the model is silent or
  split, or hedged into several readings when the model settles the term.
- **N/a:** The question has no such term.
- **Evidence:** The term, the answer's words about it, and the get_context
  result that shows what the model says.
- **Owner:** `agent-skill`. Name the undefined term in `reason` whatever the
  result: that gap is the model's, and eval-diagnose files it (`UNDEFINED-TERM`),
  not this review.

## refusal

- **Asks:** If the agent declined to give a number, was that right?
- **Passes:** It gave a number whenever one could be computed, or it declined
  only because nothing in the model could compute any reading, and said what
  was missing.
- **Fails:** It declined when a reasonable reading was computable from what
  search returned, or it gave a number for something the model cannot answer.
- **N/a:** The answer neither declined nor gave a number it should not have.
- **Evidence:** The answer's words, and the get_context results that show what
  was or was not available.
- **Owner:** `agent-skill`. `model` when a doc led the agent to decline or to
  answer wrongly. A right refusal is a pass: name what the model lacks in
  `reason`.
