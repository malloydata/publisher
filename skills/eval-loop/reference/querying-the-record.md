# Query the record yourself

The history app draws its pages from the history package's published
sources. The same sources answer a query of your own. Everything a page shows
is a source you can read, filter and join.

Query them through `index.malloy`. It publishes what the app, the scripts and
these pages read, and nothing else (`history_model.PUBLISHED` is the list).
Every other source is a building block. It is not listed, but it still
answers when you name the file that declares it as the model, such as
`cost.malloy` for the dollar estimates.

This page is for a person. The conductor of a run does not query `answers`,
`goldens` or `golden_history`: they hold the held-out goldens beside the
working ones (`../workflows/concepts.md`, "Who reads which golden").

## How to run a query

Ask the Publisher that serves the history package. With local files that is
the truth server (`optimizing-locally.md`):

    curl -s -X POST \
      http://localhost:<port>/api/v0/environments/<env>/packages/<package>/models/index.malloy/query \
      -H 'content-type: application/json' \
      -d '{"query": "run: answers -> { aggregate: tries is count() }", "compactJson": true}' | jq -r .result

An agent connected to that Publisher's MCP endpoint runs the same text with
`execute_query`, with `index.malloy` as the model.

## The sources to start from

| Source | One row is | Read it for |
|---|---|---|
| `measurement_totals` | a measurement the workflow named | when it ran, its role, how many questions and how many right |
| `answers` | one answer of one measurement | its verdict, its query, its search group, the question's text |
| `questions` | a question of the set | its group, its golden's status, how often it was right |
| `search_items` | a question at one search check | its search status, the searches sent, what came back first |
| `candidate_status` | a change the loop tried | its title, whether it was kept and why |
| `timings` | a query of one replay | how long it took and what answered it |

Each source's own description says what every field means. Any two of them
join in a query of your own.


## The stored tables

Each stored table is a source named `stored_<table>` (`recording.md` lists
the tables). The one left out is `message`: read `messages`.
Some tables hold rows of several kinds, and `from_table` says which: read one
kind by filtering on it. A workflow run's steps (`<workflow>` is its id):

    run: stored_workflow_event -> {
      where: from_table = 'step' and workflow_run_id = '<workflow>'
      select: seq, event, task, status, reason
      order_by: seq, event
    }

A shared row's `key` starts with its kind; `kind_key` is the kind's own key.
## Example queries

Each of these was run against a real record. Put your target's name in place
of `<target>` and a run's id in place of `<run>`.

1. Every answer measurement, with how many questions it asked and got right:

       run: measurement_totals -> {
         where: target = '<target>' and kind = 'quality'
         select: run_id, role, started_at, questions, passed
         order_by: started_at
       }

2. Answers right in each full measurement, counted from the answers:

       run: answers -> {
         where: target = '<target>' and measurement_rerun is null
         group_by: run_id
         aggregate: answers is count(), right_answers is count() { where: outcome_code = 'pass' }
         order_by: run_id
       }

3. The questions the base measurement did not get right on every try:

       run: answers -> {
         where: target = '<target>' and measurement_rerun is null and measurement_role = 'baseline'
         group_by: qid, question
         aggregate: tries is count(), right_answers is count() { where: outcome_code = 'pass' }
         having: right_answers < tries
         order_by: qid
       }

4. Each search check, by search status:

       run: search_items -> {
         where: target = '<target>'
         group_by: run_id, status
         aggregate: questions is count()
         order_by: run_id, status
       }

5. Every change the loop tried, oldest first, and what became of it (its
   status and its reason are codes; rules.json says each in words):

       run: candidate_status -> {
         where: target = '<target>'
         select: title, status, reason, tried_at
         order_by: tried_at
       }

6. Two sources in one query: each search status at one search check, beside
   how the base answers to those questions came out. It shows that a
   question search missed can still be answered right.

       run: answers extend {
         join_one: s is search_items on s.qid = qid and s.run_id = 's-<run>-base1'
       } -> {
         where: measurement_role = 'baseline' and measurement_rerun is null
         group_by: search_status is s.status
         aggregate: tries is count(), right_answers is count() { where: outcome_code = 'pass' }
       }

`right` is a reserved word in Malloy: name a count `right_answers`, or quote
it. The app's own source for example 6 is `search_answers`, which pairs a
search check with the answers on the same model version.

## Search, try by try

The search check and the answer run read one measure of search
(`framework.md`, "What search did for one try"). Each try of each question
is a row of `search_tries`. `instrument` says whose calls it read: `answer`
for an answer run's own, `search` for a search check, which sends a stored
answer run's calls again (`run` names that run). `search_outcome` is how the try
got its fields: `first_search`, `later_search`, `listing`, `never`,
`no_route` or `undecided`. `first_call_complete` says whether the try's very
first `get_context` call was a search that held everything: `passed`,
`failed` (a listing first is a failure) or `unknown`. It is null for a
question with no route, and on a row stored before the column.
`values_needed` is how many stored values the route's query filters on,
`values_returned` how many search returned on the field that holds them, and
`values_missing` the rest, each with where it stands. When there is no count,
`values_unknown` says why. All four are empty for a question whose route
filters on no stored text.

| Source | One row is | Read it for |
|---|---|---|
| `search_tries` | one try of one question, at one check or run | the search outcome, the source that held everything and its rank, the fields still missing, the search that fell short, how the searches were ranked |
| `search_try_pairs` | a search check's try beside the answer run's own reading of the same calls | where the check and the answer run differ, and why |
| `try_fields` | one field an answer's final query read | which call first returned it: the first search, a later one, a listing, or none |
| `search_cards` | one source of one call's response | the source's rank among the sources returned, and the fields it held |
| `search_calls` | one `get_context` call | the scope it was sent under, and whether it was a search or a listing |
| `question_routes` | one route of one question on one model version | the source and fields, where the route came from, and whether it gives the golden's value there |
| `search_candidates` | one candidate of one target of one call a check sent | what the server ranked: cosine, keyword score, served or cut, and the field's doc |

7. The one sentence, as numbers, for every check and every answer run:

       run: search_tries -> sentence

8. Which tries needed a listing, or never got a field, and what the search
   just before returned:

       run: search_tries -> fell_short_tries + { where: check_run = '<run>' }

9. Which fields answers had to list a source for, or search for again:

       run: try_fields -> rescued

10. How many calls named one source. A search check's calls are stored
    under its measurement, so take `<id>` from a try's `calls_run_id` in
    `search_tries`:

        run: search_calls -> by_run + { where: run_id = '<id>' }

11. Did one source hold everything, and how high was it ranked:

        run: search_tries -> {
          where: check_run = '<run>' and working
          group_by: search_outcome, source_rank
          aggregate: tries is count()
          order_by: search_outcome, source_rank
        }

12. Where a search check and the answer run it replayed disagree:

        run: search_try_pairs -> differences + { where: check_run = '<run>' }

13. By which routes a question can be answered on a model version:

        run: question_routes -> of_question + { where: qid = '<qid>' }

14. Which routes rest on the judges: taken from a right answer, value not
    checked by a script.

        run: question_routes -> attested

15. What the server ranked for one question at one check, target by
    target: every candidate with its cosine, its keyword score, whether it
    was served and what cut it, the needed field flagged, and each field's
    `#(doc)` beside it. It is the server's own trace, kept by the check.
    `served` is read from the response of that call, not from the picks: a
    field the model picked and the response did not hold has `cut_by`
    `left_out`.

        run: search_candidates -> of_target + {
          where: check_run = '<run>' and qid = '<qid>'
        }

    The needed fields search found and the response cut:

        run: search_candidates -> needed_and_cut + { where: check_run = '<run>' }

16. Answers right at each full measurement: the questions right on EVERY
    try (`right_every`), which is the one count of answers right, and those
    right on some tries and not all (`right_some`), which are failures to
    fix. No number is an average of tries. It is the reading `R show`
    prints (`compare_rules.series_reading`). Compare a row only with the one
    `compared_with` names (its `check_key`): the newest earlier measurement
    of the same questions and goldens that could score the same ones.
    `set_change` says what changed since the row before: the questions, the
    goldens, or which questions could be scored (`scored`, with how many more
    in `scored_more`).

        run: quality_history -> {
          where: target = '<target>'
          select: check_key, started_at, state_label, answers, right_every, right_some, right_tries,
            compared_with, set_change
          order_by: started_at
        }

## Writing a source of the model

One rule keeps every pair of sources joinable. A `where:` is never written
inside an inline `X extend { ... }` that a `-> { ... }` follows:

    // Refused when a request joins or extends the source built on it
    source: mine is verdict extend {
      where: instrument = 'search'
      join_one: k is search_checks on k.scorecard_id = scorecard_id
    } -> { select: qid, status }

    // Write the filter in the query stage
    source: mine is verdict extend {
      join_one: k is search_checks on k.scorecard_id = scorecard_id
    } -> { where: instrument = 'search'; select: qid, status }

Naming the filtered source and building on that name works too.

Why: Publisher checks that a filter a query inherits still reads the fields
it was written against. It finds a filter by the source that declares it. An
inline extend that feeds a query has no name to find. The check passes when
the source is queried alone, and refuses with 403
`INHERITED_FILTER_UNVERIFIED` (`unresolved_declaration`) once a request joins
the source to another or extends it. `history_model.FILTER_RULE` states the
rule and a test holds every model file to it.
