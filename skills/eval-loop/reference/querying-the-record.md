# Query the record yourself

The history app draws its pages from a Malloy model, `history.malloy`, in the
history package. The same model answers a query of your own. Everything a
page shows is a source you can read, filter and join.

This page is for a person. The conductor of a run does not query `answers`,
`goldens` or `golden_history`: they hold the held-out goldens beside the
working ones (`../workflows/concepts.md`, "Who reads which golden").

## How to run a query

Ask the Publisher that serves the history package. With local files that is
the truth server (`optimizing-locally.md`):

    curl -s -X POST \
      http://localhost:<port>/api/v0/environments/<env>/packages/<package>/models/history.malloy/query \
      -H 'content-type: application/json' \
      -d '{"query": "run: answers -> { aggregate: tries is count() }", "compactJson": true}' | jq -r .result

An agent connected to that Publisher's MCP endpoint runs the same text with
`execute_query`, with `history.malloy` as the model.

## The sources to start from

| Source | One row is | Read it for |
|---|---|---|
| `measurement_totals` | a measurement the workflow named | when it ran, its role, how many questions and how many right |
| `answers` | one answer of one measurement | its verdict, its query, its search group, the question's text |
| `questions` | a question of the set | its group, its golden's status, how often it was right |
| `search_items` | a question at one search check | its search status, the searches sent, what came back first |
| `candidate_status` | a change the loop tried | its title, whether it was kept and why |
| `timing` | a query of one replay | how long it took and what answered it |

Each source's own description says what every field means. Any two of them
join in a query of your own.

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

5. Every change the loop tried, oldest first, and what became of it:

       run: candidate_status -> {
         where: target = '<target>'
         select: title, status_label, reason_words, tried_at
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
