# What is true, and why an answer failed

This page is the eval loop's map: how a golden says what is true, where to look when an answer is wrong,
which group the failure is in, and what kind of edit fixes it. Each role reads the sections
`reference/roles.md` names for it.

The tables are generated from the lists in the boxes' rules files (`scripts/framework_page.py`). Change a
list in its rules file, then run `python3 scripts/framework_page.py --write`. `framework_page_test.py` fails
while a table and its list differ. The text between the tables is written by hand. The history app reads
the same words through its `rules.json` (`boxes/decide_rules.app_rules`).

The examples use one simple store model: `orders`, `order_items` and `customers` sources, a `total_sales`
measure, a `net_revenue` measure with returns taken out, and `is_returned` and `is_cancelled` dimensions.

## The two questions

Every golden answers two questions before anything is scored.

### Who has the authority to say what is true?

<!-- table: authorities -->
| # | Authority | Example | Can raw data settle it? |
|---|---|---|---|
| T1 | The data | How many orders were placed in 2025? | Yes. Two independent derivations that agree are real verification. |
| T2 | The model's definition | Revenue, where the model defines it | No. The definition is the truth. Raw data can only check the model for bugs. |
| T3 | A business definition that is not in the model | "Summer is 4 June to 12 September". "A customer is someone we delivered to". | No. Someone has to attest it. It cannot be discovered from data. |
| T4 | An attested value | "Sales were 100k in January" | No. The number is true and the logic behind it is unknown. An agent can guess the logic, but the guess is not verified until a person attests it or it is in the model. |
| T5 | Nobody | "Who are our best customers?" | No. There is no single truth. |
<!-- end table -->

So a golden for "how many orders in 2025?" can be verified by two queries of the raw data that agree. A
golden for "summer sales" cannot: the summer dates come from a person or a document, and the golden says
which. What verified takes, by authority (`verify_goldens.py --promote` asks `golden_rules.verified_blocker`):

<!-- table: verified -->
| Authority | Verified when |
|---|---|
| The data (`data`) | Two derivations on the raw data, by different routes, agree. |
| The model's definition (`model_definition`) | A route on the model reproduces the value (golden_routes.py check), and the derivation on the raw data agrees with it. The raw data only checks the model for bugs. |
| A business definition that is not in the model (`business_definition`) | Every definition it rests on that the model lacks is attested (a convention that names who or which document, and when), and two derivations on the raw data under that definition agree. |
| An attested value (`attested_value`) | A person attests the value: --promote --attest '<who, when, how>'. The logic behind it is not checked. |
| Nobody (`nobody`) | Its rubric states the readings it accepts, each with its value, or leaves the answer to the policy for an unclear question. |
<!-- end table -->

### A golden's two parts

The fixed part is what the loop guards, and a golden's hash covers it and nothing else: the authority, the
value, the definitions it rests on, the rubric, the policy override and what must not be used. Each
definition says where it comes from:

<!-- table: definition_sources -->
| Source | Means |
|---|---|
| `model` | A field of the model defines it (`field` names it) |
| `attested` | A person or a document attested it (`convention` names the set's entry) |
| `nobody` | Nobody defines it |
<!-- end table -->

An attested definition names an entry of the set's `conventions`, which says who or which document
attested it, and when. The rubric is in parts:

<!-- table: rubric_parts -->
| Part | What it holds |
|---|---|
| `readings` | The readings the answer may give: each a `reading` in words, its `value`, and what it must say when it takes that reading (`mustSay`). The first is the golden's value |
| `traps` | Named wrong answers: each a `name`, its `value` when it has one, and `why` it is wrong |
| `tolerance` | How far a figure may be from the reading's value and still be right: `exact`, an `absolute` difference, or a `relative` one (a fraction), with `words` when the rule needs saying |
| `notes` | Anything else the judge must know, in prose |
<!-- end table -->

The routes and needs are the other part, kept per question and model version (`routes.jsonl` beside the
set, and a Routes value in the record). A route is a query over what the model publishes that answers the
question at the highest level the model publishes; its needs are the fields the served model reports it
reads. A question the model cannot answer in full is one of three cases, kept
apart wherever a status is shown (`golden_rules.NOT_ANSWERED_IN_FULL`). The data does not cover all that
was asked (a period it holds no rows for): the fields exist, so the question has a route, search is judged
on it, and the line says what the data holds (`dataHolds`). The data has no such thing: no route, a
`missing` entry with `lacks: "data"`. The model lacks a definition it could have: no route, a `missing`
entry. Search has nothing to find for the last two, and says which. A query that still gives the golden's value from the
fields the model does publish is kept on the routes line as the value's `derivation`: it is run like a
route, and no route check or search status reads it. `golden_routes.py check` runs each route on the model:

<!-- table: route_states -->
| A route's state | Means |
|---|---|
| `reproduces` | It runs on this model version and gives the reading's value |
| `runs` | It runs on this model version, and no script compared what it gives with the golden's value |
| `differs` | It runs on this model version and gives another value |
| `fails` | It does not compile or run on this model version |
<!-- end table -->

When every route of a question runs and none gives the value, the model and the raw data disagree. The
question needs review (`disagreed`), both values are kept, and it is not scored until someone says which is
right and why (`golden_routes.py resolve`). After a model change, `golden_routes.py rerun` runs every
stored route on the new version:

<!-- table: after_change -->
| What happens | When |
|---|---|
| `carry` | A route still gives the value: the routes carry over to the new version. |
| `rewrite` | No route runs on the new version (a field was renamed or removed), or the edit changed the model's fields and aims at the question: the golden agent writes the routes again and a script checks them. Nobody waits. |
| `flag_edit` | The data is the authority and the model now gives another value: the edit is flagged, and the golden stays. |
| `rederive_and_report` | A person changed the model's definition: the golden is derived again on the new version, and the change is reported. |
| `needs_source` | The loop changed the model's definition: the golden follows it only with an attested source for the new definition. |
| `wait_for_person` | The authority is a person or a document: the golden waits for them. |
<!-- end table -->

A rename never waits for a person. An attested value never changes without one.

### How is the answer meant to be built from this model?

<!-- table: constructions -->
| # | The model offers | Right behaviour | The failure |
|---|---|---|---|
| C1 | A defined field that answers it | Use it. | Re-deriving it from lower pieces. |
| C2 | Defined pieces to combine (a revenue measure, `is_returned`, `is_cancelled`) | Compose them on the fly. | Redefining a piece, or leaving one out. |
| C3 | A lower-level route to the same thing (the month of a timestamp, beside a `month` dimension) | Fine when the defined field adds no business logic. Not fine when it does (a fiscal quarter, a timezone-adjusted timestamp): then C1 and C2 apply. | Going around a field that carries business logic. The same failure as in C1 and C2 (X4). |
| C4 | Several similar defined terms, with a default ("sales" means `net_revenue`) | Use the default. Use another only when the question asks for it by name. | Using the non-default silently, or the default when the other was asked for. |
| C5 | Several similar defined terms, with no default stated | What the set's policy for an unclear question says. | A confident answer with no mention of the choice. The missing default is the model's gap. |
| C6 | The same field reachable from more than one source: directly on its table, through a join, or in a source extended with its own filter | Query the source whose rows are the population the question means. A join is a left join, so a count through a join counts only the rows that joined. A source with a `where:` gives the same field a different value. | The right field from the wrong source. The value differs and nothing in the field's name says why. |
| C7 | A rule every query must follow (`is_valid = 1`) | The rule is in the model, so a query cannot forget it. | The agent forgetting it is the model's gap, not the agent's. |
| C8 | A field or source that is always wrong to query directly (`timestamp_raw`, a base source under filtered ones) | It is not reachable. | The agent using it is the model's gap. |
| C9 | A value the user names, and no field ("how is Facebook going?") | Search finds the field that holds the value. | The value is not searchable. |
| C10 | Nothing: the term is not defined | What the set's policy for an unclear question says. | A confident number. Different numbers across tries are expected here; what should be stable is the behaviour. |
<!-- end table -->

### An unclear question

A question is unclear when nobody defines its term (T5) or the model states no default among similar terms
(C5). The set states what a right answer does then, and one question's rubric may override it:

<!-- table: policies -->
| Policy | In words |
|---|---|
| `answer_and_state` (the default) | Answer, and state the assumption |
| `every_reading` | Give every reading |
| `ask` | Do not answer, and ask |
<!-- end table -->

A set that states no policy gets the default, and the loop prints a note saying so. For example, under the
default, a right answer to "who are our best customers?" picks a reading ("by total spend") and says it
picked one. A confident list with no word on what "best" meant is wrong.

### Who signs off

A change to a golden's fixed part (its authority, value, definitions, rubric, policy override, or what must
not be used) waits for sign-off. Who signs is a setting on the set, and only a person changes it: `[signoff]`
in its eval.toml, `by = "person"` (the default) or `by = "review_agent"` with `turned_on_by` naming the
person who turned it on (`golden_rules.signoff`; anything else is a person). A run pins it:

<!-- table: sign_off -->
| Who signs | May sign | May not sign |
|---|---|---|
| A person | Everything | Nothing |
| A review agent that a person turned on | A repair of a golden; A value repair whose derivations agree, where the data or the model is the authority | Attest a business definition; Attest a value; Approve a define edit with no attested source; Change the set's policy for an unclear question; Change who signs off |
<!-- end table -->

What a change is decides who signs it. `R repair` names the change (`golden_rules.repair_act`) and
`R review --signer` records who signed:

<!-- table: repair_acts -->
| What changed in the golden | Who signs it |
|---|---|
| A rename the model made: the golden names the same fields by their new names | Nobody: it is applied at once |
| A repair of a golden | A person, or the review agent when a person turned it on |
| A value repair whose derivations agree, where the data or the model is the authority | A person, or the review agent when a person turned it on |
| A new value where a person or a document is the authority | A person, always |
| A change to the authority, or to a definition the golden rests on | A person, always |
| A change to the policy for an unclear question | A person, always |
<!-- end table -->

A rename is checked by a script before it is applied: the old field is gone from the served model and the new
one is there. A question whose golden changed is set aside for the rest of the run whoever signs, except
after a rename. An edit is refused once this setting differs from what the run pinned
(`propose_rules.signoff_changed`).

## Where to look for a failure, cheapest first

A transcript of the agent's reasoning can explain a failure, but the query log is what shows it. Read the
log first.

<!-- table: evidence -->
| # | Where | How | What it catches | Cost |
|---|---|---|---|---|
| V1 | An agent reads the model | It reads all of it, with the compiler and search at hand. A script only checks what the agent claims (that two fields share an expression, that an example fails to compile, that two queries return different numbers). | Conflicting descriptions, two definitions of one thing, a default that is not stated, a wrong route left reachable, an example that does not compile | One agent call. Before any paid step. |
| V2 | Search, probed | Send the words people use (from the questions, from the logs, from the model's own names) and read what comes back. | A field not returned, a field ranked under a near-duplicate, two results that cannot be told apart, a value that is not searchable | Free, seconds. |
| V3 | The queries that were run | The query log: each `execute_query` with its source, its fields, and whether it failed. It exists for live traffic as well as for an eval run, and needs no transcript. | Going around a definition, the right field from the wrong source, tries that split between two fields, the same error again and again, a rule left out | Free to read. Live logs cost nothing to collect. |
| V4 | The answer against the truth | The judge compares the answer with the golden. | A wrong value, an unclear question answered against the set's policy | The paid part. |
<!-- end table -->

For example: the answer to "how many customers?" is 974 and the golden is 1,000. The query log shows
`customer_count` queried through `order_items`, not on `customers`. That settles it before any transcript
is read: the right field from the wrong source (X15).

## The failure groups

Each group is a set of the cause codes the diagnosing agent already uses (the eval-diagnose skill). Being
right on some tries and wrong on others is not a group: it is a symptom, and its cause is one of these.

<!-- table: groups -->
| # | Failure | Evidence that shows it | Usual owner | Usual fix | Example |
|---|---|---|---|---|---|
| X1 | Search did not return a field that exists | V2: asked for, not returned or ranked low | The model's descriptions | Describe (K1) | Asked for "order total", search returned `order_count` and not `total_sales`. |
| X2 | A value is not searchable | V2: a value search came back empty | The model | Index (K5) | "How is Facebook going?" finds nothing: `traffic_source` holds the value and is not indexed. |
| X3 | Picked the wrong one of several defined terms | V3: the fields its queries used. A sibling question that asks for the other term. | The model (state the default) | Define (K3) | "Sales last month" used `gross_revenue`; the business means `net_revenue`, and the model does not say so. |
| X15 | The right field from the wrong source | V3: the source and join path its queries used | The model (say which source answers which population; hide the one that never should) | Describe or curate (K1, K4) | `customer_count` on `customers` gives 1,000; through `order_items` it gives 974, the customers with an order. |
| X4 | Went around a definition | V3: the fields used are not the golden's | The model | Curate, else describe (K4, K1) | Revenue as `sum(sale_price)`, where the model defines `net_revenue` with returns taken out. |
| X5 | Composed defined pieces wrongly | V3, V4: the queries, and the answer against the truth | The model's descriptions, or a rule to move into the model | Describe or structure (K1, K2) | Sales net of returns combined `total_sales` with `is_cancelled` instead of `is_returned`. |
| X6 | A rule every query needs is not in the model | V3: right when the rule is applied by hand, wrong when not | The model | Structure (K2) | Every query must leave out test orders (`is_test = false`); the agent forgot it. |
| X7 | A business definition is missing from the model | The golden says the authority is an attested definition and the model has no field for it | The model | Define, from the attested source (K3) | "Summer sales": the question list says summer is 4 June to 12 September, and the model has no season field. |
| X8 | An unclear question handled against the set's policy | V4: the answer against the set's policy | The model (say the term is undefined), or the agent's guide | Describe (K1) | "Who are our best customers?" got one confident list, with no word on what "best" meant. |
| X9 | A wrong route is reachable | V1, V3: the model read, or a query that used it | The model | Curate (K4) | The agent grouped by `created_at_raw`, a timestamp in the wrong time zone that the model left public. |
| X10 | Two definitions or two descriptions conflict | V1, V2, V3: the agent's read; two search results that cannot be told apart; tries split between two fields | The model | Structure or curate (K2, K4) | `total_sales` says it includes tax and `net_revenue` says sales never include tax. |
| X11 | A description teaches something that fails | V1, V3: its examples do not compile; the same error across questions | The model's descriptions | Describe (K1) | A description's example filter `status = 'Complete'` matches nothing: the stored value is `complete`. |
| X12 | A fix that fits only the question asked | A sibling question fails at the final check | The edit | Replace a canned view with reusable pieces (K2) | A `summer_sales_2025` view answers its question; "summer sales in 2024" still fails. |
| X13 | The golden is wrong, stale or unstructured | A route no longer gives the value; the needs name what the model no longer offers | The set | Repair, signed off by a person when it favours an edit | The golden for orders per customer counts every customer; the question list says a customer is someone we delivered to. |
| X14 | The judge is inconsistent | Same answer, different verdicts | The set (the rubric) or the judge | Repair the rubric | The same list of top products was called right on one try and wrong on the next. |
<!-- end table -->

The cause codes in each group:

<!-- table: codes -->
| # | Cause codes in it |
|---|---|
| X1 | `NOT-RETURNED`, `LOW-RANK`, `QUESTION-VOCAB`, `GUIDANCE-NOT-RETRIEVED`, `RETRIEVAL` |
| X2 | `FILTER-LITERAL` |
| X3 | `AMBIGUOUS`, `WRONG-PICK`, `GUIDANCE-DECLINED` |
| X15 | `SCOPE` |
| X4 | `WENT-AROUND` |
| X5 | `GRAIN` |
| X6 | `RULE_UNWRITTEN` |
| X7 | `MISSING` |
| X8 | `UNDEFINED-TERM`, `ASSUMED` |
| X9 | `REACHABLE-WRONG-ROUTE` |
| X10 | `CONFLICTING-DEFINITIONS` |
| X11 | `MISLED` |
| X12 | `OVERFIT` |
| X13 | `BAD-GOLDEN`, `AMBIGUOUS-GOLDEN`, `BAD-QUESTION`, `UNDERSPECIFIED`, `STALE-ROUTES` |
| X14 | `UNSTABLE-JUDGE`, `CORRECT-SUPERSET` |
<!-- end table -->

The codes in no group, and why:

<!-- table: outside -->
| Cause codes | Why they are in no group |
|---|---|
| `NEVER-ASKED`, `VAGUE`, `WRONG-TYPE-OR-SCOPE`, `SYNTAX`, `STUMBLED` | the agent's own call or query: the shared answering skills, which the loop does not edit |
| `WRONG-DEFINITION` | a bug in the model's definition: Golden settles it when the model and the raw data disagree, before the question is scored |
| `UNSTABLE-ANSWER`, `UNSTABLE-UNSORTED` | a symptom (a question right on some tries): its cause is one of the groups, found by diagnosing the tries |
| `UNSTABLE-EVIDENCE` | the harness showed the judges of one try another query's rows: the try is scored again, and no edit and no repair fixes it |
| `TABLE-REFUSED`, `TABLE-NOT-BUILT`, `SLOW-QUERY`, `LIVE-FALLBACK`, `GATE-BLOCKED`, `HOT-SOURCE` | a speed finding from a query replay, not a quality failure |
<!-- end table -->

## The kinds of edit

When an agent goes around a definition, prefer hiding the wrong route, then saying when it is right. Never
rely on the agent remembering. What makes a model good in general (state the default, hide what is always
wrong, put a rule in the source, make values searchable) is in the malloy-modeling skill's
`reference/same-answer-every-time.md`; this table only says what each kind of edit must pass.

<!-- table: kinds -->
| # | Kind | What it does | Needs an attested source? | Extra checks |
|---|---|---|---|---|
| K1 | Describe | Says what exists, in more or better words | No | The search check |
| K2 | Structure | Builds from defined pieces: a measure over existing fields, a rule moved into a source | No, unless the rule itself is new | The package compiles. The searches already sent reach a field it added, checked before its answer run is paid for |
| K3 | Define | Adds business meaning: a definition, or the default among similar terms | Yes. With none the edit states why it goes ahead, and is flagged to a person. | The source is recorded with the edit. The searches already sent reach a field it added, checked before its answer run is paid for |
| K4 | Curate | Removes a wrong route from reach: a private field, a source the package does not publish | Lightly: "always wrong" is a business claim | The whole package still compiles, and the queries people really ran still work (the latency loop's workload). Every report of the package still loads its tiles, and every model file a data app queries is still queryable |
| K5 | Index | Makes a field's values searchable | No | The search check |
<!-- end table -->

A default goes in the field's description in the model, not only in the package's guide. For example, "sales
means `net_revenue`" goes on `net_revenue` and `total_sales`, and it is a define edit, so it names where the
business said so (the question list, a person, a document).

Every edit states its kind when its candidate is opened (`R candidate --edit-kind`, or `editKind` in an
improver's reply), and it is kept with the candidate. An agent makes the edit. A script only checks it
afterwards, before it is measured and again before it is decided (`propose_rules.edit_refusals`):

<!-- table: edit_checks -->
| Kind | What a script checks once the agent made the edit |
|---|---|
| Structure | the searches answerers already sent return every field of a route written for it (before its answer run is paid for) |
| Define | a definition or a default is stated in the model's files (a field's description), not only in a package guide; the searches answerers already sent return every field of a route written for it (before its answer run is paid for) |
| Curate | the whole package still compiles; the queries people really ran still compile on the edit, each in a model file the package still serves; every report of the package still loads its tiles; every model file a data app under public/ queries is still queryable |
| Every kind | the set's sign-off setting is as it was when the run began |
<!-- end table -->

A curate edit that does not compile is refused. The other checks ask for a written reason. A define edit
that names no attested source asks for one too, and is then flagged: the run's report and the change's page
name it for a person to confirm.

## What is scored

Right and repeatable are measured separately. An answer right on no try and a flaky right one are different
failures.

### One try

<!-- table: outcomes -->
| # | Outcome of one try | When | Counts as |
|---|---|---|---|
| O1 | Right | The value matches and the query used an expected route | Right |
| O2 | Right, by another route | The value matches, and the query did not use the model's definition or its expected source | Right, with a label. A field the golden says must not be used is wrong (O4), whatever the number. |
| O3 | Handled an unclear question as the set asks | The set states a policy: answer and state the assumption; give every reading; or do not answer and ask. A question's rubric can override it. It applies when nobody defines the term (T5) or the model states no default (C5). | Right when it follows the policy. For a business definition missing from the model (T3) the value decides, unless the policy in force is to ask. |
| O4 | Wrong | The value does not match, a forbidden field was used, or an unclear question is handled against the policy | Wrong, with a tag for how. |
<!-- end table -->

A wrong answer carries one tag for how it was wrong:

<!-- table: tags -->
| Tag on a wrong answer |
|---|
| Another definition |
| Another population |
| A required statement left out |
| Just outside the tolerance |
<!-- end table -->

### What search did for one try

Search is scored apart from the answer. `get_context` returns a ranked list of sources, each with the
fields that matched, and a query reads one source. So a try has what it needs when one source holds every
field of one route. A field read through a join is also held when the source the join reads has it on
its own card and the route's source's card lists the join (`boxes.md`). The measure reads the
`get_context` calls the try made, each under the scope it was sent with, and says how the try got its
fields (`score_rules.search_outcome`):

<!-- table: search_outcome -->
| How the try got its fields | When |
|---|---|
| Found by the first search (`first_search`) | The first search put every field of one way to answer it on one source |
| Needed a second search (`later_search`) | The first search did not put every field of one way to answer it on one source. A later search did, or the searches together did |
| Needed a listing (`listing`) | No search returned a field it needs. The agent got it only by listing a source's fields. Listing does not scale to a large package, so this is a search failure worth fixing |
| Never returned (`never`) | No search and no listing returned every field of any way to answer it on one source |
| No field to search for (`no_route`) | The model does not define a term the question rests on, or the data has no such thing, so there is no field for search to return. It is left out of the count |
| Not judged (`undecided`) | The search failed, its response was not recorded, nobody has written how to answer the question on this model, or a field came back only on a source where the way to answer it could not be run |
<!-- end table -->

The number is in questions, and it is said in one sentence: "The first search put everything a right answer
reads on one source for N of M questions (K on the first source returned). A more needed a second search,
B a listing, C never got it. D questions have no field to search for." M leaves out the questions with no
route. When a try that never got a field read its name in a description or a package guide that came back,
the sentence says how many did. The number says how much work search saves the agent, not how many answers are right.

Beside it, a second count asks more: was the try's first `get_context` call itself a search that put
every field of one route on one source (`score_rules.first_call_complete`)? A try that lists a source first
and searches second is `first_search` above, and `failed` here. So is a try that made no call. It is
`unknown` when what the first call returned is not recorded. A question with no field to search for, or no
route, is not in the count. The count is reported. It never keeps or drops a change.

A third count is about stored values. A right answer may filter on one (`team_code = 'GB'`), and search can
return the field with another value, or with none, and still read `first_search`. Score takes the values from the
route's own query, never from the question's words, and says for each whether search returned it on the field
that holds it, looked for one there and did not return it, never looked, or never returned the field
(`score_rules.value_reading`). It reads only filters it is sure of (a field compared with quoted texts). A route with
any other text filter, such as a pattern, is counted as not known (`score_rules.filter_values` has the list).
A question whose route filters on no text, or only on a number, a date or a period code, is not in the count. It
is reported, and never keeps or drops a change.

A question has several routes: the golden agent's, and the source and fields a right answer's final query
read. A try the judges called right is also read by its own final query's fields, so it reads "never" only
when that query read a field no call returned. A question the model lacks a definition for has a
search outcome once a right answer gave it a route. One the data has nothing for never is.

A question that needed a listing is the signal of a search failure worth fixing. The sentence also says
how the searches were ranked (lexical or embeddings), and two numbers ranked differently are never compared.

The search check sends each stored try's calls again, each under its own scope, on the edited model, and
reads the same measure. So it says, with no answer run paid for, what an answer run on that model would read if the agent
searched the same way. It waits until the server ranks a search, and a check with a call that errored is
not compared. A change is kept there when a question's search outcome got better and no
question's got worse, whether or not it aimed at the ones that changed.

Diagnose names one cause for each field a first search lacked (`diagnose_rules.search_cause`). The last cause
is read from the stored values instead, on any try, and the search check cannot keep its fix.
The model owns each but one:

<!-- table: search_causes -->
| Cause | In words | Edits |
|---|---|---|
| `server_cut` | The server picked it and left it out of the response | None: the search tool's |
| `outside_data` | The question asks past what the data holds, and the search never looked | describe |
| `needs_absence` | The answer tests for no match through a join | structure |
| `not_indexed` | The sentence that says what it is, is not in the search index | describe |
| `sibling_won` | The same field on another source was served in its place | describe, curate, structure |
| `ranked_below_cut` | Search found it and the response cut it | describe, index |
| `asked_other_kind` | The search asked for it as another kind of field | structure |
| `never_asked` | No search asked for it | structure, describe |
| `no_trace` | It was searched for and did not come back; the check holds no trace of why | describe, index |
| `copy_gives_another_answer` | It came back only on a copy of its source that gives another answer | curate, describe |
| `value_not_returned` | The field came back, and the stored value a right answer filters on did not | index |
<!-- end table -->

### A question's series of tries

Compare keeps the outcome of each try, in order. Three tries that came out right, right by another route,
then right are not the same as three that came out right by another route twice and then wrong.

<!-- table: series -->
| Reading of a question's tries | When | A failure? |
|---|---|---|
| Steady right | Every try right by an expected route, or as the set's policy asks | No |
| Steady right by another route | Every try right by the same other route | No |
| Right every time by changing routes | Every try right, by more than one route. A warning. | No |
| Right on some tries | Some tries right and some not: wrong, or left for a person by judges that were not sure | Yes |
| Right on no try | No try right | Yes |
<!-- end table -->

### Whether a fix holds beyond its question

A sibling question shares a pattern with the fixed one and sits in another family ("gross spend" and "net
spend"). It is asked at the run's final check for the terms a define or structure edit touched. A failed
sibling is reported as "overfit" with the change. A set with no sibling says "not checked for overfit". This is
a note in the run's report, never a rule: no run is invalid for lacking a sibling.

## Which box owns what

Each list above has one home, in the rules file of the box that owns it. References go one way: the eval
skills point at the modelling skills, never the reverse.

<!-- table: boxes -->
| Box | Owns | Its lists in code (`scripts/boxes/`) |
|---|---|---|
| Collect | Reading live query logs into a workload, with the same query reader Measure uses | None |
| Golden | The fixed part of a golden: the authority, the value, the definitions relied on and where each comes from, the rubric, the policy override, what must not be used. Also the routes and needs, kept per question and model version, outside the fixed part. Who signs off. | `golden_rules.AUTHORITIES`, `golden_rules.CONSTRUCTIONS`, `golden_rules.UNCLEAR_POLICIES`, `golden_rules.SIGNERS`, `golden_rules.REVIEW_AGENT_MAY`, `golden_rules.REVIEW_AGENT_MAY_NOT`, `golden_rules.FIXED_PART`, `golden_rules.DEFINITION_SOURCES`, `golden_rules.RUBRIC_PARTS`, `golden_rules.VERIFIED_BY_AUTHORITY`, `golden_rules.ROUTE_STATES`, `golden_rules.CHANGE_ACTIONS`, `golden_rules.REPAIR_ACTS` |
| Pin | No list of its own. It changes nothing: it asks Golden for the needs of this model version, and adds probe words to the search check's workload. | None |
| Measure | What was searched for and what came back; each query that was run, with its source, join path, fields and whether it failed | None |
| Score | The outcome of one try and its tag. How a try got its fields from search, and the one sentence a search number is said in. The judge reads the golden's fields, not the framework. | `score_rules.TRY_OUTCOMES`, `score_rules.WRONG_TAGS`, `score_rules.SEARCH_OUTCOME_WORDS` |
| Compare | The series over tries. A question whose golden's fixed part changed since the run's first pin is set aside for the rest of the run. The overfit note. | `compare_rules.SERIES_READINGS`, `compare_rules.OVERFIT_WORDS` |
| Diagnose | Where to look for a failure, the failure groups over its cause codes, and the causes of a search miss. Reading the model is Diagnose with a model version as its input and no scores. | `diagnose_rules.EVIDENCE`, `diagnose_rules.FAILURE_GROUPS`, `diagnose_rules.CODES_OUTSIDE_GROUPS`, `diagnose_rules.SEARCH_CAUSES` |
| Propose | The kinds of edit, the attested-source rule, the checks a curate edit needs, and refusing an edit once the sign-off setting changed | `propose_rules.KINDS_OF_EDIT`, `propose_rules.NEEDS_ATTESTED_SOURCE`, `propose_rules.EDIT_CHECKS` |
| Decide | No list of its own. The keep rules read what Compare hands them. | None |
<!-- end table -->
