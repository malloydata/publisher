-- The stored results: 14 typed tables, 152 columns. One table per thing a box reads or writes.
-- Every row is complete when it is written, with one stated exception (query_change, below).
-- Keys are in [brackets]. After each column: who reads it.
--   Q1..Q15 = the chat questions in questions/questions.md
--   page    = a page of the results app (Overview, Quality, Latency, Change, Run, Question, Set)
--   loop    = the loop choosing its next step or resuming
--   box     = a box's script or agent reads it as its input

-- ---------------------------------------------------------------- Pin: what people own
create table question (            -- [question_id]  one row per question of a set. 8 columns.
  question_id   varchar,           -- key: the package and the id in its set, as sales:q1. Every quality table joins on it.
  target        varchar,           -- the package the question is about. Every page filters by it.
  question_text varchar,           -- Measure asks it. Q2 Q7 Q10 Q13, Question page.
  givens        varchar,           -- who is asking, as the givens the caller holds, JSON: {"REGION": "West"}. Null when the answer does not depend on it. They go
                                   -- with every search and query for the question, the golden's too. Question page.
  split         varchar,           -- working | holdout. loop: holdout results are never shown to the conducting agent. Quality page.
  status        varchar,           -- active | retired. Pin measures only active ones. Set page.
  source        varchar,           -- log | person | import: where the question came from. Set page.
  times_asked   integer            -- how often the logs show it. Null unless it came from logs. Set page.
);
create table golden (              -- [question_id, version]  the right answer. Old versions stay, so an old run shows the golden it was scored against. 11 columns.
                                   -- Exactly one version of a question is not replaced or retired; checked on write. The loop writes nothing here but query_gives.
                                   -- Read by Score, by people, and by the conductor for working questions only. Never by an answering agent.
  question_id   varchar,           -- key.
  version       integer,           -- goes up when a person changes the golden. verdict.golden_version joins to it. Q9.
  golden_value  varchar,           -- the right answer. Score, Set page.
  golden_query  varchar,           -- the query on the model that gives it. Null when the golden has only a rubric. Score, Set page.
  scoring_notes varchar,           -- the set's rubric: what counts as right. Score; Diagnose and Propose for working questions. JSON.
  logic         varchar,           -- what was said of each piece of logic the query writes itself: does it belong in the model or in the
                                   -- query, and why. JSON. Diagnose.
  own_logic     varchar,           -- what the query works out by itself because the model does not define it. Null for nothing. Question page.
  query_gives   varchar,           -- what the query gave on the best model of the last run, or when it was imported: "the approved value", or
                                   -- "another value" or "nothing" and why. loop: an edit that moves a query away from its value is refused. Question page.
  status        varchar,           -- proposed | approved | replaced | retired. Q4 Q15. Pin refuses a set with an unapproved golden.
  approved_by   varchar,           -- Q4.
  approved_at   timestamp          -- Q4.
);
create table query (               -- [query_id]  a logged query the latency loop times. 7 columns.
  query_id     varchar,            -- key: a hash of the package, the text and the givens, so the same query keeps its id across runs.
  target       varchar,            -- Latency page filter.
  query_text   varchar,            -- Measure runs it. Q5 Q14, Latency page.
  givens       varchar,            -- the parameter values it ran with, JSON. Null for none. Without them a replay is a different query. Measure.
  model_path   varchar,            -- the model file it ran against. Measure sends it there again.
  source_name  varchar,            -- the source it reads. Latency page groups by it. Propose (which table would serve it).
  runs_per_day double              -- how often the logs show it. Q14 (time a day), Pin picks the costliest.
);
create table run (                 -- [run_id]  one run of a loop, with everything it pinned. 22 columns.
                                   -- Written at Pin, and written again under the same key when the run ends.
  run_id             varchar,      -- key.
  kind               varchar,      -- measure_quality | improve_quality | measure_latency | improve_latency. loop, every page.
  target             varchar,      -- every page.
  base_model_version varchar,      -- the model the run started from: its "before". Q1, loop.
  final_model_version varchar,     -- the model the run ended on: the last kept change's, else the base. Q2 Q14 ("now"), Overview, the next run's Pin.
  served_version     varchar,      -- latency only: the published version the run's queries were sent to. The next run times it again
                                   -- beside the new one. Null when the server has no versions.
  set_version        varchar,      -- hash of the questions and goldens pinned. loop: a new set version means measure "before" again.
  query_ids          varchar,      -- latency only: the queries pinned, a JSON list. Null for a quality run. Compare: the same queries on both sides.
  answerer           varchar,      -- answering model, and the claude CLI it ran on. Run page. Two runs with different answerers are not compared.
  judge              varchar,      -- judging model. Run page. Same reason.
  search_mode        varchar,      -- how the server searched (semantic | lexical). Run page. Same reason.
  server_version     varchar,      -- the release of the server that answered. Run page. Same reason.
  loop_version       varchar,      -- the version of these scripts and guides. Run page.
  goal               varchar,      -- latency only: faster | cost. What a person wants from the tables. Propose orders and recommends by it, Decide keeps by it.
  usd_per_tib        double,       -- the warehouse's price for data read. BigQuery's list price when nobody set a price and the queries ran there.
                                   -- Null when it does not bill by bytes read. The model works out every dollar of a query from it and the bytes.
  usd_per_compute_hour double,     -- the warehouse's price for running time, pinned at the start. Null when it does not bill by time. A run
                                   -- has this or usd_per_tib, not both. A query has no bill of its own there, so its dollars are a rough figure.
  store_usd_per_gb_month double,   -- latency only: the price of keeping stored tables, where they are kept. BigQuery's list price as above. Null: not known.
  store_usd_per_compute_hour double, -- latency only, managed storage only: the price of reading and building there. Null: not known, or not that store.
  status             varchar,      -- running | ended | waiting_for_person | failed. loop (is a run open), Q15, Overview.
  stop_reason        varchar,      -- why it ended or what it waits for. Q15, Overview.
  started_at         timestamp,    -- Q1 Q3 (which run is the last), every history chart.
  ended_at           timestamp     -- Q11.
);
-- ---------------------------------------------------------------- Measure
create table answer (              -- [run_id, model_version, question_id, try_n]  one try at one question. 10 columns.
  run_id        varchar,
  model_version varchar,           -- the model that was served for this try.
  question_id   varchar,
  try_n         integer,           -- 1, 2, 3: the score of the model reads these. 4 to 9 are extra tries of a question that slipped, or is only sometimes wrong,
                                   -- asked to decide an edit. They settle that edit (decision.reason), and are in no score. Read with every try.
  status        varchar,           -- ok | cut_off | error | not_counted (it used something an answering agent may not). loop: a try that is not ok is asked again once.
  answer_text   varchar,           -- Score, Diagnose, Q10, Question page.
  final_query   varchar,           -- the last query the agent ran. Diagnose, Q10.
  measures      varchar,           -- "all used", or the measures of the golden's query that final_query does without, each with whether search had returned
                                   -- it: "orders.total: not returned". Null when there is none to compare. It changes no verdict. Diagnose, stage 1, Question page.
  answer_seconds double,           -- how long the try took. Q11.
  usd           double             -- Q11.
);
create table transcript_step (     -- [run_id, model_version, question_id, try_n, step_n]  one step of an answering agent's transcript. 9 columns.
                                   -- Saved with the answers, for a person to click into. The judge is given it; the loop never prints it.
  run_id        varchar,
  model_version varchar,
  question_id   varchar,
  try_n         integer,
  step_n        integer,           -- 1, 2, 3 ... in the order it happened.
  kind          varchar,           -- said | tool_call | tool_result | asked (the loop asked for the final answer. is_error: that brought none).
  tool          varchar,           -- the tool's name, for a call and its result.
  is_error      boolean,           -- the tool call failed.
  text          varchar            -- what was said, what was sent (JSON), or what came back. Whole; where the host cuts it, it says so.
);
create table search_result (       -- [run_id, model_version, question_id, try_n, search_n, sent_by]  one search request and what came back. 11 columns.
                                   -- How search did on a try is read from here: missing is null on its first search (found at once), on its last (found later), or never.
                                   -- Stage 1 sends the first measurement's requests again on each edit and reads only this table.
  run_id        varchar,
  model_version varchar,           -- the model that answered the search.
  question_id   varchar,
  try_n         integer,           -- the try whose agent first sent it.
  search_n      integer,           -- 1, 2, 3 ... in the order the agent sent them.
  sent_by       varchar,           -- agent (while answering) | loop (the same request sent again, no agent). Compare never mixes them up.
  targets       varchar,           -- what was asked: the whole request as JSON, so it can be sent again as it was.
  returned      varchar,           -- JSON list of the entities that came back, best first. Null when the search failed.
  found         varchar,           -- the needed fields this search returned.
  missing       varchar,           -- the needed fields the try still lacked after this search. Its last search says what search never returned.
  causes        varchar            -- sent_by loop, on the try's last search: of the needed fields that came back on this model or on the one the edit was made to, not on
                                   -- both, whether a search of the try asked for each: "orders.region: NEVER-ASKED" or "orders.total: NOT-RETURNED", as in verdict.missed.
                                   -- The search stage counts no field that none asked for. Null when there is none or it is not known. Decide.
);
create table query_time (          -- [run_id, model_version, query_id, repeat_n]  one timed run of one query. 10 columns.
  run_id        varchar,
  model_version varchar,           -- in the run after a publish a query has rows for the old model and for the new one.
  query_id      varchar,
  repeat_n      integer,
  ms            double,            -- Q5 Q14, Compare.
  bytes         bigint,            -- bytes the database read. Latency page, Propose (cost).
  rows_hash     varchar,           -- Compare: are the rows the same as before.
  served_from   varchar,           -- database | stored_table. Latency page: did the new table answer it.
  answered_by   varchar,           -- which stored table answered, JSON: its tableId, kind, source and grain. Null when the database did.
                                   -- Decide: only the picked table gets the credit.
  error         varchar            -- loop: a failed timing is not compared.
);
-- ---------------------------------------------------------------- Score
create table verdict (             -- [run_id, model_version, question_id, try_n]  the judge's verdict on one try. 11 columns.
  run_id         varchar,
  model_version  varchar,
  question_id    varchar,
  try_n          integer,
  golden_version integer,          -- the golden it was scored against. Q9.
  outcome        varchar,          -- right | wrong | not_sure. Every quality number. loop.
  reason         varchar,          -- the judge's reason. Diagnose, Q2.
  doubt          boolean,          -- the judge doubts the golden. The verdict still stands. Q9, Decide.
  doubt_reason   varchar,          -- Q9.
  missed         varchar,          -- each needed field no search of the try returned, and why: "orders.region: NEVER-ASKED" when none asked for what it
                                   -- means, "orders.total: NOT-RETURNED" when one did. The judge says which, apart from its verdict and for right answers too.
                                   -- Null when none is missing or it is not known. Stage 1 works on NOT-RETURNED only. Diagnose, Run and Question page.
  usd            double            -- Q11.
);
-- ---------------------------------------------------------------- Diagnose
create table finding (             -- [run_id, model_version, question_id]  why a question is not right on every try. 6 columns.
  run_id        varchar,
  model_version varchar,
  question_id   varchar,
  cause         varchar,           -- from CAUSES in loop_core.py. Q2 Q12. loop: no candidate opens while a failing question has none.
  owner         varchar,           -- who owns the fix: model | set | agent | engine. Q12, Propose takes the model's.
  evidence      varchar            -- Q2, Change page.
);
-- ---------------------------------------------------------------- Propose
create table candidate (           -- [run_id, candidate_n]  one proposed change: a model edit or a stored table. 15 columns.
  run_id             varchar,
  candidate_n        integer,
  kind               varchar,      -- edit | table.
  stage              varchar,      -- search | answer: which stage decides it. Each stage counts its own. Null for a table.
  base_model_version varchar,      -- what it changes. loop.
  model_version      varchar,      -- the model with the change. loop: is the served model this one. Null for a table not yet published.
  title              varchar,      -- one line saying what changed. Q3, Change page.
  diff               varchar,      -- the change itself. loop puts the files back from it when the change is dropped. Change page.
  aims               varchar,      -- the question ids it aims at. Compare sets question_change.aimed from it.
  table_source       varchar,      -- table only: the source it stores. Q6, Latency page.
  table_spec         varchar,      -- what comes with it, JSON. Of a table what it holds: its grain, measures and filters. Of an edit the shorter
                                   -- queries it makes possible, {question: query}, for a person to put in the set or not. Change page, loop.
  stored_bytes       bigint,       -- table only: predicted size. Latency page.
  build_bytes        bigint,       -- table only: bytes one build reads, the cost to build. Latency page.
  build_ms           double,       -- table only: how long one build is predicted to take. What it costs on a warehouse that bills by time. Change page.
  refreshes_per_day  double        -- table only: how often it is built again. What a build costs and what the table saves a day are worked
                                   -- out in the model from this, build_bytes, query_change and the run's price: not stored.
);
-- ---------------------------------------------------------------- Compare
create table question_change (     -- [run_id, candidate_n, question_id]  one question, before and with the change. 10 columns.
                                   -- For a candidate of stage search, a "try" below is one needed field on one try that a search asked for, and "right" means it came back.
  run_id           varchar,
  candidate_n      integer,
  question_id      varchar,
  base_right       integer,        -- tries right before. Q13, Decide.
  base_tries       integer,
  candidate_right  integer,        -- tries right with the change. Q13, Decide.
  candidate_tries  integer,
  move             varchar,        -- gained | lost | same | not_compared. Q3 Q13, Decide.
  aimed            boolean,        -- the change aimed at this question. Change page.
  doubted          boolean         -- a verdict on either side doubts the golden. Decide works the result out with and without these.
);
create table query_change (        -- [run_id, candidate_n, query_id]  one query, before, predicted and measured. 11 columns.
                                   -- The exception to "complete when written": Propose writes base_ms and predicted_ms;
                                   -- Compare, in the run after the publish, writes the same key again with the rest.
  run_id       varchar,
  candidate_n  integer,
  query_id     varchar,
  base_ms      double,             -- Q5 Q6.
  predicted_ms double,             -- Q6. Null when the table was not predicted to serve this query.
  candidate_ms double,             -- Q5 Q6. Null until measured.
  base_bytes      bigint,          -- bytes the database read, the same three ways. Dollars are these times run.usd_per_tib.
  predicted_bytes bigint,
  candidate_bytes bigint,
  same_rows    boolean,            -- Decide: a query whose answer changed blocks the keep.
  move         varchar             -- faster | slower | same | noisy | not_measured. Q5, Decide.
);
-- ---------------------------------------------------------------- Decide
create table decision (            -- [run_id, candidate_n]  kept, dropped, or waits for a person. 12 columns.
  run_id         varchar,
  candidate_n    integer,
  result         varchar,          -- kept | dropped | waits. Q3 Q8 Q15, loop.
  reason         varchar,          -- the rule's reason. Q8.
  gained         integer,          -- as the rule counted them. Q1 Q8, Overview.
  lost           integer,          -- net is gained minus lost: worked out, not stored.
  written_reason varchar,          -- why the agent handed in no edit, or what a person has to state. A person's own words when one decides. Q8.
  decided_at     timestamp,        -- Overview history.
  decided_by     varchar,          -- script | agent | person. Change page.
  decided_in_run varchar,          -- the run that measured it. For a table this is the run after the publish. Run page, Q3.
  build_bytes    bigint,           -- table only: bytes the build read, beside candidate.build_bytes. Null when the server does not say. Change page.
  build_ms       double            -- table only: how long the build took, beside candidate.build_ms. Null when the server does not say. Change page.
);
