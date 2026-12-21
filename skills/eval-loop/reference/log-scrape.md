# Scraping cases from production logs

Real traffic is the best source of questions: it asks what people actually
ask, in their words. This file is the adapter contract: what a case from the
logs looks like, what logs alone can and cannot score, and the order to work
in. Where your platform keeps its logs and how you authenticate are host
concerns: look for a host-specific log-fetching skill. Sampling questions from
a running Publisher's own logs is the sample-logs workflow
(`../workflows/sample-logs.md`).

## First, know which kind of client you have

What the client sent decides which parts you can score at all.

| Client | What the log carries | What you can score |
|---|---|---|
| **Full-session trace** (a first-party app that sends a session id) | the user's prompt, its retrieval calls, often a stored transcript with the answer | answer, retrieval, and whether the agent asked for the right things |
| **Machine integration** (a service calling the API) | request payloads and, if captured, what retrieval returned; never a prompt or session | retrieval only |
| **Connector client** (a third-party host over MCP) | search text, and the user's question only if the client forwards it; usually no session id | retrieval, plus the answer when the prompt is present |

Score each kind apart. A machine integration's templated traffic swamps a
handful of real sessions.

## What a log line becomes

- A retrieval call becomes an **intent** (`intents.jsonl`): the search text,
  the entity type, and your description of what the user meant. A captured
  response is the retrieval baseline. Judge what came back as
  `skill:eval-answer` says.
- A user prompt becomes a **case** (`cases.jsonl`). It is scorable only once it
  has a golden: from a stored transcript with the answer the user accepted, or
  a value you derive and verify by execution (`skill:eval-import`). Failing
  both, keep the case unscored and score retrieval only.

A search text is not the user's intent; it is the agent's guess, downstream of
the question. Without the prompt you cannot tell a concept missing from the
model (the model's problem) from an unrelated search (the agent's), and you
cannot fill an intent's `valid` flag. Say so in the report.

## Stitching a session

- **Join on the session id**, not the tenant (often missing on some endpoints)
  and not a trace id (often lost between services).
- **With no session id**, cluster by user and tenant with a gap of about thirty
  minutes. Label the result as an inference.
- **Check the stitch on one known session** before trusting it in bulk.

## Check before you promise an eval

1. **Is the answer stored anywhere?** If not, there is no answer-side golden
   from logs alone.
2. **Are query results stored?** Usually not. A query check then re-executes
   the logged query, which needs the model it ran against.
3. **Can you replay?** Reproducing needs the package served locally. Without
   it, score retrieval against the logged response: a narrower claim.
4. **Whose traffic is it?** Filter internal use, load tests and probers by
   identity, not tenant, and record the split.
5. **Which rows are not searches?** Listing calls (an entity type, no search
   text) exercise neither the model nor the ranking. Leave them out of
   retrieval metrics.

## Order of work

1. **Volume triage**: calls, users, sessions and last activity per tenant.
   Pick one tenant and one window; state both.
2. **Dedupe, then sample** distinct shapes (entity type and search text),
   weighted by frequency. Never sample raw rows.
3. **Add a recency tail**: the newest distinct rows show new behaviour.
4. **Pick a handful by hand**, spanning entity types, users and sessions.
5. **Hydrate each pick**: its request, the logged response, its sibling calls
   in the session, and the transcript if one exists.

## Handling what logs contain

Logs hold user prompts and identities. Derive PII-free cases (an intent needs
no email address), keep raw pulls outside the model repository, and commit
only the derived cases. Never let a raw pull reach the package the answerer
queries, or a commit unreviewed. A stored transcript contains the answer, so an
answerer that can read transcripts is contaminated.

## What logs will not give you

Logs show what was asked, never what should have been. Pair a set from the
logs with cases written from the model's documented scope.
