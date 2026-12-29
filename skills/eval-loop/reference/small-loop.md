# The Small Loop

One script, `scripts/loop.py`, and three commands. It is not the loop `SKILL.md` describes, and its rows are not
`R`'s: use one or the other for a target. It improves answers. It does not work on speed yet.

```bash
python3 loop.py next   --loop DIR          # do the next step, or say what is wanted from you
python3 loop.py submit --loop DIR FILE     # hand in what `next` asked for
python3 loop.py status --loop DIR          # where the run stands
```

Run `next` until it prints a task or says the run is over. A step can take ten minutes: let it finish. If one is
cut short, run `next` again. Every answer and every verdict is saved as it ends, so only those still being worked on
are done again.

## What it does without you

It answers every question three times, judges each answer against its golden, sends searches, compares, decides,
and puts a dropped edit back. The judge reads `reference/judge.md` and nothing else. Do not put files back yourself after a decision, and do not touch the model while
`next` runs.

## What is yours

**Diagnose.** `next` lists each question that is not right on every try, with the judge's reason, the golden and
what search returned. Find why. Read the model. Hand in one finding for each question: the cause, who owns the fix,
and the evidence you saw.

**Propose.** Make one small edit to the model, save it, and submit its title and the questions it aims at. The
script reads the change from the files. There are two stages:

1. *Search.* Can an agent find the fields a right answer needs? No agent runs. The searches the agents sent are
   sent again on your edit. An edit is kept when more questions gain than lose.
2. *Answers.* Every question is answered again three times. Answers decide what the run keeps, the search edits
   too.

Each stage has three edits of its own.

**Decide.** When an edit would be kept and yet cost something, `next` lists what. Say why keeping it is right, or
reject it.

## Rules

- Write in the model what a thing means. Never write in an answer: `submit` refuses an edit that holds one.
- You may read the goldens `next` shows you. Some questions are held out: `next` counts them and never names them.
  Do not look for them, or for the rows.
- When a fix needs a business meaning that neither the model nor a golden states, do not invent it. Submit
  `needs_person`, and go on with the other questions.
- A golden the judge doubts stops nothing. A person looks at it after the run.

## Setting one up

A person does this once. `scripts/loop_host_local.py` says what `DIR/loop.toml` holds. The model's folder is in a
git checkout with no uncommitted change, and a Publisher serves it in watch mode. Then import the questions and
goldens:

```bash
python3 loop_host_local.py import-set --loop DIR --set SET --approved-by "the set's owner"
```

The search stage needs to know which fields a right answer uses. They come from the set's `routes.jsonl`. For a
golden without a route they are read out of the golden's own query, when that query runs on a source of the model and
uses its measures. A query over the raw tables does not say. The search stage leaves such a question out, and when no
golden says, it is skipped: `next` and `status` say so, and the run goes straight to answers.

The rows hold the goldens of held-out questions. Keep `DIR` out of the folders the conducting agent may read.
