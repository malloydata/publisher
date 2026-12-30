# Checking a Golden

Read this when somebody asks whether a golden is right. It is not a step of a run, and it is not done to every golden. You
look, and write a report. **You change nothing. A person decides,** and approves the golden in a pull request.

## What to read, in this order

1. **The question, as it was asked.** Compare it with the file it came from. Never change it. A question that can be read
   two ways is not a wrong question: the model or the scoring notes have to say which reading counts.
2. **The judge's whole reason**, when a run raised the doubt. It often names the problem.
3. **The answer, and every query the agent ran.** An agent may have reached the approved value by luck, or a better one by care.
4. **The golden's query, run again** on the same model version.

## Look at the data yourself

A golden is only as right as the model its query runs on, so look below the model. You may read the raw tables, with small
queries that each settle one thing:

- Is the id that is counted really unique? Does a count of rows equal a count of ids?
- Does the join hold? Are there rows that match nothing, or match twice?
- Which values does the filter field hold, and does the filter catch all the spellings of the one that is meant?
- Which dates does the table cover? Does the period of the question lie inside it?
- Is the size possible? A total under one of its parts, or more customers than exist, is not.

Do not write the model's logic again over the raw tables to see whether the two agree. That repeats its rules, and its
mistakes, by hand. When the logic is the doubt, show the person the rule and the rows it takes in and leaves out.

## How a golden goes wrong

| It | How you can tell |
|---|---|
| names something that does not exist: a field, a value, a tool | look for it in the model and in the data |
| marks the way, not the result | the notes name a query or a source, and right answers that took another way fail |
| asks for the impossible | take the notes literally, against the data: no answer passes |
| can be read two ways | the same answer was called right once and wrong once |
| describes the model as it was | the definition was mended since, and the value or the notes keep the old meaning |

That a rule seems strict is not a reason. Neither is an answer that looks more useful than the golden.

## The report

Write it for the person who decides:

- the question, the golden, and what you conclude: right, wrong, or cannot tell;
- each query you ran, what it gave, and on which version of the model;
- when it is wrong, the value or the query you suggest, and what that rests on;
- when the wrong thing is the model, say so: the golden may be right;
- what you could not check.

What you suggest is a query on the model, never on raw tables. When it needs logic the model lacks, say that this belongs in the
model first. The person changes the set and imports it again. If the golden is right and a run waits for that word,
`small-loop.md` says which command they run.
