# Writing the Scoring Notes of a Golden

For whoever writes a question's `rubric`. The judge reads all of it and `judge.md`, and nothing else about the question. Where the
notes leave something open the judge decides it, and may decide it another way next time.

| Part | What to write |
|---|---|
| `readings` | each right way to read the question: `reading` in words, its `value`, and `mustSay` when the answer has to state it. The golden's own reading comes first |
| `traps` | each likely wrong answer: its `name`, its `value`, and `why` |
| `mustState` | what the answer has to say besides the figure. Only what a reader would be misled without |
| `mustNotUse` | a field the query must not use, such as the wrong date column. The answer is then wrong even with the right figure |
| `tolerance` | how far off a figure may be. Without one, a figure is right at the precision it is given with |
| `notes` | the rest, in plain sentences |

- **A second fair answer goes in `readings`.** "Defensible, but not what was asked" goes in `traps`, with its value.
- **Say what you require.** What the notes only mention is not required.
- **Judge the result, not the way.** "Breaks sales out by region" is a result. "Uses `group_by`" is a way, and it fails right
  answers that got there differently.
- **Say how a figure is worked out, not what it was.** The value is in the golden. A copy in the notes goes out of date.
- **Do not describe a fault of the model** ("this view returns nothing"). It is false once the model is mended.
- **How many rows, and by month or by week?** When the question does not say, accept any, or say which.
- **Ask for data.** "When did it level off?" asks for an opinion. Do not require one.
- **When the data cannot answer,** leave `value` out and say what is missing, and which stand-in an agent may offer if it says
  plainly that it is one. Pair such a question with one that sounds impossible and is not, so that an agent that always
  declines does badly.
- **When the term has no agreed meaning,** give each reading with its value, and say what an answer has to state.

A question whose verdicts differ while its answers are the same has a rubric that leaves something open. Find the two
readings of your words, and write which one counts. A person approves the change.
