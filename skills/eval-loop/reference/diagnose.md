# Diagnosing a Wrong Answer

`next` asks for this step after the answers are judged. For each question it lists, find why it is not right on every
try, and who can mend that. Write the finding before you think of an edit.

## Look in this order

The queries tell the most and the answer the least. Write down what each shows before you explain it.

1. **The golden and what counts as right.** Is the golden possible? A total under one of its own parts, a rate over 1, or
   the same figure for things that should differ says that the golden is wrong. Then read the judge's whole reason, not only its verdict.
2. **The queries.** Which source did the last one enter, through which join, and which fields did it read? This shows a
   definition that was gone around, the right field on the wrong source, and a filter left out.
3. **The searches.** For each needed field `next` says whether it came back, and if not, whether anybody asked for it.
4. **The answer**, last.

**A question right on some tries and wrong on others** shows you two ways to answer it. Compare a right try with a wrong
one and say what differs. Two agents that agree prove nothing: both may have taken the same wrong field for the same
reason. When both tries gave the same answer and only the verdicts differ, the scoring notes do not say what counts: the
cause is `BAD-GOLDEN`, and no edit to the model mends it.

**Then run queries of your own.** Run the golden's query and the agent's side by side, and change one thing at a time
until the numbers meet. The thing you changed is the cause.

| What you see | Look at |
|---|---|
| the largest and smallest agree, the averages do not | which rows are counted: a filter or a join |
| as many rows, other values | another column, or a filter value spelled another way |
| off by a whole multiple | a join that repeats rows. Which side is not unique? |
| the same long decimal for things that should differ | a join that mixes them |
| few calls, no error, a confident wrong answer | the model led it there: a name or a description |
| the same error in many questions | an example in a description that does not run |

Doubt your own queries in the same way. Look at sizes, not only ratios: a ratio hides repeated rows. Query the source the
descriptions send people to, not the one it is built from.

## Whose is it

`owner` is who can mend it. Ask one question: **if the model's descriptions were perfect, would the agent have done the
right thing?**

| Owner | When |
|---|---|
| `model` | Yes. A field or a line is missing, wrong, or in conflict with another. Also a term the model leaves undefined: a line that states the default, or says that there is none, would have helped |
| `agent` | No. The model already said it, in what the agent was sent, and the agent did something else. Or no search asked for the field |
| `set` | The agent was right, or the question has no single answer. A person mends the golden |
| `engine` | The model says it in the words that were searched for, and search still did not return it. Show it: a search for a rare phrase of the description finds the field, and plain words do not |

**A field that did not come back** has one of two places, and `next` says which for each:

- `NOT-RETURNED`: an agent asked for it. Mend it in the model, in the words the agents searched with: owner `model`.
- `NEVER-ASKED`: no agent asked for it. No description of the field mends that, since nobody looked for it. What mends it is the search
  guidance the agents read before they search: owner `agent`. Write in the evidence what the guidance should tell them to
  search for. A run never edits the skills that all packages share, so this one goes to a person. When the package has guidance of its own (the
  `default` skill set in its `publisher.json`), a run may propose a line there: then the owner is `model`, which stands
  for the package's own files.

Do not blame the agent for what nothing in the model told it. And do not say `model` out of habit: when to ask, how much to
round and when to stop are the agent's.

## Which cause

`next` prints the list. These are easily mixed up:

| Cause | It is this one when |
|---|---|
| `UNDEFINED-TERM` | no field and no description says what the word means. If the parts are there and the data forces the rule, name the rule |
| `CONFLICTING-DEFINITIONS` | two fields could be meant, and no description settles it |
| `WRONG-DEFINITION` | the right field was used, and it gives a wrong number, or its description claims something the data contradicts. Test the claim |
| `NOT-RETURNED` | a search asked for what the field means, and the field did not come back |
| `NEVER-ASKED` | no search asked for it. When the model does not say that the rule exists at all, the cause is `UNDEFINED-TERM` |
| `WRONG-PICK` | the right field came back beside the one that was used |
| `WENT-AROUND` | the agent wrote out a calculation that a measure already holds |
| `WRONG-ROWS` | right fields, other rows. The same field reached from another source is this one: a count through a join counts only the rows that joined |
| `LEFT-OUT` | the figure is right, and something the notes say the answer must state is missing |
| `BAD-QUESTION` | even with every word defined it has no single answer, such as a "top 5" with no order |

A golden that looks wrong is checked in the way `checking-a-golden.md` says. You do not change it: hand in the finding with
owner `set`, and submit `needs_person` when `next` asks for an edit.

## The evidence

Say what you saw, so that another person can see it too: the query and what it gave, the two descriptions that disagree,
the search text and what came back. "The agent misunderstood" is not evidence.

Name the shared cause when several questions have one: the same field, the same missing line. Two wrong revenue figures
belong together only when one thing explains both. One edit can then aim at all of them.
