# Making One Edit

`next` asks for this step when a question has a cause and the model can mend it. Make the smallest edit that mends the
cause, for every question that shares it. The rules for keeping it are in `small-loop.md`.

## Before you write

1. **Read what was tried.** `next` lists the edits of this run and why each was dropped. Do not make one again in other
   words. If one was dropped because another question got worse, make an edit that cannot do that.
2. **Ask whether an expert on this data would have said it with no question in front of them.** If not, it does not belong
   in the model. That leaves out a field with this question's filter written into it, and any text or figure of a question.
3. **Do not invent a business meaning.** A measure over fields the model has, or a yes/no dimension over a join it has, adds
   none. Which customers count as active does. Look in the package's own documents and descriptions. When nothing says it, submit
   `needs_person` and write what you would ask.
4. **Run a query for each claim you are about to write.** In the model a false claim is worse than none.

```malloy
run: t -> { aggregate: row_count is count(), distinct_keys is count(col) }                  // is col unique?
run: b -> { group_by: k; aggregate: n is count(); order_by: n desc; limit: 5 }             // over 1: a join_one on k repeats rows
run: t -> { group_by: col; aggregate: n is count(); order_by: n desc; limit: 5 }           // which values are stored, and how spelled
```

A wrong `primary_key` compiles, and quietly spoils every total.

## Which edit

Take the first of these that mends the cause:

1. One line on two fields that are easily mixed up: use this one for X, that one for Y.
2. A measure or a dimension under the name people use.
3. A better first sentence, or `#(index)` on a dimension whose values people name.
4. A join, on a key you have checked.
5. A new source, last. It takes places in search from fields that worked.

| The cause | What mends it |
|---|---|
| people ask for a measure and the model has only the column | add the measure, and keep the column |
| what people name takes two fields | one dimension that means the whole thing |
| the answer is a join that found nothing | a yes/no dimension |
| the question is about a period or a thing the data does not hold | say on the source what it holds |
| an agent asked for the field and search did not return it | put the words the agents searched with in its first sentence |
| no agent asked for the field | no edit of the model. See "A field nobody asked for" |
| a field of the same name on another source came back | say on each which rows it counts |
| a value people name was not found | `#(index)` on the dimension that holds it as they say it |
| a rule every query needs was forgotten | put it in the source's `where:`, or in the measure |
| a wrong field or source is within reach | hide it. See below |

The `malloy-modeling` skill's `reference/same-answer-every-time.md` has an example of each. `malloy-gotchas-modeling` has
the mistakes to avoid, and `malloy-document` how a description is written.

## A field nobody asked for

Agents learn what to search for from the guidance they read first. A better description of the field changes nothing
when no search looks for it.

- **The guidance all packages share** is not a run's to edit. Say in your summary which field was missed, for which questions, and what the
  guidance should tell agents to search for. A person decides.
- **The package's own guidance**, the `default` skill set in its `publisher.json`, is one of the package's files. You may propose an edit of
  it, in the answer stage: the agents search anew there, so it shows whether the line helps. Write what kind of thing to search
  for, never a question of the set.

## Descriptions that search finds

- Put what the field **is** in the first sentence, in the words the agents searched with. `next` lists them. Put a rule
  ("only", "never", "exclude") in the second sentence: a search setup may leave a sentence with a rule out of its index.
- Common words such as "total", "count" and "number" do not tell two fields apart.
- Keep it to a few words. A long description pushes other fields down, and those questions get worse.
- A join is not something search returns. Put the rule on a field that agents do search for.

## How a description can make things worse

Each of these happened:

1. **A firm sentence next to an open point.** "The metric is the same either way" was read as saying which metric to use. Put the
   exception beside the claim, and say what the claim does not settle.
2. **Two descriptions that disagree.** Whichever is read first wins. Search the model for the old claim before you add a new one.
3. **A formula copied into its description.** It goes out of date and nothing says so. Say what the field means.
4. **A warning in place of a field.** "Use it together with X" is read and ignored. A measure that already does it is not.

## Hiding a wrong route

When a package publishes a source and also a copy of it that gives other answers, such as one a report is built on, agents
find the copy. An `index.malloy` at the package's root says what is published:

```malloy
import "orders.malloy"
import "customers.malloy"

export { orders, customers }
```

After that the package answers queries only through `index.malloy`, so a data app or a saved query that names another file has
to move. Check each report and data app of the package before you submit it, and say in the title what moves. "Always wrong" is
a claim about the business: when no document says it, ask with `needs_person`.

## After you save

The server reads a saved file by itself: do not reload it as well. Run one plain query on each source you touched, then
submit. `submit` runs every golden's query on the edit, and refuses one that moves an approved value.

If you changed what a field **means**, think of the scoring notes too: one may still describe the old meaning, and no query
shows that. Name it in your summary at the end, so that a person looks.
