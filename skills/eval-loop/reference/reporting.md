# Telling a Person What a Run Found

`next` prints a summary when a run ends, and `status` prints it again. Take every number from there or from the results pages,
never from memory. Write for somebody who was not there, in under a page.

1. **What was measured, and why now**: the set and how many questions, how many of them held out, the package, and the models that answered and judged.
   Say for how many goldens the model alone gives the approved value, and for how many no query runs: those are gaps of the model.
2. **What search found, then what was answered right.** An answer cannot be right by more than luck when search did not
   return the fields. Read the two together:

   | Search found every field | The answer | It says |
   |---|---|---|
   | yes | right | nothing to mend |
   | yes | wrong | the agent chose or used the fields wrongly: look at names, descriptions and definitions |
   | no | right | luck, or another way. The next agent may not find it |
   | no | wrong | mend what search returns first |

3. **What the run changed**: each edit that was kept, what it was meant to mend and what it gained. Then those dropped, with
   the reason. An edit "kept on search, then taken out" is not in the model: with it the answers got worse. When the search edits stayed and no
   answer changed, say "search found more, answers stayed the same": that is a gain. Then those that wait for a person, what that person has to decide,
   and how to put the edit in, as the summary prints it.
4. **What is still wrong.** For each question say what the answer said, what was right, and why, in a sentence. Keep two kinds apart: the
   model or the agent was wrong, or **the test was**: a golden in doubt, a judge that was not sure, a server that failed. The second
   kind says nothing about the model.
5. **What to do next**, each with who can do it.

- **Say what did not run**, and why. A search stage that was skipped is not a search stage that passed.
- **Say what the size of the set can show.** `import.md` has the figures. A change of one question is not a trend.
- **Explain a word when you first use it.** Not "one `WRONG-PICK`", but "the agent used the price list in place of the
  price paid".
- **Never give a golden's value.** Never name a held-out question or guess which it was: the summary counts them.
- **Use full paths and full web addresses** for the results page and any file.
- A finding comes with what shows it. An idea is marked as one.
- For a run about speed, a time before the table is built is a prediction. Say so, pass on "at least", and say what `next` says is not counted.

## An edit that waits for a person

The reason says what to look at. When it is a golden, they settle that first. Then, to use the edit:

1. They commit the edits the run kept, which are in the files.
2. They put the saved edit in, and commit it on its own. The end summary and `status` print the command for each, and the edit's page
   in the results holds the edit as a file. When git says that it does not apply, a later kept edit changed the same lines, and they
   make the change by hand from that page.
3. They run `next --kind measure_quality`. If the answers are not better, they undo that one commit. The kept edits stay.

To leave the edit out they do nothing: it is in no file. Put it in for them only when they ask. One listed as "not needed any more"
asks nothing of them: a later kept edit made the same change, or mended its questions.
