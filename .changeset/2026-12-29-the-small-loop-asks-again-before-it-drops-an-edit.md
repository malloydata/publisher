---
"@malloy-publisher/skills": patch
---

The small evaluation loop fixes more of what it finds

- Questions that slipped are asked again before an edit is dropped, as well as before one is kept, when they are what decides. Slips that turn out to be bad luck count for nothing.
- A question that is only sometimes wrong can be mended by an edit of its own: nine tries on the model before and nine with the edit settle it, and a person decides when they cannot. Those tries are in no score.
- An edit that gains what it aims at waits for a person, and is not dropped, when all that stands against it is a slip on a question that was already wrong at times.
- A decision says when the agents were never sent what the edit wrote, and names fields they do get back.
- A stage goes on while questions are left to fix, and ends after three edits in a row that were not kept. It was three edits in all.
- Diagnose also lists questions that went wrong in recent runs of the same set, the most often wrong first. `submit` refuses to blame the agent when a needed field did not come back.
- Propose says when a description is not enough and a new documented field or measure is the right edit.
- The judge calls an answer right when its value matches the golden at the precision it gives, and names a skipped filter as a warning. Scoring notes that say the method matters still win.
- An answering agent that ran a query and ends its turn without giving it is asked once, in the same conversation, for its final answer. `status` says how many had to be asked, and the transcript shows it.
- Propose asks for a description longer than one line as one block, `#|(doc)` to `|#`, and the loop reads blocks: it no longer says that agents were not sent such an edit, and takes no word of one for a field.
- The results page lays out a Malloy query that was stored on one line, one clause to a line. The stored text is not changed.
- The question list says what its open rows are: questions not right on every try yet, and questions whose golden is not approved or is doubted.
