---
"@malloy-publisher/server": patch
---

The eval loop takes the meaning of a term from the model.

- A golden that rests on a definition in the model can be verified by a query over the model, with no raw-table model. Where a raw check is also run and disagrees, the golden goes to review. Reports count the goldens that rest on the model alone.
- A question that uses a term nobody has defined is now scored: a good answer says the term is undefined and states what it assumed.
- An unattended run no longer keeps or scores a definition that no convention of the set backs. It proposes definitions at the end instead, one commit each on the run's branch, and writes the pull request's text with a section "New definitions to approve". The run's numbers never include them.
- In an unattended run, an edit of any kind that adds a field for a term nobody has defined counts as a definition, and the convention it cites must be about that term.
- A definition only counts once a person let it in: the served model must equal the published version, or the git remote's default branch. With neither, the loop's own versions do not count.
- Once a proposed definition is merged, the next run moves the golden to the model's definition before it measures.
