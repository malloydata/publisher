---
"@malloy-publisher/server": patch
---

Eval skills: a better description is judged by answers, an edit can be undone on any host, and a set's first goldens can be written

**An edit that changes only descriptions is no longer dropped because old searches do not improve.** Sending the stored searches again cannot show what a better description does to an answer. Such an edit now waits for the answer phase when no question is found sooner, or when a question is found later but still found. `R show` lists it with the command that makes it again, and the answer run asks every question it was found later for. `R end` names one that no answer run measured, and an unattended run asks for it once more before it stops. It is still dropped when a question's fields are no longer found at all, and it does not use one of the three candidates. Edits to fields, joins, curation or an index are checked as before.

**`R undo` puts the model back after an edit that was not kept.** It writes the text the run stored: the model the run started from, with every edit kept since. It changes only the files the run's edits changed, and prints each one. If one of them may hold your own change, it lists them and writes nothing until you say `--others leave` or `--others replace`. It works on a host that commits the draft or rewrites its git history, where `git restore` brought the edit back. It prints where the text it replaced is kept.

**Reruns leave the model's folder as they found it.** `R decide` serves other models to ask questions again. A change you made meanwhile to a file no edit touched was lost. The folder now holds what it held before, also after a run that was killed. When it is not the model that was measured, `R` names the files that differ.

**`derive_keys.py` tells the agent that writes a golden what was sent with the question**: its `givens` and the questions asked before it. `--rewrite` also writes the first golden of a question that has none, under the id and split it has. The fields you said that question needs are kept. The agent reads a copy of the model's files and the data they name, not the rest of the package folder.

**`verify_goldens.py --promote` exits 0 on a set with no truth package** when it promoted every golden it tried, and says how many rest on the published model alone. It exited 3. It exits 3 when it held back any golden it tried, with a truth package too, and says why: judged wrong, cannot tell, and so on. A question with no golden field no longer stops `R measure`.
