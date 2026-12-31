---
"@malloy-publisher/server": patch
---

Eval skills: an agent that did not write a golden is now the only thing that verifies its value

`verify_goldens.py --set <set> --promote` (or `eval.py verify --set <set> --promote`) is the one command. It runs the golden's query, on the model, on the raw data or on both. Then an agent that did not write the golden checks the value with queries of its own, and the script runs those again. A second query by the writer is no longer asked for.

- **This is a paid step:** one agent call for each golden with a value. `--max-usd-each` caps each call and `--minutes` stops the command in time. `R sample-logs keys` and `R measure` make the same calls when they have goldens to verify, and count them in the run's spend.
- **A verdict is kept and used again, free,** only while the question, query, value, givens, definitions and model are the same. `--promote --qid <qid>` asks for a second opinion on a golden, which is a paid call.
- **No raw data is needed.** Where there is some and it gives another value than the model, the golden goes to a person with both values.
- **Every printed score says what its goldens rest on,** for example "9 of 15 goldens rest on the model's definition. For these the score shows the agent uses the model, not that the model is right."
- A model edit the loop made never approves itself. Where nothing says who approved the model, the approval is recorded as `unknown`.
- A definition ledger (`--definitions`) alone no longer verifies a golden.

Fixes:

- An unanswerable golden is promoted only when its queries ran and gave usable answers. A query that finds nothing counts only when the source it reads holds rows.
- A timeout, a server fault, a refusal for access or a cut result no longer changes a golden or has its route written again. The route is kept as unchecked and runs again, free.
- Once a person says the model is right and the raw data is not, `verify_goldens.py` excuses the difference only while both values are the ones they saw. When either changes, it says which, and a person decides again. `--refresh` never writes the raw value over one the model gave.
- When a person says the model's value is right, all of its rows are kept. Rows after the 20th were lost.
- A route that gives the golden's figures and only names a column otherwise no longer sends a verified golden to review. Wrong or swapped figures still do.
- A question is scored only from routes stored for the same question. Two sets that both had a `q1` could share one's routes.
- The set audit uses this set's own baseline, not the newest one of the package.
- When an edit's acceptance check wrote no result, the scheduled routine leaves the edit out. It used to read another edit's result.
- A stored edit is reused only for the same diagnosis, golden and model.
- The history app shows stand-in routes for an answer only when they are for the same question and golden.
- Deciding again refuses a comparison whose contents changed, and Decide refuses a status it does not know.
- When the connection drops during a reload, `R` asks the server how it stands. It used to refuse a healthy server for up to 20 minutes.

The `malloy-analysis` skill's checks gain two: keys that repeat, and one name under several codes.
