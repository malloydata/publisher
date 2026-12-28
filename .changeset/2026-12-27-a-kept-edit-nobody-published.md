---
"@malloy-publisher/skills": patch
---

An eval run says when an earlier run's kept edit still waits to be published

- When `R measure` refuses a baseline because the draft is not the published version, it names the newest finished run on the package that kept an edit with no pull request recorded, and the edit's files. It says "This is" only when the published text with that edit applied is the draft's text, and "may be" otherwise. The fix is to publish the edit, or discard it from the draft, and start again. `R measure` changes no file.
- `R end` with such an edit says it still needs publishing and, when `eval.toml` has `[published]`, that the next run will stop until it is published or discarded.
- `pull_set.py` says to run it again when the server drops the connection, and refuses a `--workflow` id the record does not hold. Before, it pulled the approved set without a word.
- A refusal that says to pull the set again prints a command that runs from any folder and names the set's truth package.
- In a package with an access gate, `simulate.py` says to put an existing rollup or stored result back when the edit changed it. Before, it said to leave that table out.
- `R end` does not end a quality run as done while an edit it kept had only a search or focus check. It prints the commands that check the answers. Ended another way, such as `--status stopped --reason budget_reached`, it says the answers were not checked and suggests no pull request. When that check is already measured and valid, `R end` and `R show` say to run `R decide`, and never to measure it again.
