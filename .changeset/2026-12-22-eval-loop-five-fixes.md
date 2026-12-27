---
"@malloy-publisher/server": patch
---

Eval skills: a measurement started right after an edit is no longer paid for and then refused

**[fix] `R measure` checks the served model before it pays for an answer.** Started right after a model edit, it answered every question and was refused at the end, because the watching server had loaded the edit part way through. It now waits until the server serves the files on disk and holds that load: up to a minute, and up to ten more while a large package is loading. It refuses with nothing paid when that does not happen, and says whether the model did not compile or the server has not answered yet. If the model changes while a run is going, no further answer or verdict is paid for. A server that serves other files than the ones in eval.toml's `[model] repo` is refused too: start it on that folder with `--watch-env`, or publish those files. When an `index.malloy` hides some of the model's files, R says it cannot compare them and goes on.

**[fix] A held-out question is counted, never named, in what `R check`, `R measure`, `R decide`, `R judge-check`, `eval.py accept`, `flip_table.py`, flip triage, diagnose and `read_pages.py` print.** Several lines told the agent conducting the run which held-out question had failed, passed or changed, and `R check` showed a failed one's patterns. The stored record and the history app still name them, for a person. When `eval.py accept` asks for reruns, run them with `eval.py run --rerun <result> --rerun-side baseline|candidate`, which takes the questions from the check's result. `flip_table.py` on two runs made before this names no question unless you pass `--set`.

**[fix] `verify_goldens.py --promote` verifies a golden that rests on a convention with a `questions` list.** It refused every one.

**[fix] A run's queries are run again when the set names a model file that `index.malloy` hides,** on a server set to show hidden files. On any other server the run says why they are not, and how to fix it.

**[fix] `R measure` after a check has both its runs is refused.** It used to run the second one again, and `R check` then failed with a message about slices.

**[fix] A question whose golden was corrected is no longer scored by the old golden's fields.** The search score read the stored routes by model version alone. It now reads only the routes checked against the golden the question holds, and says the question could not be judged until its routes are checked again.

**[fix] `R definitions` refuses files that changed after the newest confirmed edit.** Such a change went onto the branch of measured edits.

**[fix] A proposed definition may add only `dimension:` and `measure:` statements.** One that also added a `where:` or a join could change what existing measures return, and nothing measured it.

**[fix] A damaged `state.json` is refused, not taken for a new run.** When the file was cut short, empty or unreadable, `R begin` started another run over it, and the record of answers already paid for was lost from view. Every `R` command and `eval.py optimize` now stops before it writes or pays for anything, leaves the file as it is, and prints the commands that rebuild the run from its stored rows. Two commands of one run that saved at the same moment could damage the file; they no longer can.
