# Review the set

Read `concepts.md` first, and `../reference/set-states.md`.

**Goal:** store a person's decisions about the set: which goldens that need
review, or that an agent repaired (`repaired`), they accept or reject, and which questions to stop or start
measuring. The person decides. You store what they said. You may read a
working question's golden in the set's working copy to explain it to them; you
never read a holdout or test golden (`concepts.md`, "Who reads which golden"):
the person opens those in the history app.

Before step 1, your host's setup has pulled the set into `<set>`
(`pull_set.py`), and `R` defined. This workflow measures nothing. With an
approved set in a repository, pull with `--base <it> --take-waiting`: the
proposals to review are only in that pull, and a decision here counts once a
person merges the pull request that takes it in
(`../reference/set-states.md`, "Where the approved goldens are").

1. `R begin --task review-set --target <target>`.
2. **Get the decisions from the instruction**, each by its question id. The
   app's questions page, filtered to "Right answer needs review", lists the goldens that
   wait, without their values. The person reads a golden's value themselves,
   in the history package's `goldens` source. If the instruction names a question
   by its text and not its id, or a decision is not clear, ask: the app
   shows each question's id. Do not open `<set>/cases.jsonl` to look one up.
3. Store them, in one command:

       R review --reviewer <who decided> [--accept <qids>] [--reject <qids>] \
         [--retire <qids>] [--select <qids>]

   It refuses a question the set does not hold, and a golden that is not
   waiting for a review, and says which. Tell the person; do not work
   around it.

   **Who signs.** A person, unless the set's owner turned the review agent on
   (`[signoff]` in the set's `eval.toml`: `by = "review_agent"` and
   `turned_on_by = "<their name>"`). The setting is the one the run began
   with: turned on during a run, it takes effect at the next run, and until
   then a person signs. The review agent then signs with
   `--signer review_agent --reviewer <its name>`, and only a repair, or a new
   value where the data or the model is the authority and the repair's derivations
   agree. A value or a definition a person vouched for, a define edit with no
   source, the set's policy and the setting itself always wait for a person
   (`../reference/framework.md`, "Who signs off"). The review agent sees
   neither the edit's diff nor the judges' reasons.
4. `R end`. Load every CSV `R` printed: `R push`.
5. Pull the set again the same way and read the counts `pull_set.py` prints:
   they show the decisions took effect.
6. Rebuild the app (`build-history-app.md`, "Rebuild the app"), so its
   review page shows what still waits.

**Reply:** each decision stored, each one refused and why, and the counts
after the pull.
