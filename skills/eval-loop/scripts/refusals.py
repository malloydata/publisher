"""A refusal of an R command: its exception, the reason codes a script acts on, and the gates a written reason may
pass. Here, and not in record.py: that file runs as __main__ and is imported too, so a class it defined was two
classes, and `except Refused` in one copy let the other's through. Stdlib only.
"""
from __future__ import annotations

from boxes import golden_rules, propose_rules
from boxes.loop_rules import MAX_CANDIDATES as MAX_TRIES
from boxes.score_rules import JUDGE_MIXED_MAX

# The gates the conductor may go past with a written reason (`--why`), which
# is stored on the row: R candidate's, on the candidate row; R repair's, in
# the repair note of the golden it writes. Each is advice, not an honesty guard.
CANDIDATE_GATES = ("no_judge_check", "judge_mixed", "max_tries", "doubted_target", "mixed_target",
                   # Propose's checks a reason may go past (boxes/propose_rules.check_candidate).
                   "not_actionable", "leaked_golden", "repeated_edit",
                   # A candidate search cannot test while search findings are open (loop_rules.PHASES).
                   "search_first",
                   # R measure's answer check of the kept edits while search findings are open: stored
                   # on the row of the candidate it confirms.
                   "search_open",
                   # A target an earlier kept edit aimed at, which the base now passes every try.
                   "right_target",
                   # The checks an edit's kind adds that a reason may pass (propose_rules.edit_refusals),
                   # and a define edit that names no attested source: flagged, with the reason.
                   "define_outside_model", "curate_workload", "curate_reports", "curate_apps",
                   propose_rules.UNATTESTED_GATE,
                   # An edit whose new route the searches already sent do not reach (propose_rules.unreached).
                   propose_rules.SEARCH_REACH_GATE)
GATE_WORDS = {"no_judge_check": "no judge check of this set version",
              "judge_mixed": f"more than {JUDGE_MIXED_MAX:.0%} of answers got mixed verdicts in the judge check",
              "max_tries": f"more than {MAX_TRIES} candidates that cost an answer check in one workflow run",
              "doubted_target": "a target whose golden the judge doubted in the baseline check",
              "mixed_target": "a target the judge check gave mixed verdicts",
              "right_target": "a target an earlier kept edit aimed at, which the base now gets right on every try",
              "not_actionable": "a target in no open finding owned by the model or a package skill",
              "leaked_golden": "an edit that states a working question's answer",
              "repeated_edit": "an edit that repeats one already dropped",
              "search_first": "an edit search cannot test, before the search phase ended",
              "define_outside_model": "a define edit that changes no model file",
              propose_rules.UNATTESTED_GATE: "a define edit that names no attested source, flagged for a person",
              "curate_workload": "a curate edit not shown to leave the queries people ran working",
              "curate_reports": "a curate edit not shown to leave every report of the package loading its tiles",
              "curate_apps": "a curate edit not shown to leave what the package's data app queries queryable",
              propose_rules.SEARCH_REACH_GATE: "an edit whose new route the searches already sent do not reach",
              "search_open": "the answer check of the kept edits, while a question the first search did not find was open",
              "max_repairs": f"more than {golden_rules.MAX_REPAIRS_PER_RUN} repairs in one workflow run",
              "repeat_repair": "a second repair of the same question in one workflow run",
              "unkept_model": "a base replay of a model other than the one this run keeps"}

# A refusal a script acts on carries a reason code, and the script reads the
# code, never the words: words are rewritten, and a script that matched them
# then lets the refusal through (optimize.py looked for "key audit could not
# run" after R said "golden audit could not run", and a run whose last audit
# failed exited 0).
#
# SAFETY_REFUSALS: the ones an unattended run must stop for and report as a
# safety stop (optimize.EXIT_SAFETY). A refusal whose words name a safety
# matter (SAFETY_WORDS) must carry one of these codes (record_test
# RefusalCodeTest), and each is raised through R's own code in
# optimize_test SafetyStopTest. Add a code here, its words to SAFETY_WORDS
# when they are new, and its case to that test.
SAFETY_REFUSALS = {
    "golden_read": "the golden audit found a call that named a place a held-out golden is kept: the run is void",
    "golden_audit_failed": "the golden audit could not run, so nothing shows the held-out goldens were left alone",
    "lock_held": "another conductor holds the run's lock",
    "lock_unwritable": "the run's lock could not be written, so nothing keeps a second conductor out",
}
SAFETY_WORDS = ("held-out golden", "golden audit", "run is void", "conductor holds", "run's lock")
# The other codes a script reads: the budget (a step's stop reason), the keep
# rule asking for a written reason (decide_rules.REASONS), and each gate a
# reason may pass (CANDIDATE_GATES), which a refusal at that gate carries.
REFUSAL_CODES = {**SAFETY_REFUSALS,
                 "budget_reached": "the step would pass the run's budget",
                 "needs_reason": "the keep rule asks for a written reason before it keeps the edit",
                 **{g: "a gate a reason may pass" for g in CANDIDATE_GATES}}


class Refused(SystemExit):
    """A verb refused: exit 1 with the reason and a Fix line. `reason` is its
    reason code (REFUSAL_CODES) when a script acts on this refusal; it is the
    last line of the message too, for a script that runs R as a command.
    (SystemExit's own `code` is the message, so the code is not named that.)"""

    def __init__(self, why: str, fix: str, reason: str = ""):
        if reason and reason not in REFUSAL_CODES:
            raise ValueError(f"Invalid refusal reason code {reason!r}: expected one of refusals.REFUSAL_CODES. "
                             f"Fix: add it to the list, with its test, or use one that is there.")
        super().__init__(f"Refused: {why}\nFix: {fix}" + (f"\nReason code: {reason}" if reason else ""))
        self.reason = reason


class NoDuckDB(SystemExit):
    """The stored rows cannot be read or written: no DuckDB here. Not a Refused, so `except Refused` (nothing
    recorded yet) lets it stop the command. A handler that takes any SystemExit around a read of stored rows
    raises it again first."""

    def __init__(self, why: str, fix: str):
        super().__init__(f"Refused: {why}\nFix: {fix}")
