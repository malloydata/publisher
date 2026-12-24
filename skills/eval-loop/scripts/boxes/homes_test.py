"""Each rule has one home (boxes/<box>_rules.py). This fails when any other
Python file of the eval skills (skills/eval-*) defines a name a home owns: a `def` or `class`, or a
top-level assignment. Importing the name is fine, and so is an assignment
whose value reads the home module (a re-export, or a value built from the
home's, like flip_triage's OWNERS). A name another file uses for an unrelated
thing (`counts`, `moved`, `outcome`) is left out of the table rather than
excused: the table lists the names that mean the rule."""
import ast
import pathlib
import subprocess
import sys
import unittest

SKILLS = pathlib.Path(__file__).resolve().parents[3]
SCRIPTS = pathlib.Path(__file__).resolve().parents[1]

HOMES = {
    "collect_rules": ["GROUPS", "HELD_OUT", "TWO_GROUPS_FROM", "RELIABILITY_FROM", "TWO_GROUP_SHARES",
                      "THREE_GROUP_SHARES", "MIN_HOLDOUT", "split_for", "may_move", "settled_split",
                      "question_id", "near_duplicate", "NEAR_DUPLICATE", "family_of", "SAMPLE_SIZE", "WINDOW_DAYS",
                      "GAPS_GROWING_FIXES", "RECORDED_ONLY", "stopping_gaps", "gap_line",
                      "LATEST_VERSION", "revision", "latest",
                      "SET_EVENTS_VERSION", "SET_EVENTS", "set_events"],
    "golden_rules": ["STATUS_MEANING", "NEEDS_REVIEW_BECAUSE", "JUDGE_GOLDEN_DOUBTS", "status_of", "scorable",
                  "unscorable_message", "NOT_SCORED_BECAUSE", "not_scored_words", "QUESTION_AT_FAULT",
                  "question_at_fault_words", "row_shape", "disagreement_lines", "REL_TOLERANCE", "stated_places", "close_enough", "value_columns",
                  "rows_disagreement", "rows_agree", "MAX_REPAIRS_PER_RUN", "MAX_REPAIRS_PER_QUESTION",
                  "REPAIR_DERIVATIONS_MANUAL", "REPAIR_DERIVATIONS_AUTOMATIC",
                  "AUTHORITIES", "CONSTRUCTIONS", "UNCLEAR_POLICIES", "DEFAULT_UNCLEAR_POLICY",
                  "DEFAULT_POLICY_NOTE", "unclear_policy", "SIGNERS", "DEFAULT_SIGNER", "REVIEW_AGENT_MAY",
                  "REVIEW_AGENT_MAY_NOT", "may_sign", "AUTHORITY_OF_NAME", "FIXED_PART", "fixed_part",
                  "authority_of", "DEFINITION_SOURCES", "CONVENTION_FIELDS", "CONVENTION_SOURCE_FIELDS",
                  "convention_questions", "convention_findings", "definition_findings", "RUBRIC_PARTS",
                  "TOLERANCE_KINDS", "tolerance_words", "rubric_text", "rubric_findings", "VERIFIED_BY_AUTHORITY",
                  "VERIFIED_BY_CONFIRMED", "CONFIRM_OUTCOMES", "CONFIRM_USD", "rests_on_counts", "NO_AUTHORITY", "verified_blocker", "SETTLED",
                  "settled_blocker", "undefined_terms", "undefined_golden", "defined_blocker", "defined_golden", "ROUTE_STATES", "ROUTE_STATE_ORDER",
                  "best_route_state", "reading_value", "route_state", "CHANGE_ACTIONS", "after_change",
                  "DISAGREEMENT_SIDES", "mark_disagreed", "resolve_disagreement", "signoff", "TO_SUPPLY",
                  "shape_gaps", "shape_findings", "policy_applies", "REPAIR_ACTS", "SIGNED_BY_NOBODY",
                  "WAITS_FOR_A_PERSON", "DERIVED_AUTHORITIES", "repair_act", "renamed_fields", "signs", "COPY_KEYS",
                  "built_on", "copy_query",
                  "review_act", "RESTS_ON_WORDS",
                  "REVIEWABLE", "REVIEWED_STATUS", "EFFECTIVE_STATUS_VERSION", "effective_status"],
    "pin_rules": ["CONFIRMATIONS", "STALL_WINDOW_S", "PROBE_PAUSE_S", "index_reading", "stale_refusal",
                  "unscorable_reason", "PIN_KEYS", "served_pins", "write_pins", "set_audit",
                  "INDEX_PARTS", "INDEX_ROWS", "index_engine", "index_counts", "index_line", "index_record",
                  "index_faults", "index_not_whole", "INDEX_FILE"],
    "measure_rules": ["MAX_TURNS", "ANSWER_TIMEOUT_S", "ABORT_AFTER_IN_A_ROW", "CAP_FLOOR_USD", "cost_cap", "calls_cap", "paid_calls",
                      "NO_SEARCH_TARGETS", "QUERY_RECORD", "report_shape", "query_record", "final_record",
                      "SEARCH_TIMEOUT_S", "QUERY_TIMEOUT_S", "ROWS_KEPT", "repeats", "weighted_percentile",
                      "typical_ms", "VOID_KINDS", "TURN_CAP_ERROR", "void_kind", "void_kind_of_score",
                      "voided_in_run", "VOID_SHARE_LIMIT", "too_void", "run_status", "JUDGE_CHECK_USD",
                      "JUDGE_CHECK_REPEAT", "judge_check_sample", "DIAGNOSE_CALL_ANSWERS", "diagnose_cost",
                      "query_shape", "query_fields", "join_paths", "KEY_FIGURE_MIN", "answer_figures",
                      "UNPICKED_SHARE_LIMIT", "UNPICKED_ALWAYS_ALLOWED", "unpicked", "attempt_unpicked", "too_unpicked",
                      "call_picked", "run_picks", "ordered_by_search",
                      "lead_figure", "holds_figure", "FINAL_QUERY_SOURCES", "rests_on", "SEARCH_PROBE_ANSWER_SHARE",
                      "FULL_MEASUREMENT_VERSION", "MEASUREMENT_VOID_VERSION", "full_measurement",
                      "voided_measurements",
                      "PERCENTILE_VERSION",
                      "MADE_BY_VERSION", "MADE_BY", "LOOP_INSTRUMENT", "made_by", "loop_measurement",
                      "USABLE_REPLAY_VERSION", "usable_replay", "REPLAY_NUMBERS_VERSION", "replay_numbers",
                      "TRY_VERSION", "try_key", "try_totals",
                      "REPLAY_SHARES_VERSION", "INSTANT_MS", "SLOW_MS", "replay_shares"],
    "score_rules": ["JUDGE_VERDICTS", "WRONG_KEY", "judge_doubt", "golden_doubted", "row_outcome", "pass_rate",
                    "JUDGE_VOTES", "LOW_CONFIDENCE", "UNSURE_CONFIDENCE", "CODE_SCORE_MAX_VALUES", "states_value", "rows_paired", "prose_paired",
                    "rejudge_reason", "MAX_UNSCORED_SHARE", "MAX_DOUBTED", "JUDGE_MIXED_MAX", "check_failures",
                    "delivered", "same_field", "SEARCH_SPLIT", "SEARCH_GROUP_ANSWER", "search_group",
                    "answer_search_group", "MEASURED_GAPS", "miss_cause", "ROWS_SHA_DIGITS",
                    "FLOAT_REL_TOL", "rows_close", "canon_coarse", "SCORE_LINE", "NONE_DECIDED", "SCORE_TRIES", "TRIES_WORDS", "score_parts",
                    "score_line", "ANSWER_OUTCOMES", "answer_outcome", "SEARCH_STATUS_WORDS", "SEARCH_FOUND",
                    "SEARCH_NOT_FOUND", "TRY_OUTCOMES", "RIGHT_OUTCOMES",
                    "WRONG_TAGS", "POLICY_REPLIES", "ROUTE_CHECKS", "NO_ROUTES", "route_check", "try_outcome",
                    "person_outcome", "ANSWER_SEARCH_WORDS", "rerun_is_another_query",
                    "SEARCH_OUTCOMES", "NO_ROUTE", "SEARCH_UNDECIDED", "SEARCH_STATUSES", "SEARCH_GOT_FIELDS",
                    "SEARCH_OUTCOME_WORDS", "SEARCH_RANKED_WORDS", "SEARCH_SENTENCE", "usable_routes",
                    "source_cards", "search_outcome", "question_search_outcome", "search_outcome_score", "search_counts",
                    "search_sentence", "FIRST_CALL_READINGS", "first_call_complete", "question_first_call",
                    "FIRST_CALL_SENTENCE", "first_call_sentence", "VALUE_STATES", "VALUES_UNKNOWN", "filter_values",
                    "value_reading", "VALUE_SENTENCE", "value_sentence", "field_delivery", "need_delivery", "RANKED_CALL",
                    "SPLIT_COUNTS_VERSION",
                    "SEARCH_OUTCOME_VERSION", "SEARCH_COUNTS_VERSION", "SEARCH_GROUP_VERSION",
                    "OUTCOME_NOW_VERSION", "OVERRIDE_SCORER", "outcome_now", "SEARCH_SPLIT_VERSION",
                    "SEARCH_SPLIT_GROUPS", "NOTHING_TO_FIND", "search_split",
                    "WILSON_VERSION", "WILSON_Z", "wilson",
                    "RECENTLY_ASKED_VERSION", "RECENT_DAYS", "recently_asked"],
    "diagnose_rules": ["OWNERS", "OWNER_WORDS", "OWNERS_BY_KIND", "REVIEW_OWNERS", "REPORTED_ONLY", "ANSWER_OWNER",
                       "answer_owner", "NEVER_ASKED_OWNER", "never_asked_owner", "COMPONENTS", "STORED_CODES", "owner_for",
                       "finding_key", "FLIP_CLASSES", "FLIP_OWNER", "FLIP_DIMENSIONS", "flip_owner", "flip_class",
                       "table_miss", "TABLE_MISS_ORDER", "SEARCH_CAUSES", "search_cause", "search_owner",
                       "SEARCH_TOP_RANKS", "RESPONSE_CUTS", "SEARCH_CUT_SAID", "names_field", "sibling_field",
                       "absence_test", "outside_data", "quoted_warnings",
                       "SEARCH_UNFIXABLE_WORDS", "search_fixable", "search_edit_order",
                       "SEARCH_EDIT_UNDESCRIBED", "SEARCH_EDIT_JOINED", "SEARCH_EDIT_COPY", "search_edit_words", "search_edit_kinds",
                       "description_moves", "SEARCH_HAZARD_CAUSE", "SEARCH_EDIT_HAZARD",
                       "UNSTABLE_HALVES", "UNSTABLE_CODE", "UNSTABLE_OWNER", "UNSTABLE_COMPONENT", "UNSTABLE_CAUSE",
                       "UNSTABLE_FIX", "UNSTABLE_FROM_FLIP", "SAME_ANSWER_SHARE", "same_answer", "mismatched_evidence",
                       "unstable_half", "EVIDENCE", "FAILURE_GROUPS", "GROUP_ORDER", "CODES_OUTSIDE_GROUPS", "group_of",
                       "NONE_OF_THESE", "finding_group", "MODEL_READER_CODES",
                       "FLIP_CLASS_VERSION"],
    "propose_rules": ["ACTIONABLE_OWNERS", "NO_EDIT_CODES", "WORKING_SPLITS", "is_open", "open_findings",
                      "golden_keys", "sealed_leaks", "HELD_OUT_LEAK", "golden_reads", "not_working", "check_candidate",
                      "latency_repeat", "KINDS_OF_EDIT", "NEEDS_ATTESTED_SOURCE", "EDIT_CHECKS", "EDIT_CHECK_WORDS",
                      "KIND_CHECKS", "MIN_SOURCE_CHARS", "attested_source", "edit_files", "signoff_changed",
                      "edit_refusals", "stated_edit", "SEARCH_REACH_GATE", "FIELD_CHANGING_KINDS", "REACHED_STATUSES",
                      "search_reach", "unreached", "reach_refusal", "UNREACHED_WORDS", "ANSWER_KINDS",
                      "attested_sources", "attested_how", "attested_conventions", "CONVENTION_SOURCE",
                      "UNDONE_BY_VERSION", "undone_by",
                      "OPTION_WRITER_VERSION", "option_writers", "shown_simulation"],
    "compare_rules": ["STABLE_BASE_TRIES", "REGRESSION_FAILS", "REGRESSION_TRIES", "stable_pass",
                      "passed_every_try", "regression", "went_neither", "set_aside", "SERIES_READINGS", "OVERFIT_WORDS",
                      "series_reading", "NO_READING_WORDS", "series_line", "right_every_try", "question_change",
                      "UNSURE_TRY", "series_try", "unstable_series",
                      "OVERFIT_KINDS", "KEPT_AT", "overfit_reason", "siblings_of", "overfit_note", "edit_touched", "rests_on_edit", "AWAITING_SIGNOFF",
                      "changed_since_first_pin", "goldens_refusal", "forecast_refusal", "SETTING_RULES",
                      "NONE_IS_A_VALUE", "setting_differences", "UNFINISHED", "unfinished_refusal",
                      "UNPICKED_TRY", "unpicked_aside", "unpicked_refusal",
                    "RUN_SUMMARY_VERSION", "stored_summary",
                      "SERIES_READING_VERSION",
                      "ANSWERS_ON_MODEL_VERSION", "model_key", "answers_on_model"],
    "decide_rules": ["LATENCY_BAND", "MIN_DELTA_MS", "MIN_TRIES", "MIN_TRIES_ONE_TARGET", "CHURN_LOST_PER_NET",
                     "FLIP_FAILS", "RERUNS", "MAX_RERUN_ROUNDS", "EXPLANATION_MIN_CHARS", "QUALITY_NUMBERS",
                     "rerun_plan", "REASONS", "REASON_WORDS", "TRIGGER_WORDS", "OUTCOME_WORDS", "KEPT_REPLAYED_WORDS",
                     "KEPT_WORDS", "CONFIRM_DROPS", "confirm_quality", "latency_keep", "app_rules", "band_of",
                     "min_delta_of", "NOISY_SPREAD", "repeats_for", "query_noise", "noise_allowance", "LATENCY_RULE_VERSION", "untouched", "query_move", "measured_gain",
                     "untouched_queries", "control_words", "LEFT_OUT_WORDS", "LEFT_OUT_LISTS", "left_out",
                     "left_out_words", "has_move", "SETTLED_AT_SEARCH", "SETTLED_WORDS", "bounds_of",
                     "UNATTENDED_REPLAYS", "replays_agree", "aims_not_measured", "TYPICAL", "candidate_refusal",
                     "RELEASE_EVENTS", "KEPT_STATES", "CANDIDATE_EVENTS", "CANDIDATE_STANDING_VERSION",
                     "standing_after", "standing", "BASE_KINDS", "CONFIRM_BASE_VERSION", "base_kind",
                     "noise_and_base", "EVIDENCE_VERSION", "not_passed", "repaired_after",
                     "KEPT_CHANGES_VERSION", "kept_changes", "EFFECT_VERSION", "right_on_every_try",
                     "quality_effect", "predicted_effect", "LATEST_CONFIRM_VERSION", "SIDE_BASES", "latest_confirm", "side_baseline",
                     "MEASURED_CHANGE_VERSION", "measures_model_in_use", "measured_change", "first_and_latest",
                     "DEFINED_BY_VERSION", "defined_by"],
    "loop_rules": ["MAX_CANDIDATES", "ROUTINE_MAX_EDITS", "ROUTINE_MAX_DROPPED_IN_A_ROW", "dropped_in_a_row",
                   "open_owned", "search_gain_reached", "PHASES", "PHASE_WORDS", "APP_PHASES",
                   "search_phase", "all_right", "too_easy_words", "RUN_OBJECTIVES", "right_answers_next", "NOT_FOUND_FIRST_STATES", "not_found_first",
                   "not_found_first_state", "no_gain_in_a_row",
                   "RUN_STACK_VERSION", "cand_n", "kept_quality", "SCREENS", "base_check", "current_check",
                   "confirm_due", "covered_edits", "base_is_origin", "origin_candidate", "base_candidate_of",
                   "edit_stands_on", "STEP_STATUS_VERSION", "NORMAL_END_REASONS", "command_status", "step_end",
                   "SEARCH_GAIN_VERSION", "SEARCH_PHASE_VERSION",
                   "STEP_READING_VERSION", "LOST_AFTER_S", "STEP_READINGS", "step_readings", "RUN_ENDED_VERSION", "run_ended_at",
                   "RUN_NUMBERS_VERSION", "run_numbers", "CHECK_VERDICTS", "check_verdict",
                   "TARGET_LOOPS_VERSION", "LOOP_STEP_KINDS", "target_loops"],
}

# A function that keeps a home's name and calls the home, in a shape its own
# callers need. Each says what it adds.
ADAPTERS = {
    ("eval-answer/scripts/verify_definitions.py", "close_enough"): "both sides are query results (written=False)",
    ("eval-loop/scripts/run_baseline.py", "run_status"): "counts this run's void answers first",
    ("eval-loop/scripts/improve_mode.py", "run_status"): "reads the status a run stored; decides nothing",
    ("eval-loop/scripts/query_replay.py", "stale_refusal"): "names this script's override flag",
    ("eval-loop/scripts/accept.py", "tally"): "reads accept's run rows",
    ("eval-loop/scripts/extracts.py", "query_fields"): "reads a measured row's shape",
}


def defined(tree: ast.Module, homes: set[str]) -> list[tuple[str, int]]:
    """(name, line) for each top-level def, class or assignment whose value does
    not read one of the home modules."""
    out = []
    for n in tree.body:
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            out.append((n.name, n.lineno))
        elif isinstance(n, (ast.Assign, ast.AnnAssign)) and n.value is not None:
            if any(isinstance(x, ast.Name) and x.id in homes for x in ast.walk(n.value)):
                continue
            targets = n.targets if isinstance(n, ast.Assign) else [n.target]
            out += [(t.id, n.lineno) for t in targets if isinstance(t, ast.Name)]
    return out


class Homes(unittest.TestCase):
    def test_no_file_but_the_home_defines_a_rule(self):
        owner = {name: home for home, names in HOMES.items() for name in names}
        found = []
        for f in sorted(SKILLS.glob("eval-*/**/*.py")):
            if f.name.endswith("_test.py") or f.stem in HOMES or "node_modules" in f.parts:
                continue
            rel = f.relative_to(SKILLS).as_posix()
            for name, line in defined(ast.parse(f.read_text()), set(HOMES)):
                if name in owner and (rel, name) not in ADAPTERS:
                    found.append(f"{rel}:{line} defines {name}, which boxes/{owner[name]}.py owns")
        self.assertEqual(found, [], "import it from its home instead")

    def test_each_name_is_defined_in_its_home(self):
        for home, names in HOMES.items():
            have = {n for n, _ in defined(ast.parse((SKILLS / "eval-loop/scripts/boxes" / f"{home}.py").read_text()),
                                          set())}
            self.assertEqual([n for n in names if n not in have], [], home)


# No box imports the executable, inside a function either. A box takes what it needs from the module that owns
# it: record.py imports the boxes, so the import is a circle, and when record.py is running as __main__ it loads
# a second copy of it. The list held the boxes that did, and is empty: never add one.
IMPORT_THE_EXECUTABLE: dict[str, int] = {}


def imports_of(tree: ast.Module, module: str) -> list[int]:
    """The line of each import of `module`, inside a function too, and by name (`import_module("record")`)."""
    out = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            hit = any(a.name == module for a in n.names)
        elif isinstance(n, ast.ImportFrom):
            hit = n.module == module and not n.level
        else:
            hit = (isinstance(n, ast.Call) and n.args and isinstance(n.args[0], ast.Constant)
                   and n.args[0].value == module
                   and getattr(n.func, "attr", getattr(n.func, "id", "")) in ("import_module", "__import__"))
        if hit:
            out.append(n.lineno)
    return sorted(out)


class NoBoxImportsTheExecutable(unittest.TestCase):
    def test_only_the_boxes_listed_import_record(self):
        found = {}
        for f in sorted(pathlib.Path(__file__).resolve().parent.glob("*.py")):
            lines = [] if f.name.endswith("_test.py") else imports_of(ast.parse(f.read_text()), "record")
            if lines:
                found[f.name] = lines
        self.assertEqual({f: len(lines) for f, lines in found.items()}, IMPORT_THE_EXECUTABLE,
                         f"imports of record.py at {found}. Fix: import the module that owns the name, or lower "
                         f"the number in IMPORT_THE_EXECUTABLE when one is gone")

    def test_every_way_to_import_it_is_seen(self):
        for text in ("import record", "import json, record as r", "from record import write",
                     "def f():\n    import record", "import importlib\nimportlib.import_module('record')",
                     "__import__('record')"):
            self.assertEqual(len(imports_of(ast.parse(text), "record")), 1, text)
        self.assertEqual(imports_of(ast.parse("import record_text\nfrom record_text import clip"), "record"), [])

    def test_the_record_s_own_modules_load_without_it(self):
        # In a process of its own: here another test has loaded record.py already.
        for module in ("record_text", "record_schema", "record_io", "refusals", "boxes.store", "history_model",
                       "pull_set", "set_store"):
            code = f"import sys; sys.path.insert(0, {str(SCRIPTS)!r}); import {module}; print('record' in sys.modules)"
            r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
            self.assertEqual((r.returncode, r.stdout.strip()), (0, "False"), f"{module}: {r.stderr[-500:]}")


# The modules record.py was split into, whose names a test may swap for a stand-in.
SWAPPED = ("record", "record_io", "record_schema", "record_text", "refusals")


def swaps(tree: ast.Module) -> list[tuple[str, str, int]]:
    """(module, name, line) of each name of SWAPPED a test replaces: `patch.object(record_io, "now", ...)`, or
    `record_io.utcnow = ...`."""
    alias = {a.asname or a.name: a.name for n in ast.walk(tree) if isinstance(n, ast.Import)
             for a in n.names if a.name in SWAPPED}
    out = []
    for n in ast.walk(tree):
        if (isinstance(n, ast.Attribute) and isinstance(n.ctx, ast.Store) and isinstance(n.value, ast.Name)
                and n.value.id in alias):
            out.append((alias[n.value.id], n.attr, n.lineno))
        elif (isinstance(n, ast.Call) and ast.unparse(n.func).endswith("patch.object") and len(n.args) > 1
              and getattr(n.args[0], "id", "") in alias and isinstance(n.args[1], ast.Constant)):
            out.append((alias[n.args[0].id], n.args[1].value, n.lineno))
    return out


class ASwapReachesItsCallers(unittest.TestCase):
    """A test that swaps a name somewhere its callers do not read it swaps nothing, and still passes. So a name
    is swapped in the module that defines it, and every file calls it there (`record_io.write(...)`): one that
    took it with `from record_io import write` would keep the real one."""

    def test_a_swapped_name_is_read_where_it_is_swapped(self):
        files = [f for f in sorted(SKILLS.glob("eval-*/**/*.py")) if "node_modules" not in f.parts]
        trees = {f.relative_to(SKILLS).as_posix(): ast.parse(f.read_text()) for f in files}
        have = {m: {n for n, _ in defined(trees[f"eval-loop/scripts/{m}.py"], set())} for m in SWAPPED}
        taken: dict[tuple[str, str], list[str]] = {}
        for rel, tree in trees.items():
            for n in ast.walk(tree):
                if isinstance(n, ast.ImportFrom) and n.module in SWAPPED:
                    for a in n.names:
                        taken.setdefault((n.module, a.name), []).append(rel)
        found, seen = [], 0
        for rel, tree in trees.items():
            for module, name, line in swaps(tree) if rel.endswith("_test.py") else []:
                seen += 1
                if name not in have[module]:
                    found.append(f"{rel}:{line} swaps {module}.{name}, which {module}.py does not define")
                elif taken.get((module, name)):
                    found.append(f"{rel}:{line} swaps {module}.{name}, and {', '.join(taken[module, name])} imported "
                                 f"the real one by name")
        self.assertGreater(seen, 200)
        self.assertEqual(found, [], "swap it in the module that defines it, and call it as <module>.<name>")


if __name__ == "__main__":
    unittest.main()
