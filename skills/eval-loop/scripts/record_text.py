"""How long each stored text may be, and the cut that keeps it so. Stdlib only, and imports nothing of the skill's."""
from __future__ import annotations

# The text columns of a run's rows, and the most characters each holds. A
# longer value is cut, and ends with CUT.
STORED_TEXT = {("candidate", "title"): 200, ("candidate", "summary"): 2000, ("step", "label"): 120,
               ("answer_override", "reason"): 500, ("build", "error"): 1000,
               ("tool_call", "arguments"): 16000, ("tool_call", "error"): 4000,
               ("search_target", "search_text"): 1000, ("search_candidate", "target_text"): 1000, ("host_build_unit", "message"): 2000,
               ("host_build", "error"): 1000, ("decision", "explanation"): 2000, ("decision", "detail"): 8000, ("candidate", "why"): 2000, ("candidate", "attested_source"): 500,
               ("candidate", "overfit_why"): 1000,
               ("workflow", "caveat"): 2000, ("workflow", "skip_reason"): 2000,
               ("workflow", "label"): 400, ("candidate_event", "reason"): 1000,
               ("step", "why"): 1000, ("measurement_void", "why"): 1000,
               # An answer's own text, beside its item and verdict (the whole is in their JSON).
               ("measurement_item", "final_query"): 16000, ("measurement_item", "answer_text"): 16000,
               ("measurement_item", "query_text"): 16000,
               ("verdict", "judge_reason"): 4000, ("query_run", "query"): 16000, ("query_run", "error"): 4000}
CUT = " […]"


def clip(table: str, column: str, text, one_line: bool = False) -> str | None:
    """`text` cut to the column's limit in STORED_TEXT; None when there is none."""
    if text in (None, ""):
        return None
    t = " ".join(str(text).split()) if one_line else str(text).strip()
    n = STORED_TEXT[(table, column)]
    return t if len(t) <= n else t[:n - len(CUT)].rstrip() + CUT
