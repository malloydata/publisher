"""Write the tables of reference/framework.md from the lists in the boxes' rules files.

The framework's lists each have one home, in the rules file of the box that
owns it. The page states them for a reader; its tables are generated here, so
the page and the code cannot drift. framework_page_test.py fails while the
page is stale.

  python3 framework_page.py          print what would change, exit 1 if stale
  python3 framework_page.py --write  rewrite the tables in place

A table sits between `<!-- table: NAME -->` and `<!-- end table -->`. The
text around the tables is written by hand.
"""
from __future__ import annotations

import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from boxes import compare_rules, diagnose_rules, golden_rules, propose_rules, score_rules  # noqa: E402

PAGE = pathlib.Path(__file__).resolve().parent.parent / "reference" / "framework.md"
TABLE = re.compile(r"(<!-- table: (?P<name>[a-z_]+) -->\n)(?P<body>.*?)(<!-- end table -->)", re.S)

# Which box owns what, and where each of its lists lives in code.
BOXES = [
    ("Collect", "Reading live query logs into a workload, with the same query reader Measure uses", []),
    ("Golden", "The fixed part of a golden: the authority, the value, the definitions relied on and where each "
               "comes from, the rubric, the policy override, what must not be used. Also the routes and needs, "
               "kept per question and model version, outside the fixed part. Who signs off.",
     ["golden_rules.AUTHORITIES", "golden_rules.CONSTRUCTIONS", "golden_rules.UNCLEAR_POLICIES",
      "golden_rules.SIGNERS", "golden_rules.REVIEW_AGENT_MAY", "golden_rules.REVIEW_AGENT_MAY_NOT",
      "golden_rules.FIXED_PART", "golden_rules.DEFINITION_SOURCES", "golden_rules.RUBRIC_PARTS",
      "golden_rules.VERIFIED_BY_AUTHORITY", "golden_rules.ROUTE_STATES", "golden_rules.CHANGE_ACTIONS",
      "golden_rules.REPAIR_ACTS"]),
    ("Pin", "No list of its own. It changes nothing: it asks Golden for the needs of this model version, and adds probe words to the "
            "search check's workload.", []),
    ("Measure", "What was searched for and what came back; each query that was run, with its source, join path, "
                "fields and whether it failed", []),
    ("Score", "The outcome of one try and its tag. How a try got its fields from search, and the one sentence "
              "a search number is said in. The judge reads the golden's fields, not the framework.",
     ["score_rules.TRY_OUTCOMES", "score_rules.WRONG_TAGS", "score_rules.SEARCH_OUTCOME_WORDS"]),
    ("Compare", "The series over tries. A question whose golden's fixed part changed since the run's first pin is "
                "set aside for the rest of the run. The overfit note.",
     ["compare_rules.SERIES_READINGS", "compare_rules.OVERFIT_WORDS"]),
    ("Diagnose", "Where to look for a failure, the failure groups over its cause codes, and the causes of a "
                 "search miss. Reading the model is Diagnose with a model version as its input and no scores.",
     ["diagnose_rules.EVIDENCE", "diagnose_rules.FAILURE_GROUPS", "diagnose_rules.CODES_OUTSIDE_GROUPS",
      "diagnose_rules.SEARCH_CAUSES"]),
    ("Propose", "The kinds of edit, the attested-source rule, the checks a curate edit needs, and refusing an "
                "edit once the sign-off setting changed",
     ["propose_rules.KINDS_OF_EDIT", "propose_rules.NEEDS_ATTESTED_SOURCE", "propose_rules.EDIT_CHECKS"]),
    ("Decide", "No list of its own. The keep rules read what Compare hands them.", []),
]


def cell(v: object) -> str:
    return str(v).replace("|", "\\|").replace("\n", " ")


def table(head: list[str], rows: list[list[object]]) -> str:
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(cell(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def tables() -> dict[str, str]:
    """Each table on the page, by its marker name."""
    g, d = golden_rules, diagnose_rules
    groups = [(k, d.FAILURE_GROUPS[k]) for k in d.GROUP_ORDER]
    kinds = propose_rules.KINDS_OF_EDIT
    return {
        "authorities": table(["#", "Authority", "Example", "Can raw data settle it?"],
                             [[k, v["words"], v["example"], v["raw_data"]] for k, v in g.AUTHORITIES.items()]),
        "verified": table(["Authority", "Verified when"],
                          [[g.AUTHORITIES[g.AUTHORITY_OF_NAME[k]]["words"] + f" (`{k}`)", v]
                           for k, v in g.VERIFIED_BY_AUTHORITY.items()]),
        "definition_sources": table(["Source", "Means"], [[f"`{k}`", v] for k, v in g.DEFINITION_SOURCES.items()]),
        "rubric_parts": table(["Part", "What it holds"], [[f"`{k}`", v] for k, v in g.RUBRIC_PARTS.items()]),
        "route_states": table(["A route's state", "Means"], [[f"`{k}`", v] for k, v in g.ROUTE_STATES.items()]),
        "after_change": table(["What happens", "When"], [[f"`{k}`", v] for k, v in g.CHANGE_ACTIONS.items()]),
        "constructions": table(["#", "The model offers", "Right behaviour", "The failure"],
                               [[k, v["offers"], v["right"], v["failure"]] for k, v in g.CONSTRUCTIONS.items()]),
        "policies": table(["Policy", "In words"],
                          [[f"`{k}`" + (" (the default)" if k == g.DEFAULT_UNCLEAR_POLICY else ""), v]
                           for k, v in g.UNCLEAR_POLICIES.items()]),
        "sign_off": table(["Who signs", "May sign", "May not sign"],
                          [[g.SIGNERS["person"], "Everything", "Nothing"],
                           [g.SIGNERS["review_agent"], "; ".join(g.REVIEW_AGENT_MAY.values()),
                            "; ".join(g.REVIEW_AGENT_MAY_NOT.values())]]),
        "repair_acts": table(["What changed in the golden", "Who signs it"],
                             [[v, "Nobody: it is applied at once" if k in g.SIGNED_BY_NOBODY
                               else "A person, always" if k in g.WAITS_FOR_A_PERSON
                               else "A person, or the review agent when a person turned it on"]
                              for k, v in g.REPAIR_ACTS.items()]),
        "evidence": table(["#", "Where", "How", "What it catches", "Cost"],
                          [[k, v["words"], v["how"], v["catches"], v["cost"]] for k, v in d.EVIDENCE.items()]),
        "groups": table(["#", "Failure", "Evidence that shows it", "Usual owner", "Usual fix", "Example"],
                        [[k, v["words"], (", ".join(v["evidence"]) + ": " + v["shows"][0].lower() + v["shows"][1:]
                                                     if v["evidence"] else v["shows"]),
                          v["owner"], v["fix"] + (f" ({', '.join(v['kinds'])})" if v["kinds"] else ""),
                          v["example"]] for k, v in groups]),
        "codes": table(["#", "Cause codes in it"],
                       [[k, ", ".join(f"`{c}`" for c in v["codes"])] for k, v in groups]),
        # Codes that share a reason share a row.
        "outside": table(["Cause codes", "Why they are in no group"],
                         [[", ".join(f"`{c}`" for c, x in d.CODES_OUTSIDE_GROUPS.items() if x == r), r]
                          for r in dict.fromkeys(d.CODES_OUTSIDE_GROUPS.values())]),
        # Three columns: the page is at its served size, and every cause but one is the model's (the text says so).
        "search_causes": table(["Cause", "In words", "Edits"],
                               [[f"`{k}`", v["words"][0].upper() + v["words"][1:],
                                 ", ".join(v["edits"]) or "None: " + d.OWNER_WORDS[v["owner"]].lower() + "'s"]
                                for k, v in d.SEARCH_CAUSES.items()]),
        "kinds": table(["#", "Kind", "What it does", "Needs an attested source?", "Extra checks"],
                       [[k, v["words"], v["does"], v["source"], v["checks"]] for k, v in kinds.items()]),
        "edit_checks": table(["Kind", "What a script checks once the agent made the edit"],
                             [[next(v["words"] for v in kinds.values() if v["name"] == k),
                               "; ".join(propose_rules.EDIT_CHECK_WORDS[c] for c in cs)]
                              for k, cs in propose_rules.EDIT_CHECKS.items()]
                             + [["Every kind", propose_rules.EDIT_CHECK_WORDS["signoff_unchanged"]]]),
        "outcomes": table(["#", "Outcome of one try", "When", "Counts as"],
                          [[k, v["words"], v["when"], v["counts_as"]] for k, v in score_rules.TRY_OUTCOMES.items()]),
        "tags": table(["Tag on a wrong answer"], [[v] for v in score_rules.WRONG_TAGS.values()]),
        "search_outcome": table(["How the try got its fields", "When"],
                               [[v["label"][0].upper() + v["label"][1:] + f" (`{k}`)", v["words"][0].upper() + v["words"][1:]]
                                for k, v in score_rules.SEARCH_OUTCOME_WORDS.items()]),
        "series": table(["Reading of a question's tries", "When", "A failure?"],
                        [[v["words"], v["when"], "Yes" if v["failure"] else "No"]
                         for v in compare_rules.SERIES_READINGS.values()]),
        "boxes": table(["Box", "Owns", "Its lists in code (`scripts/boxes/`)"],
                       [[b, owns, ", ".join(f"`{n}`" for n in lists) or "None"] for b, owns, lists in BOXES]),
    }


def render(text: str) -> str:
    made = tables()
    seen = set()

    def fill(m: re.Match) -> str:
        name = m.group("name")
        if name not in made:
            raise SystemExit(f"{PAGE.name} has a table marker {name!r} this script does not make: one of "
                             f"{', '.join(made)}")
        seen.add(name)
        return m.group(1) + made[name] + m.group(4)

    out = TABLE.sub(fill, text)
    missing = set(made) - seen
    if missing:
        raise SystemExit(f"{PAGE.name} lacks the table markers {', '.join(sorted(missing))}")
    return out


def main(argv: list[str]) -> int:
    text = PAGE.read_text()
    out = render(text)
    if "--write" in argv:
        PAGE.write_text(out)
        return 0
    if out != text:
        print(f"{PAGE} is stale: run python3 {pathlib.Path(__file__).name} --write")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
