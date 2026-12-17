"""The history app shows no internal word its glossary does not explain.

Every string the app can show a reader is scanned: each string literal and
template text in words.js, app.js and guide.js that reads as prose (two words,
or one capitalised word), every string in rules.json, and each quoted string
of the history model (the static .malloy files and the generated
history.malloy) that reads as prose: its pick chains write words the app
shows as columns. A name between
backticks is shown as code, so it is not scanned. Each internal word below is
either explained by the glossary (words.js GLOSSARY, a term or one of its
matches) or must not appear at all, in the sense the pattern catches.

To add a word: say whether a reader should ever see it. If yes, give it a
glossary entry with a plain meaning; if no, reword every place it appears.
"""
import json
import pathlib
import re
import unittest

PUBLIC = pathlib.Path(__file__).resolve().parent.parent / "templates" / "history-package" / "public"
SOURCES = ("words.js", "app.js", "guide.js")

# Each internal word: the pattern for the sense a reader should not meet
# unexplained, and the glossary entry that explains it (None: never shown).
INTERNAL_WORDS = {
    # The command's name. A command a person runs is shown as code, between backticks.
    "R": (re.compile(r"(?<![\w'’-])R(?![\w'’-])"), None),
    # "12 of 14 decided": the answers judged right or wrong. "Not decided yet", of a change, is plain.
    "decided": (re.compile(r"\bof \S+ decided\b|\bnone decided\b|\bdecided answers?\b", re.I), None),
    # "neither: 1 near match" as a count. "Neither right nor wrong" is plain.
    "neither": (re.compile(r"\bneither\b(?![^.;:]{0,40}\bnor\b)", re.I), None),
    "gate": (re.compile(r"\bgates?\b", re.I), None),
    "dev": (re.compile(r"\bdev\b", re.I), None),
    "entities": (re.compile(r"\bentit(y|ies)\b", re.I), None),
    "split": (re.compile(r"\bsplits?\b", re.I), "Split"),
    "candidate": (re.compile(r"\bcandidates?\b", re.I), "Change"),
    "key": (re.compile(r"\bkeys?\b", re.I), "Right answer"),
    "golden": (re.compile(r"\bgoldens?\b", re.I), "Right answer"),
    "baseline": (re.compile(r"\bbaselines?\b", re.I), "Baseline"),
    "holdout": (re.compile(r"\bholdout\b|\bheld-out\b", re.I), "Holdout"),
    "flip": (re.compile(r"\bflip(s|ped)?\b", re.I), "Flip"),
    # Gone as an outcome: a close answer is wrong, with a tag for how.
    "near match": (re.compile(r"\bnear match(es)?\b", re.I), None),
    # The framework's words a reader meets on an answer's page.
    "route": (re.compile(r"\broutes?\b", re.I), "Route"),
    "sign-off": (re.compile(r"\bsign-off\b", re.I), "Awaiting sign-off"),
}
# The word lists the answer page's labels come from (AP2), as rules.json carries them: each key of
# `framework`, and its home. The app reads them and types none of them.
LABEL_LISTS = {
    "try_outcomes": lambda: {o["name"]: o["words"] for o in _rules("score_rules").TRY_OUTCOMES.values()},
    "wrong_tags": lambda: dict(_rules("score_rules").WRONG_TAGS),
    "route_checks": lambda: dict(_rules("score_rules").ROUTE_CHECKS),
    "answer_search": lambda: {k: dict(v) for k, v in _rules("score_rules").ANSWER_SEARCH_WORDS.items()},
    "rests_on": lambda: dict(_rules("golden_rules").RESTS_ON_WORDS),
    "series": lambda: {k: v["words"] for k, v in _rules("compare_rules").SERIES_READINGS.items()},
    "overfit": lambda: dict(_rules("compare_rules").OVERFIT_WORDS),
    "awaiting_signoff": lambda: _rules("compare_rules").AWAITING_SIGNOFF,
    "authorities": lambda: {a["name"]: a["words"] for a in _rules("golden_rules").AUTHORITIES.values()},
    "route_states": lambda: dict(_rules("golden_rules").ROUTE_STATES),
    "kinds_of_edit": lambda: {k["name"]: k["words"] for k in _rules("propose_rules").KINDS_OF_EDIT.values()},
    # What a define edit with no attested source says, and each failure group a finding carries.
    "unattested": lambda: {"gate": _rules("propose_rules").UNATTESTED_GATE,
                           "words": _rules("propose_rules").UNATTESTED_WORDS},
    "failure_groups": lambda: {k: _rules("diagnose_rules").FAILURE_GROUPS[k]["words"]
                               for k in _rules("diagnose_rules").GROUP_ORDER},
}


def _rules(name: str):
    import importlib
    import sys
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    return importlib.import_module(f"boxes.{name}")


def label_words(x) -> list[str]:
    """Every string of a label list (a string, or a dict of strings and of dicts of strings)."""
    if isinstance(x, str):
        return [x]
    return [w for v in x.values() for w in label_words(v)]

_REGEX_AFTER = set("(,=:[!&|?{};+-*%<>~^")
_KEYWORDS = {"return", "typeof", "case", "in", "of", "new", "delete", "void", "throw", "else", "do", "yield", "await"}


def js_strings(src: str) -> list[tuple[int, str]]:
    """(line, text) for each string literal and each text part of a template
    literal; comments and regular expressions are skipped."""
    out: list[tuple[int, str]] = []
    i, n, line, last, depth, subs = 0, len(src), 1, "", 0, []

    def template(i: int, line: int) -> tuple[int, int, bool]:
        buf, start = [], line
        while i < n:
            c = src[i]
            if c == "\\":
                buf.append(src[i:i + 2])
                i += 2
                continue
            if c == "`" or (c == "$" and src[i + 1:i + 2] == "{"):
                out.append((start, "".join(buf)))
                return (i + 1, line, False) if c == "`" else (i + 2, line, True)
            line += c == "\n"
            buf.append(c)
            i += 1
        return i, line, False

    while i < n:
        c = src[i]
        if c.isspace():
            line += c == "\n"
            i += 1
        elif src.startswith("//", i):
            j = src.find("\n", i)
            i = n if j < 0 else j
        elif src.startswith("/*", i):
            j = src.find("*/", i + 2)
            line += src[i:j].count("\n")
            i = j + 2
        elif c in "'\"":
            j, buf = i + 1, []
            while j < n and src[j] != c:
                buf.append(src[j:j + 2] if src[j] == "\\" else src[j])
                j += 2 if src[j] == "\\" else 1
            out.append((line, "".join(buf)))
            i, last = j + 1, "s"
        elif c == "`" or (c == "}" and subs and subs[-1] == depth):
            if c == "}":
                subs.pop()
            i, line, sub = template(i + 1, line)
            if sub:
                subs.append(depth)
            last = "s"
        elif c == "/" and (last in _REGEX_AFTER or last in _KEYWORDS or not last):
            j, cls = i + 1, False
            while j < n and src[j] != "\n" and (cls or src[j] != "/"):
                if src[j] == "\\":
                    j += 2
                    continue
                cls = src[j] == "[" or (cls and src[j] != "]")
                j += 1
            j += 1
            while j < n and src[j].isalpha():
                j += 1
            i, last = j, "r"
        else:
            m = re.match(r"[A-Za-z_$][\w$]*|\d[\w.]*", src[i:i + 80])
            if m:
                last = m.group(0) if m.group(0) in _KEYWORDS else "w"
                i += len(m.group(0))
                continue
            depth += (c == "{") - (c == "}")
            last = c
            i += 1
    return out


def rules_strings(x, where="rules.json"):
    if isinstance(x, str):
        yield where, x
    elif isinstance(x, dict):
        for k, v in x.items():
            yield from rules_strings(v, f"{where}:{k}")
    elif isinstance(x, list):
        for v in x:
            yield from rules_strings(v, where)


def model_strings(name: str, text: str) -> list[tuple[str, str]]:
    """(where, text) for each single-quoted string of a Malloy file, outside
    its comments and annotations ('' and a backslash escape a quote)."""
    out = []
    for n, line in enumerate(text.splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue
        for m in re.finditer(r"'((?:[^'\\]|\\.|'')*)'|//.*|--.*", line):
            if m.group(0).startswith(("//", "--")):
                break
            out.append((f"{name}:{n}", m.group(1)))
    return out


def model_shown() -> list[tuple[str, str]]:
    """Every quoted string of the history model: the static files and the
    generated history.malloy (history_model.model_text)."""
    import history_model
    out = model_strings("history.malloy", history_model.model_text("local"))
    for f in sorted(PUBLIC.parent.glob("*.malloy*")):
        out += model_strings(f.name, f.read_text())
    return out


def shown() -> list[tuple[str, str]]:
    """(where, text) for every string the app can show a reader, code spans taken out."""
    out = []
    for name in SOURCES:
        for line, s in js_strings((PUBLIC / name).read_text()):
            out.append((f"{name}:{line}", s))
    out += list(rules_strings(json.loads((PUBLIC / "rules.json").read_text())))
    out += model_shown()
    prose = re.compile(r"[A-Za-z]\s+[A-Za-z]|^[A-Z][a-z]+$")
    return [(w, re.sub(r"`[^`]*`", "", s)) for w, s in out if prose.search(s)]


def glossary() -> dict[str, list[str]]:
    """Each GLOSSARY term in words.js, with the words it matches."""
    text = (PUBLIC / "words.js").read_text()
    body = text[text.index("export const GLOSSARY = ["):]
    body = body[:body.index("\n]\n")]
    out = {}
    for m in re.finditer(r"\{ term: '([^']+)'(?:, match: \[([^\]]*)\])?", body):
        out[m.group(1)] = [m.group(1).lower()] + re.findall(r"'([^']+)'", m.group(2) or "")
    return out


class PlainWords(unittest.TestCase):
    def test_the_scan_reads_the_app(self):
        # A broken scan would pass everything: it must find the app's own words.
        texts = [s for _, s in shown()]
        self.assertGreater(len(texts), 2000)
        self.assertTrue(any("What the words mean" in s for s in texts))
        self.assertTrue(any("left out of the rate" in s for s in texts))
        # The model's pick chains are read too (history_model_test.WordsInTheModel holds them to their Python home).
        from boxes.decide_rules import REASON_WORDS
        model = [s for w, s in shown() if ".malloy" in w]
        self.assertIn(REASON_WORDS["slower"], model)
        self.assertGreater(len(model), 300)  # the word lists moved to rules.json (R5)
        self.assertIn("Runs that stopped early and were not run again", model)

    def test_no_internal_word_is_shown_unexplained(self):
        terms = glossary()
        found = []
        for word, (pattern, entry) in INTERNAL_WORDS.items():
            if entry is not None:
                self.assertIn(entry, terms, f"{word}: the glossary has no entry {entry!r}")
                self.assertTrue(any(word in m.lower() for m in terms[entry]),
                                f"{word}: the glossary entry {entry!r} does not match it")
                continue
            found += [f"{where}: {word!r} in {s[:100]!r}" for where, s in shown() if pattern.search(s)]
        self.assertEqual(found, [], "reword it, or explain it in the glossary (words.js GLOSSARY)")

    def test_the_answer_pages_labels_come_from_the_word_lists(self):
        """AP2: rules.json carries each label list as its home states it, and the app types none of the
        labels: a label of three words or more appears in no string of words.js, app.js or guide.js."""
        framework = json.loads((PUBLIC / "rules.json").read_text())["framework"]
        typed = [(f"{name}:{line}", s) for name in SOURCES for line, s in js_strings((PUBLIC / name).read_text())]
        found = []
        for key, home in LABEL_LISTS.items():
            self.assertEqual(framework[key], home(), f"rules.json framework.{key} is not its home's list")
            for label in label_words(home()):
                # A label of one or two words ("Right", "The data", "not checked") is ordinary speech, typed
                # in many sentences for other things: only a longer one is told apart.
                if len(label.split()) < 3:
                    continue
                found += [f"{where} types the label {label!r}" for where, s in typed if label.lower() in s.lower()]
        self.assertEqual(found, [], "read the label from rules.json (words.js `framework()`), never type it")

    def test_the_app_reads_every_label_list_it_shows(self):
        """Each list the answer page shows is read from rules.json by name in words.js."""
        text = (PUBLIC / "words.js").read_text()
        for key in ("try_outcomes", "wrong_tags", "route_checks", "answer_search", "rests_on", "series",
                    "series_of", "series_failures", "awaiting_signoff", "authorities", "route_states",
                    "overfit", "unattested", "failure_groups", "signers"):
            self.assertRegex(text, rf"\b{key}\b", f"words.js never reads rules.json framework.{key}")


if __name__ == "__main__":
    unittest.main()
