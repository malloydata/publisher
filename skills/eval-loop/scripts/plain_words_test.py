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
    "near match": (re.compile(r"\bnear match(es)?\b", re.I), "Near match"),
}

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
        self.assertGreater(len(model), 400)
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


if __name__ == "__main__":
    unittest.main()
