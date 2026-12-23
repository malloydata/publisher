#!/usr/bin/env python3
"""The skills' scripts run on every Python 3.11, 3.11.0 included (reference/optimizing-locally.md, "What you need").

A machine that runs a loop may hold an older 3.11 than the one the tests run on: `tarfile`'s `filter` argument
arrived in 3.11.4, and stopped a run on 3.11.2 that every test had passed. This reads the source, so it finds the
same thing on any interpreter: syntax newer than 3.11, and the names and arguments in NEWER.

What it cannot see: a standard-library name or argument missing from NEWER (Path.is_dir's follow_symlinks is left
out: os.scandir's entries have long had it), an argument passed through `**`, a name
looked up with getattr, a changed behavior under an old name, and what a third-party package needs. Only a run on
3.11.0 shows those. Put a line `# newer-python: <why it is safe>` on a use that is guarded.

  cd skills/eval-loop/scripts && python3 -m unittest python_version_test
"""
import ast
import io
import pathlib
import sys
import tokenize
import unittest

SKILLS = pathlib.Path(__file__).resolve().parents[2]
SAFE = "# newer-python:"
# What arrived after 3.11.0 -> when. A call's argument as "function(argument)"; a name as it is read or imported.
NEWER = {
    "extractall(filter)": "3.11.4", "extract(filter)": "3.11.4", "data_filter": "3.11.4", "tar_filter": "3.11.4",
    "fully_trusted_filter": "3.11.4", "unpack_archive(filter)": "3.11.4", "getaddresses(strict)": "3.11.10",
    "parseaddr(strict)": "3.11.10", "batched": "3.12", "rmtree(onexc)": "3.12", "relative_to(walk_up)": "3.12",
    "glob(case_sensitive)": "3.12", "rglob(case_sensitive)": "3.12", "match(case_sensitive)": "3.12",
    "exists(follow_symlinks)": "3.12", "NamedTemporaryFile(delete_on_close)": "3.12", 
    "TemporaryDirectory(delete)": "3.12", "sumprod": "3.12", "binomialvariate": "3.12",
    "TypeAliasType": "3.12", "connect(autocommit)": "3.12", "full_match": "3.13",
    "process_cpu_count": "3.13", "PythonFinalizationError": "3.13", "add_argument(deprecated)": "3.13",
    "add_parser(deprecated)": "3.13", "from_uri": "3.13", "read_text(newline)": "3.13",
}
# Names a module gained, common enough elsewhere to need the module: `from typing import override`.
NEWER_IN = {("typing", "override"): "3.12", ("typing", "ReadOnly"): "3.13", ("typing", "TypeIs"): "3.13",
            ("copy", "replace"): "3.13", ("warnings", "deprecated"): "3.13"}


def fstrings(text: str) -> list[tuple[int, str]]:
    """f-strings only 3.12 reads: one that reuses its own quote, or holds a backslash or a comment, inside braces.
    Python 3.11 refuses to parse them itself; 3.12 and later mark an f-string's parts as tokens."""
    if not hasattr(tokenize, "FSTRING_START"):
        return []
    found, opened = [], []
    for t in tokenize.generate_tokens(io.StringIO(text).readline):
        if opened and t.type in (tokenize.STRING, tokenize.FSTRING_START):
            quote = t.string.lstrip("rRbBuUfFtT")[0]
            if any(len(q) == 1 and q == quote or len(q) == 3 and t.string.lstrip("rRbBuUfFtT").startswith(q) for q in opened):
                found.append((t.start[0], "3.12: an f-string that reuses its own quote"))
            elif "\\" in t.string and t.type == tokenize.STRING:
                found.append((t.start[0], "3.12: a backslash inside an f-string's braces"))
        if opened and t.type == tokenize.COMMENT:
            found.append((t.start[0], "3.12: a comment inside an f-string's braces"))
        if t.type == tokenize.FSTRING_START:
            opened.append(t.string.lstrip("rRfFtT"))
        elif t.type == tokenize.FSTRING_END:
            opened.pop()
    return found


def newer(text: str) -> list[tuple[int, str]]:
    """(line, what) of each use in a script's text of something that arrived after Python 3.11.0."""
    try:
        tree = ast.parse(text, feature_version=(3, 11))
    except SyntaxError as e:
        return [(e.lineno or 0, f"syntax: {e.msg}")]
    found = fstrings(text)
    for n in ast.walk(tree):
        names = []
        if isinstance(n, ast.Call):
            f = n.func.attr if isinstance(n.func, ast.Attribute) else getattr(n.func, "id", "")
            names = [f"{f}({k.arg})" for k in n.keywords]
        elif isinstance(n, ast.Attribute):
            names = [n.attr]
            module = getattr(n.value, "id", "")
            if (module, n.attr) in NEWER_IN:
                found.append((n.lineno, f"{NEWER_IN[module, n.attr]}: {module}.{n.attr}"))
        elif isinstance(n, ast.ImportFrom):
            names = [x.name for x in n.names]
            found += [(n.lineno, f"{NEWER_IN[n.module, x]}: {n.module}.{x}") for x in names if (n.module, x) in NEWER_IN]
        found += [(n.lineno, f"{NEWER[x]}: {x}") for x in names if x in NEWER]
    lines = text.splitlines()
    return sorted((at, what) for at, what in found if SAFE not in lines[at - 1])


class EveryScriptRunsOnPython311(unittest.TestCase):
    def test_no_script_uses_what_arrived_after_3_11_0(self):
        files = [p for p in sorted(SKILLS.rglob("*.py")) if "node_modules" not in p.parts]
        self.assertGreater(len(files), 100)
        bad = [f"{p.relative_to(SKILLS)}:{at}: {what}" for p in files for at, what in newer(p.read_text(encoding="utf-8"))]
        self.assertEqual(bad, [], "these need a newer Python than 3.11.0, which a machine that runs a loop may have")

    def test_it_finds_an_argument_a_name_and_syntax(self):
        self.assertEqual(newer("t.extractall(d, filter='data')"), [(1, "3.11.4: extractall(filter)")])
        self.assertEqual(newer("t.extractall(d, filter='data')  # newer-python: guarded"), [])
        self.assertEqual(newer("import itertools\nitertools.batched(x, 2)"), [(2, "3.12: batched")])
        self.assertEqual(newer("from typing import override"), [(1, "3.12: typing.override")])
        self.assertEqual(newer("copy.copy(x)\ntext.replace('a', 'b')\nextract(d)"), [])
        for text in ("type A = int", "def f[T](x: T): ...", "f'{x['a']}'", "f'{\"\\n\".join(x)}'"):
            self.assertEqual(len(newer(text)), 1, text)
        self.assertEqual(newer("f'{x[\"a\"]}' + f'''{x['a']}'''"), [])


if __name__ == "__main__":
    unittest.main()
