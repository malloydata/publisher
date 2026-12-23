"""The text of a Malloy package cut into its sources, and the sources one question needs. Stdlib only.

Two readers pay for model text by the character: the coverage check and the answer judge. Both show a model
what one question needs, so both ask here: each `source:` or `query:` of the package is a piece, `choose`
takes the named ones with what they are built on or join, and `render` writes them back as files. A line
scanner, not a parser: a file it cannot cut is one piece, so text is never lost."""
from __future__ import annotations

import dataclasses
import re
from typing import Iterable

DECLARES = re.compile(r"^(?:source|query)\s*:")
# Top-level text that belongs to the file and not to one source: shown whenever any piece of the file is.
FILE_TEXT = re.compile(r"^(?:##|(?:given|import|export|run|type)\b)")
LEAD = re.compile(r"^\s*(?:#(?!#)|//|--|$)")                       # an annotation, comment or blank line before one
NAME_IS = re.compile(r"^\s*(?:(?:source|query)\s*:\s*)?(?:`([^`]+)`|(\w+))\s+is\b")
NOT_CODE = re.compile(r"'(?:[^'\\\n]|\\.)*'|//[^\n]*|--[^\n]*|^\s*#[^\n]*", re.M)
USES = (re.compile(r"\bis\s+\(*\s*`?(\w+)"), re.compile(r"\bjoin_\w+\s*:\s*`?(\w+)"),
        re.compile(r"^\s*`?(\w+)`?\s+(?:on|with)\b", re.M))
COMPOSED = re.compile(r"\bcompose\s*\(([^)]*)\)")


@dataclasses.dataclass(frozen=True)
class Piece:
    file: str
    names: tuple[str, ...]      # what it declares; () for text that belongs to the file
    text: str
    uses: frozenset[str]        # names in its code that may be other sources


def _piece(file: str, lines: list[str]) -> Piece:
    text = "\n".join(lines)
    code = NOT_CODE.sub(" ", text)
    names, depth = [], 0
    for line in code.splitlines():
        # `source: a is ... b is ...` declares both, so every `x is` outside braces names one.
        m = NAME_IS.match(line) if depth == 0 else None
        if m:
            names.append(m.group(1) or m.group(2))
        depth += line.count("{") - line.count("}")
    uses = {n for rx in USES for n in rx.findall(code)}
    uses |= {n for inside in COMPOSED.findall(code) for n in re.findall(r"\w+", inside)}
    declares = any(DECLARES.match(line) for line in lines)
    return Piece(file, tuple(names) if declares else (), text, frozenset(uses - set(names)) if declares else frozenset())


def pieces(files: dict[str, str]) -> list[Piece]:
    """Every piece of the package, in file order. Their texts hold every line of every file."""
    out = []
    for path in sorted(files):
        block: list[str] = []
        lead: list[str] = []
        for line in files[path].splitlines():
            if DECLARES.match(line) or FILE_TEXT.match(line):
                if block:
                    out.append(_piece(path, block))
                block, lead = [*lead, line], []
            elif LEAD.match(line):
                lead.append(line)
            else:
                block += [*lead, line]
                lead = []
        if block or lead:
            out.append(_piece(path, block + lead))
    return out


def declared(found: list[Piece]) -> set[str]:
    return {n for p in found for n in p.names}


def named_in(found: list[Piece], text: str) -> list[str]:
    """The declared names a text mentions as a whole word, the first mentioned first."""
    at = {n: m.start() for n in declared(found)
          if (m := re.search(rf"(?<!\w){re.escape(n)}(?!\w)", text, re.I))}
    return sorted(at, key=lambda n: (at[n], n))


def declaring(found: list[Piece], names: Iterable[str]) -> list[Piece]:
    """Every piece that declares one of `names`, in the order of the names."""
    return [p for n in dict.fromkeys(names) for p in found if n in p.names]


def dropped(found: list[Piece], names: Iterable[str], shown: Iterable[Piece]) -> list[str]:
    """What `shown` leaves out of the sources called `names`: each name, with its file when two files declare it."""
    ids = {id(p) for p in shown}
    names = set(names)
    out = [(n, p.file) for p in found for n in p.names if n in names and id(p) not in ids]
    return sorted({n if len(declaring(found, [n])) == 1 else f"{n} ({f})" for n, f in out})


def choose(found: list[Piece], wanted: Iterable[str], cap: int) -> list[Piece]:
    """The pieces declaring `wanted`, then those they join or are built on, nearest first, while they fit in
    `cap` characters. The first is taken whatever its size. Two files can declare one name, and nothing here
    says which is meant, so every piece of the name is wanted; `render` heads each with its file."""
    queue = declaring(found, wanted)
    shown: list[Piece] = []
    size, seen = 0, set()
    while queue:
        p = queue.pop(0)
        if id(p) in seen:
            continue
        seen.add(id(p))
        if shown and size + len(p.text) > cap:
            continue
        shown.append(p)
        size += len(p.text)
        queue += declaring(found, sorted(p.uses))
    return shown


def split(found: list[Piece], cap: int) -> list[list[Piece]]:
    """The pieces in groups of at most `cap` characters, in order. A piece longer than that is a group."""
    groups: list[list[Piece]] = []
    size = 0
    for p in found:
        if not groups or size + len(p.text) > cap:
            groups.append([])
            size = 0
        groups[-1].append(p)
        size += len(p.text)
    return groups


def render(found: list[Piece], shown: Iterable[Piece]) -> str:
    """`shown` as text, by file, each file with its own text (imports, givens) first."""
    ids = {id(p) for p in shown}
    files = list(dict.fromkeys(p.file for p in found if id(p) in ids))
    return "\n\n".join(
        f"-- {f}\n" + "\n".join(p.text for p in found if p.file == f and (id(p) in ids or not p.names)) for f in files)
