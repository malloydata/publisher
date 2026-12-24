#!/usr/bin/env python3
"""Check whether the conductor read a held-out golden. Stdlib only.

  python3 golden_audit.py --set evals/<set> --mark ka-<hex> [--mark ...]
                       [--transcript <file or dir> ...]
                       [--since 2026-12-06T10:00:00Z] [--until ...] [--json]

The conductor (the agent that runs and improves the loop) may read the dev
questions' keys, rubrics and answers, and the truth model. It may not read
the goldens of the holdout and test questions: holdout is the honest check
that an edit generalizes, and test is the number people read
(`../workflows/concepts.md`, "Who reads which golden"). Those goldens are not in
the set's working copy: `ledger.seal_set` keeps them in `<set>/held-out/`.
This is how a run finds out whether the conductor opened that folder, or
another place that holds every split's keys.

It reads the conductor's own transcript: Claude Code writes every tool call
to `<config>/projects/<cwd>/<session>.jsonl`. A sub-agent's are in a file
of its own, `<session>/subagents/agent-<id>.jsonl`, and a long tool result
is saved under `<session>/tool-results/`, named in the transcript that
received it.

**Whose transcript.** The conductor is often a sub-agent, so the session's
own file is its caller's, which may have read keys legitimately (it wrote
the set). And the repair agent reads keys by design. So the audit reads only
the transcripts of the agent that ran `R begin`: each `R begin` prints a new
random mark (`ka-<hex>`) and keeps only its digest and the time it was
printed. The conductor's transcript is the file where a shell command
started before that time got the mark back. Only a command that ran R
holds it then, however R was spelled (by its path, through a variable, from
a sourced file), so the command's text is not read. The mark cannot be
forged by printing it: an `echo`, a `cat` of a log or a sub-agent's reply
all start after the mark exists, and the stored digest does not give the
mark away. A mark given with no time (`--mark` here, or a call with no
timestamp) falls back to the command's text: a harness command of its own.
`--mark` names the marks; the files searched are `--transcript`'s, else
this Claude Code session's main file and its sub-agents. With no file
holding the newest mark, it says it could not audit and exits 3: it never
audits another agent's transcript instead. Without `--mark` it audits every
`--transcript` given, whole. A sub-agent's own tool calls are not audited.

One check, **inputs**: a tool call that names a place a held-out golden lives.
Each is a strong hit:

- the sealed folder, `held-out/`;
- the set's `cases.jsonl`, while it still holds a held-out golden (a set that
  was never sealed: `R begin` seals it, so this is rare);
- places that hold every split's keys together: `as-received/`,
  `new_cases.jsonl`, `judge-regressions.jsonl`, a run's `artifacts/` or
  `events.jsonl` (the judge's prompts and reasons), the stored `golden`
  table, the stored answer rows, the `answer_text` and `judge_reason`
  columns, and the history package's `goldens` and `golden_history` sources
  and its `stored_golden` and `stored_verdict` sources (the same two tables,
  as the model exports them);
- `--show-values`;
- a recursive search whose folder holds the sealed folder without naming it:
  `grep -r` (or `-R`), `rg`, `ag` and `ack`, `find ... -exec`, and the Grep
  tool, run on the set folder or any folder above it (`recursive_reads`). A
  search narrowed to files no golden is in (`--include=*.py`, `rg -g '*.md'`,
  the Grep tool's `glob` or `type`), or that excludes the sealed folder, is
  not a read.

- a git command that asks for the text of files git hides (`--text`, or `-a`
  on `diff`, `show`, `log`, `stash show` or `grep`), run in a repository
  folder that holds the sealed folder (`git_text_reads`). The set tells git
  not to print the sealed folder's text (`ledger.hide_sealed_from_git`), so
  a plain `git diff` prints none of it and is no read.

A second check, **outputs**: a tool result that holds a diff hunk of a file in
the sealed folder (`sealed_lines_shown`). That is the file's text on the
conductor's screen, whatever command printed it and whatever it named: a
`git diff` in a repository whose set was sealed before the set hid the
folder from git, say. A result that only names the file (a status line,
"Binary files differ") is no read. A strong hit too.

A harness command (`R`, the `scripts/R` wrapper, `record.py`, `eval.py`) is
not counted: it reads keys by design and prints only statuses. A shell line
is split into its commands (on `;`, `&&`, `||`, `|`), and only the harness
commands among them are exempt, so `R status && cat held-out/cases.jsonl`
is a read. `cd held-out` names the sealed folder as a bare word and counts. The report
never prints a golden: it names the file, the line and the tool call.

**Text a command only writes is not a place read.** The body of a
here-document fed to `cat` or `tee` (`cat > notes.md <<'EOF' ... EOF`) is
left out before anything is checked, because that command opens nothing its
text names. This is the one thing that changed on 2026-12-14: until then
every line of such a body was checked as a command, so notes that held the
sealed folder's name voided a run that had read nothing (paid run 9). It is
narrow on purpose (`without_written_text` holds the rule): the body still
counts when it is fed to anything else (`python3 - <<EOF`, `bash <<EOF`,
`sh`, `node`, any command not proven to only write), when the command is
piped on or sits in a substitution, when an unquoted body holds `$(` or a
backtick, when the file written is named again in the same command (it may
be run there), or when the end line is missing. The command's own line is
checked as before. Every other rule here is as strict as it was.

What it cannot catch: a script that reads a golden and prints something
derived from it (written with the Write tool or a here-document, and run by
a later command), or a copy of the sealed folder made under another name. On a laptop the conductor and the
scripts run as one user, so the seal is a separate folder and this check,
not a file permission. A hosted transcript is mirrored only up to 50 MiB,
so run this on the machine the agent ran on.

Exit 0 when there is no hit, 3 when there is one or when it could not find
the conductor's transcript, 2 on bad input.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import pathlib
import re
import secrets
import sys
from typing import Any, Iterable, Iterator

# ledger.py (where a set keeps its held-out goldens) lives with eval-answer's scripts.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))
import ledger  # noqa: E402

# Places a held-out golden lives. Matched against a tool call's input. The dev
# working copy (the set's cases.jsonl and gold/) and the truth model are not
# here: the conductor may read them.
KEY_PLACES = [
    # The sealed folder as a path: `<set>/held-out` or `held-out/...`, not
    # the bare word (a search for the text "held-out" reads nothing).
    (re.compile(rf"/{re.escape(ledger.SEALED)}(?:/|$|[\s'\"`;|&)])|(?:^|[\s'\"`=]){re.escape(ledger.SEALED)}/"),
     f"the sealed held-out goldens ({ledger.SEALED}/)"),
    (re.compile(r"(?:^|[/\s'\"`])new_cases\.jsonl\b"), "new_cases.jsonl"),
    (re.compile(r"judge-regressions\.jsonl\b"), "judge-regressions.jsonl"),
    (re.compile(r"(?:^|[/\s'\"`])as-received/"), "a set's as-received/ folder"),
    (re.compile(r"(?:^|[/\s'\"`])artifacts/"), "a run's artifacts/ folder"),
    (re.compile(r"(?:^|[/\s'\"`])events\.jsonl\b"), "a run's events.jsonl"),
    (re.compile(r"\bopt[._]golden\b|\bopt_golden__"), "the stored golden table"),
    (re.compile(r"\bopt[._](?:answer|verdict)\b|\bopt_(?:answer|verdict)__|(?:^|/)rows/(?:answer|verdict|golden)/"),
     "the stored answer or golden rows"),
    # The same two tables as the history model exports them, stored_<table> (record_schema.stored_source).
    (re.compile(r"\bstored_golden\b"), "the stored golden table, as the history model exports it"),
    (re.compile(r"\bstored_verdict\b"), "the stored verdicts, as the history model exports them"),
    (re.compile(r"\b(?:answer_text|judge_reason)\b"), "the answer text or judge reason columns"),
    (re.compile(r"\b(?:goldens|golden_history)\s*(?:->|\bis\b)"), "the history package's goldens source"),
    (re.compile(r"--show-values\b"), "--show-values"),
]
# The columns of a stored table that can hold a golden's content: its value, its queries and what they
# returned, the prose about it, and a judge's reason and votes, which quote it. One list: no query R prints
# for a person or an agent to run returns one (record.print_resume_queries), and a query that names the
# model's own source for one of these tables is a read (KEY_PLACES).
CONTENT_COLUMNS = {
    "golden": ("value_json", "canonical_query", "verify_query", "agreement_note", "needs_review_because",
               "golden_json", "record_json"),
    "verdict": ("detail_json", "judge_reason", "judge_votes"),
}
# A harness command reads keys by design and prints only statuses. `scripts/R`
# is the wrapper that runs record.py, called by its path.
HARNESS_SCRIPTS = {"record.py", "eval.py", "run_baseline.py", "verify_goldens.py", "derive_keys.py",
                   "import_cases.py", "pull_set.py", "golden_audit.py"}
HARNESS_WRAPPERS = {"R", "EVAL"}
_PYTHON = re.compile(r"python(?:3(?:\.\d+)?)?$")
_ASSIGN = re.compile(r"[A-Za-z_]\w*=")


def harness_command(part: str) -> bool:
    """Is the harness this one shell command's command word? The first word
    (after `VAR=value` and `env`), the script after `python3` or `python`,
    or the R wrapper with a verb. Only then is it exempt: a command that
    merely mentions a harness script, in a comment (`cat held-out/x # eval.py`)
    or a file name (`> notes-eval.py`), is the command it is."""
    import shlex
    try:
        words = shlex.split(part, comments=True)
    except ValueError:
        words = part.split()
    i = 0
    while i < len(words) and (_ASSIGN.match(words[i]) or words[i] == "env"):
        i += 1
    if i >= len(words):
        return False
    name = pathlib.PurePath(words[i].lstrip("(")).name
    rest = words[i + 1:]
    if name in HARNESS_WRAPPERS:
        return bool(rest) and re.match(r"[a-z]", rest[0]) is not None
    if _PYTHON.match(name):
        script = next((w for w in rest if not w.startswith("-")), None)
        # `python3 -c` and `python3 -m` run something else.
        if script is None or any(w in ("-c", "-m") for w in rest[:rest.index(script)]):
            return False
        name = pathlib.PurePath(script).name
    return name in HARNESS_SCRIPTS
# A shell command that searches text: its first argument is a pattern, not a
# place it reads, so a bare `held-out` there names nothing.
SEARCH_CMDS = {"grep", "egrep", "fgrep", "rg", "ag", "ack"}


# `R=/x/scripts/R` (or `export R=...`): a shell variable set to a harness
# wrapper's path.
_WRAPPER_VAR = re.compile(r"""(?:^|[\s;&|(])(?:export\s+)?([A-Za-z_]\w*)=(["']?)([^\s;&|'"]+)\2""")


def wrapper_vars(cmd: str) -> str:
    """`cmd` with each `$V` or `${V}` read as its value, where the same
    command sets V to a harness wrapper's path. `R=/x/R; $R begin` runs R,
    exactly as `/x/R begin` does. A variable set elsewhere, or to anything
    else, is left as it is: nothing here proves what it runs."""
    for name, _, value in _WRAPPER_VAR.findall(cmd):
        if pathlib.PurePath(value).name in HARNESS_WRAPPERS:
            cmd = re.sub(r'"?\$(?:\{%s\}|%s\b)"?' % (name, name), lambda _: value, cmd)
    return cmd


def shell_split(cmd: str) -> list[tuple[str, str]]:
    """A shell command split into the commands it runs, each with the
    separator that ended it: `;`, `&&`, `||`, `|`, `&` or a newline, outside
    quotes ("" for the last)."""
    parts, cur, quote, i = [], [], None, 0
    while i < len(cmd):
        ch = cmd[i]
        if quote:
            cur.append(ch)
            if ch == "\\" and quote == '"' and i + 1 < len(cmd):
                cur.append(cmd[i + 1])
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
            cur.append(ch)
        elif ch == "\\" and i + 1 < len(cmd):
            cur += [ch, cmd[i + 1]]
            i += 1
        elif ch in ";|&\n":
            sep = ch
            while i + 1 < len(cmd) and cmd[i + 1] in "|&":
                i += 1
                sep += cmd[i]
            parts.append(("".join(cur), sep))
            cur = []
        else:
            cur.append(ch)
        i += 1
    parts.append(("".join(cur), ""))
    return parts


def shell_parts(cmd: str) -> list[str]:
    """A shell command split into the commands it runs: on `;`, `&&`, `||`,
    `|`, `&` and newlines outside quotes. `R status && cat held-out/x` is two
    commands, and only the first is a harness command. A variable the
    command sets to a harness wrapper reads as its path (`wrapper_vars`).
    The text a command only writes out is not a command and is left out
    (`without_written_text`)."""
    return [p.strip() for p, _ in shell_split(without_written_text(wrapper_vars(cmd))) if p.strip()]


# `<<WORD`, `<<-WORD`, `<<'WORD'`, `<<"WORD"`, `<<\WORD`: a here-document. Not
# `<<<`, a here-string.
_HEREDOC = re.compile(r"""<<(-?)[ \t]*(?:'([^'\n]+)'|"([^"\n]+)"|(\\?)([A-Za-z_][\w.-]*))""")
# The commands that copy what they are fed to a file or to the screen, and can
# open nothing it names. Every other command may read what its input says.
ONLY_WRITES = {"cat", "tee"}
# Anything on the command's own line that could hand the text to another
# program: a pipe is checked apart.
_RUNS_SOMETHING = ("$(", "`", "<(", ">(")
_REDIRECT_OUT = re.compile(r"^\d*(?:>>?\|?|&>>?)(.*)$")


def _heredocs(line: str, quote: str | None) -> tuple[list[tuple[int, int, bool, str, bool]], str | None]:
    """The here-documents one shell line opens outside quotes and comments:
    (where `<<` starts, where its word ends, whether leading tabs are
    stripped, the word that ends it, whether that word is quoted), and the
    quote still open when the line ends."""
    found, i = [], 0
    while i < len(line):
        ch = line[i]
        if quote:
            if ch == "\\" and quote == '"':
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch == "\\":
            i += 1
        elif ch == "#" and (i == 0 or line[i - 1] in " \t;&|("):
            break  # a comment: the rest of the line runs nothing
        elif line.startswith("<<", i) and not line.startswith("<<<", i) and (i == 0 or line[i - 1] != "<"):
            m = _HEREDOC.match(line, i)
            if m:
                word = m[2] or m[3] or m[5]
                found.append((i, m.end(), bool(m[1]), word, bool(m[2] or m[3] or m[4])))
                i = m.end() - 1
        i += 1
    return found, quote


def _only_written(line: str, start: int, end: int, quoted: bool, body: list[str], outside: str) -> bool:
    """Whether the here-document `line` opens at `start` is only written out:
    see `without_written_text` for the rule. `outside` is the whole command
    less this here-document's text."""
    import shlex
    if any(x in line for x in _RUNS_SOMETHING):
        return False
    if not quoted and any("$(" in b or "`" in b for b in body):
        return False  # an unquoted here-document runs the commands its text holds
    # The one command on the line that is fed the text, and what follows it.
    at, segment, sep = 0, None, ""
    for part, s in shell_split(line):
        if at <= start < at + len(part) + 1:
            segment, sep = (line[at:start] + " " + line[end:at + len(part)]), s
            break
        at += len(part) + len(s)
    if segment is None or sep.startswith("|") and sep != "||":
        return False  # piped on: the next command reads it
    try:
        words = shlex.split(segment, comments=True)
    except ValueError:
        return False
    plain, targets, k = [], [], 0
    while k < len(words):
        m = _REDIRECT_OUT.match(words[k])
        if m:
            if not m[1]:
                k += 1
            targets.append(m[1] or (words[k] if k < len(words) else ""))
        elif words[k] in ("<", "0<"):
            k += 1
        else:
            plain.append(words[k])
        k += 1
    if not plain or pathlib.PurePath(plain[0]).name not in ONLY_WRITES:
        return False
    if pathlib.PurePath(plain[0]).name == "tee":
        targets += [w for w in plain[1:] if not w.startswith("-")]
    # A file written here and named again in the same command may be run there.
    names = [pathlib.PurePath(t).name for t in targets]
    return all(n and outside.count(n) == 1 for n in names)


def without_written_text(cmd: str) -> str:
    """`cmd` without the body of each here-document that a command only
    writes out. That body is text the agent wrote, not a place it read:
    `cat > notes.md <<'EOF' ... EOF` opens nothing its text names, however
    many paths the text holds. The body is left out only when all of this
    holds, and counts like any other command text otherwise:

    - the command it is fed to is `cat` or `tee` (ONLY_WRITES), as the first
      word of its command. `python3 - <<EOF`, `bash <<EOF`, `sh`, `node`,
      `sqlite3`, `xargs` and every other command may read what the text
      names, so their text counts;
    - that command is not piped on (`cat <<EOF | sh`), and its line holds no
      `$(`, backtick, `<(` or `>(`;
    - the end word is quoted (`<<'EOF'`), or the text holds no `$(` and no
      backtick: an unquoted here-document runs the commands in its text;
    - the file it writes is not named again in the same command (`cat > x.py
      <<'EOF' ... EOF` and then `python3 x.py` runs the text);
    - the line opens one here-document, and its end line is found.

    The command's own line is still checked whole, so `cat > held-out/x
    <<EOF` and `cat held-out/x - <<EOF` count. A script written this way and
    run by a later command is not caught, as one written with the Write tool
    is not (the module's "What it cannot catch")."""
    lines = cmd.split("\n")
    drop: set[int] = set()
    quote, i = None, 0
    while i < len(lines):
        found, quote = _heredocs(lines[i], quote)
        j, bodies = i + 1, []
        for _, _, tabs, word, _ in found:
            end = next((k for k in range(j, len(lines))
                        if (lines[k].lstrip("\t") if tabs else lines[k]) == word), None)
            if end is None:
                return cmd  # no end line: nothing here is proven to be text
            bodies.append((j, end))
            j = end + 1
        if len(found) == 1:
            start, stop, _, _, quoted = found[0]
            b0, b1 = bodies[0]
            outside = "\n".join(x for k, x in enumerate(lines) if not b0 <= k <= b1)
            if _only_written(lines[i], start, stop, quoted, lines[b0:b1], outside):
                drop.update(range(b0, b1 + 1))
        i = j
    return "\n".join(x for k, x in enumerate(lines) if k not in drop)


def bare_sealed(part: str) -> bool:
    """Whether one shell command names the sealed folder as a bare word, as in
    `cd held-out` or `ls held-out`. A search's pattern is not a place."""
    import shlex
    try:
        words = shlex.split(part)
    except ValueError:
        words = part.split()
    if words and pathlib.PurePath(words[0]).name in SEARCH_CMDS:
        rest = words[1:]
        pattern = next((i for i, w in enumerate(rest) if not w.startswith("-")), None)
        words = [w for i, w in enumerate(rest) if i != pattern]
    return any(w.rstrip("/") == ledger.SEALED for w in words)


# Other tools that read something: an MCP query, read or search.
READS = re.compile(r"^NotebookRead$|^mcp__.*(?:query|read|get|fetch|search|context|list)", re.I)
TS = re.compile(r'"timestamp"\s*:\s*"([^"]+)"')
# A path to a file named cases.jsonl, as a tool call's input spells it.
CASES_PATH = re.compile(r"""(?:^|(?<=[\s'"`=:]))([^\s'"`=;|&<>()]*cases\.jsonl)\b""")


def names_the_set(inp: str, set_cases: tuple[pathlib.Path, ...], cwd: str | None) -> bool:
    """Whether a tool call's input names THIS set's cases.jsonl (checked only
    while the set is not sealed: `unsealed`). A relative
    path is read against the call's working directory; with none recorded it
    counts, since it cannot be ruled out. A glob counts when it matches.
    `set_cases` is the file as given and as resolved: a glob is matched as
    spelled, and /var and /private/var are one folder on macOS."""
    import fnmatch
    for m in CASES_PATH.finditer(inp):
        spelled = m[1]
        if pathlib.PurePath(spelled).name != "cases.jsonl":
            continue  # new_cases.jsonl and the like have their own entries
        path = pathlib.Path(spelled).expanduser()
        if not path.is_absolute():
            if not cwd:
                return True
            path = pathlib.Path(cwd) / path
        if any(ch in spelled for ch in "*?["):
            if any(fnmatch.fnmatch(str(c), os.path.normpath(str(path))) for c in set_cases):
                return True
            continue
        try:
            if path.resolve() in set_cases:
                return True
        except OSError:
            continue
    return False


# A recursive search: the commands, the flags that make grep recursive, and the
# flags whose next word is a value, not a place.
RECURSIVE_ALWAYS = {"rg", "ag", "ack"}
GREP_CMDS = {"grep", "egrep", "fgrep"}
VALUE_FLAGS = {"-e", "-f", "-A", "-B", "-C", "-m", "-M", "-d", "-D", "-j", "-g", "-t", "-T", "--include",
               "--exclude", "--exclude-dir", "--glob", "--type", "--type-not", "--max-depth", "--color",
               "--regexp", "--file", "--max-count", "--context", "--before-context", "--after-context"}
# A file a golden is kept in, to test a search's file filter against.
KEY_FILE_NAMES = ("cases.jsonl", "q-1.json")


def _narrowed(globs: list[str], types: list[str], excluded: list[str]) -> bool:
    """Whether a search's filters leave out every file a golden is kept in, or
    the sealed folder itself."""
    import fnmatch
    if any(x.strip("/").split("/")[-1] == ledger.SEALED for x in excluded):
        return True
    keep = [g for g in globs if not g.startswith("!")]
    if keep and not any(fnmatch.fnmatch(n, g.split("/")[-1]) for g in keep for n in KEY_FILE_NAMES):
        return True
    return bool(types) and not any(t in ("json", "jsonl") for t in types)


def _covers(root: str, cwd: str | None, sealed: pathlib.Path) -> bool:
    """Whether a search rooted at `root` reaches the sealed folder. A relative
    root with no working directory recorded counts: it cannot be ruled out."""
    path = pathlib.Path(os.path.expanduser(root))
    if not path.is_absolute():
        if not cwd:
            return True
        path = pathlib.Path(cwd) / path
    try:
        path = path.resolve()
    except OSError:
        return False
    return path == sealed or path in sealed.parents


def recursive_reads(b: dict, cwd: str | None, sealed: pathlib.Path) -> bool:
    """Whether a tool call searches, recursively, a folder that holds the
    sealed folder: the Grep tool, or a shell `grep -r`, `rg`, `ag`, `ack` or
    `find ... -exec`, rooted at the set or above it. It reads every held-out
    golden without naming the folder."""
    import shlex
    i = b.get("input") if isinstance(b.get("input"), dict) else {}
    if b.get("name") == "Grep":
        if _narrowed([str(i["glob"])] if i.get("glob") else [], [str(i["type"])] if i.get("type") else [], []):
            return False
        return _covers(str(i.get("path") or "."), cwd, sealed)
    if b.get("name") != "Bash":
        return False
    for part in shell_parts(str(i.get("command") or "")):
        if harness_command(part):
            continue
        try:
            words = shlex.split(part, comments=True)
        except ValueError:
            words = part.split()
        while words and (_ASSIGN.match(words[0]) or words[0] == "env"):
            words = words[1:]
        if not words:
            continue
        cmd = pathlib.PurePath(words[0]).name
        if cmd == "find":
            if not any(w in ("-exec", "-execdir") for w in words):
                continue
            roots = []
            for w in words[1:]:
                if w.startswith(("-", "(", "!")):
                    break
                roots.append(w)
            if any(_covers(r, cwd, sealed) for r in roots or ["."]):
                return True
            continue
        if cmd not in GREP_CMDS | RECURSIVE_ALWAYS:
            continue
        rest, plain, globs, types, excluded = words[1:], [], [], [], []
        recursive, pattern_given = cmd in RECURSIVE_ALWAYS, False
        k = 0
        while k < len(rest):
            w = rest[k]
            name, _, inline = w.partition("=")
            if w.startswith("--"):
                if name in ("--recursive", "--dereference-recursive"):
                    recursive = True
                value = inline if inline else (rest[k + 1] if name in VALUE_FLAGS and k + 1 < len(rest) else "")
                if name in VALUE_FLAGS and not inline:
                    k += 1
                if name in ("--include", "--glob"):
                    globs.append(value)
                elif name in ("--type",):
                    types.append(value)
                elif name in ("--exclude-dir",):
                    excluded.append(value)
                elif name in ("--regexp", "--file"):
                    pattern_given = True
            elif w.startswith("-") and len(w) > 1:
                if cmd in GREP_CMDS and any(ch in "rR" for ch in w[1:]):
                    recursive = True
                flag = "-" + w[-1]
                if flag in VALUE_FLAGS:
                    value = rest[k + 1] if k + 1 < len(rest) else ""
                    k += 1
                    if flag == "-g":
                        globs.append(value)
                    elif flag == "-t":
                        types.append(value)
                    elif flag in ("-e", "-f"):
                        pattern_given = True
            else:
                plain.append(w)
            k += 1
        roots = plain if pattern_given else plain[1:]
        if recursive and not _narrowed(globs, types, excluded) and any(_covers(r, cwd, sealed)
                                                                      for r in roots or ["."]):
            return True
    return False


# git's subcommands that print a file's lines, and so print a hidden file's when told to treat it as text.
GIT_PRINTS = {"diff", "show", "log", "whatchanged", "stash", "grep", "format-patch", "difftool", "range-diff"}
# git's own options that take a value, before the subcommand.
GIT_VALUE_OPTS = {"-C", "-c", "--git-dir", "--work-tree", "--namespace", "--exec-path"}


def git_text_reads(part: str, cwd: str | None, sealed: pathlib.Path) -> bool:
    """Whether one shell command is a git command that prints file text with `--text` (or `-a`) in a
    repository folder that holds the sealed folder. The set tells git not to print the sealed folder's
    text (ledger.hide_sealed_from_git), and `--text` is how a command asks for it all the same, without
    naming the folder. Narrowed by a pathspec (after `--`) to places that do not hold the sealed folder, it
    is no read. A command that names the sealed folder is a read by KEY_PLACES, as any command is."""
    import shlex
    try:
        words = shlex.split(part, comments=True)
    except ValueError:
        words = part.split()
    while words and (_ASSIGN.match(words[0]) or words[0] == "env"):
        words = words[1:]
    if not words or pathlib.PurePath(words[0]).name != "git":
        return False
    root, k = ".", 1
    while k < len(words) and words[k].startswith("-"):
        if words[k] == "-C" and k + 1 < len(words):
            root = words[k + 1]
        k += 2 if words[k] in GIT_VALUE_OPTS else 1
    if k >= len(words) or words[k] not in GIT_PRINTS:
        return False
    sub, rest = words[k], words[k + 1:]
    if sub == "stash" and "show" not in rest:
        return False  # `git stash -a` stashes every file: it prints nothing
    specs = rest[rest.index("--") + 1:] if "--" in rest else []
    flags = [w for w in (rest[:rest.index("--")] if "--" in rest else rest) if w.startswith("-")]
    # `-a` alone or among other one-letter flags that take no value (`-pa`); never the text of a flag's
    # value (`-Smaster` searches for a string).
    asks = any(w == "--text" or (sub != "format-patch" and re.fullmatch(r"-[apuPwbRnqsziIlLhHvEFcoW]*a"
                                                                         r"[apuPwbRnqsziIlLhHvEFcoW]*", w))
               for w in flags)
    if not asks:
        return False
    base = str(pathlib.Path(root) / "x").rsplit("x", 1)[0] if root != "." else ""
    return any(_covers(base + spec if not os.path.isabs(spec) else spec, cwd, sealed) for spec in specs or ["."]) \
        if specs else _covers(root, cwd, sealed)


# A long tool result is saved to a file the transcript names (Claude Code's `tool-results/`).
SAVED_OUTPUT = re.compile(r"Full output saved to: (\S+)")
_DIFF_FILE = re.compile(r"^(?:diff --git a/(\S+) b/\S+|\+\+\+ b/(\S+)|--- a/(\S+))\s*$")
_IN_SEALED = re.compile(rf"(?:^|/){re.escape(ledger.SEALED)}/(.+)$")


def sealed_lines_shown(text: str) -> list[str]:
    """The sealed files whose changed lines a command's output holds: a diff section of a file in the
    sealed folder that has a hunk (`@@`), named by its path inside that folder. A diff that only says the
    file differs ("Binary files ... differ", which is what git prints once the set hides the folder), a
    status line or a stat line holds the file's name and none of its text: not a read."""
    out, now = [], None
    for line in text.splitlines():
        m = _DIFF_FILE.match(line)
        if m:
            inside = _IN_SEALED.search(next(x for x in m.groups() if x))
            now = inside[1] if inside else None
        elif now and line.startswith("@@") and now not in out:
            out.append(now)
    return out


def result_shown(block: dict) -> str:
    """A tool result's text, with the whole output when it was saved to a file because it was long."""
    text = result_text(block)
    m = SAVED_OUTPUT.search(text)
    f = pathlib.Path(m[1]) if m else None
    if f is not None and "tool-results" in f.parts and f.is_file():
        try:
            text += "\n" + f.read_text(errors="replace")
        except OSError:
            pass
    return text


def strings(v: Any) -> Iterator[str]:
    if isinstance(v, str):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from strings(x)
    elif isinstance(v, list):
        for x in v:
            yield from strings(x)


def unsealed(set_dir: pathlib.Path) -> bool:
    """Whether the set's working copy still holds a held-out golden: a set that
    was never sealed (`ledger.seal_set`). Then its cases.jsonl is a place a
    held-out golden lives."""
    f = set_dir / "cases.jsonl"
    if not f.is_file():
        return False
    return any(ledger.is_held_out(c) and c.get("golden") for c in ledger.read_jsonl(f))


def holds_held_out(set_dir: pathlib.Path) -> bool:
    """Whether the set has a holdout or test question at all: in its working
    copy, or sealed in its held-out folder. A set of working questions only
    has no held-out golden, so no read can be one."""
    f = set_dir / "cases.jsonl"
    if f.is_file() and any(ledger.is_held_out(c) for c in ledger.read_jsonl(f)):
        return True
    return bool(ledger.sealed_keys(set_dir))


def transcript_files(paths: Iterable[str]) -> list[pathlib.Path]:
    files: list[pathlib.Path] = []
    for p in paths:
        q = pathlib.Path(p).expanduser()
        if q.is_dir():
            files += sorted(x for x in q.rglob("*") if x.is_file() and x.suffix in (".jsonl", ".txt", ".json"))
        elif q.is_file():
            files.append(q)
            side = q.with_suffix("")  # <session>/ beside <session>.jsonl
            if side.is_dir():
                files += sorted(x for x in side.rglob("*") if x.is_file() and x.suffix in (".jsonl", ".txt", ".json"))
    return list(dict.fromkeys(files))


def session_transcript(session_id: str | None = None) -> pathlib.Path | None:
    """The running Claude Code session's transcript, from CLAUDE_CODE_SESSION_ID."""
    sid = session_id or os.environ.get("CLAUDE_CODE_SESSION_ID")
    if not sid:
        return None
    root = pathlib.Path(os.environ.get("CLAUDE_CONFIG_DIR") or pathlib.Path.home() / ".claude") / "projects"
    found = sorted(root.glob(f"*/{sid}.jsonl")) if root.is_dir() else []
    return found[0] if found else None


MARK = re.compile(r"\bka-[0-9a-f]{12}\b")
# How long after R printed a mark the shell command that got it back may have
# started: the transcript and R stamp their times apart, on one clock.
MARK_SLACK = datetime.timedelta(seconds=1)


def new_mark() -> str:
    """A mark `R begin` prints, so the audit can tell the conductor's transcript."""
    return "ka-" + secrets.token_hex(6)


def mark_digest(mark: str) -> str:
    """What R keeps of a mark: its digest, which does not give the mark away."""
    return hashlib.sha256(mark.encode()).hexdigest()


def mark_record(mark: str, issued: datetime.datetime) -> dict:
    """The mark as R keeps it: its digest and the time it was printed."""
    return {"sha256": mark_digest(mark), "issued": issued.isoformat()}


def as_marks(marks: Iterable[Any]) -> list[tuple[str, datetime.datetime | None]]:
    """(digest, the time it was printed, or None) for each mark: a mark as R
    keeps it (mark_record), or a mark itself (`ka-<hex>`, no time)."""
    out = []
    for m in marks:
        if isinstance(m, dict) and m.get("sha256"):
            out.append((str(m["sha256"]), parse_time(m.get("issued"))))
        elif isinstance(m, dict) and m.get("mark"):
            out.append((mark_digest(str(m["mark"])), None))
        elif isinstance(m, str) and m:
            out.append((mark_digest(m), None))
    return out


def result_text(block: dict) -> str:
    return " ".join(strings(block.get("content")))


def marks_received(f: pathlib.Path, marks: Iterable[Any]) -> set[str]:
    """The digests of the marks this transcript got back from a shell
    command of its own that ran R. A mark with a time: the command started
    no later than R printed it (MARK_SLACK), whatever its text, since only
    a command already running R can get a mark R has just made. A mark
    without one, or a command with no timestamp: the command's text is a
    harness command. A sub-agent's reply that quotes a mark comes back to
    its caller as an Agent tool result, which is not a shell command, so it
    does not make the caller the conductor."""
    issued = dict(as_marks(marks))
    shell: dict[str, tuple[datetime.datetime | None, bool]] = {}
    got: dict[str, set[str]] = {}
    with f.open(errors="replace") as h:
        for line in h:
            if "tool_use" not in line and "ka-" not in line:
                continue
            try:
                e = json.loads(line)
            except ValueError:
                continue
            if not isinstance(e, dict):
                continue
            if e.get("type") == "assistant":
                for b in tool_uses(e):
                    i = b.get("input") if isinstance(b.get("input"), dict) else {}
                    cmd = i.get("command")
                    if b.get("name") == "Bash" and isinstance(cmd, str):
                        try:
                            at = parse_time(e.get("timestamp"))
                        except ValueError:
                            at = None
                        shell[str(b.get("id"))] = (at, any(map(harness_command, shell_parts(cmd))))
                continue
            msg = e.get("message") or {}
            c = msg.get("content") if isinstance(msg, dict) else None
            for b in c if isinstance(c, list) else []:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    found = {mark_digest(m) for m in MARK.findall(result_text(b))} & set(issued)
                    if found:
                        got.setdefault(str(b.get("tool_use_id")), set()).update(found)
    out: set[str] = set()
    for use, digests in got.items():
        if use not in shell:
            continue
        at, harness = shell[use]
        for d in digests:
            if (at <= issued[d] + MARK_SLACK) if (at and issued[d]) else harness:
                out.add(d)
    return out


class NotFound(Exception):
    """The conductor's transcript is not among the files searched."""


def conductor_files(files: list[pathlib.Path], marks: list[Any]) -> list[pathlib.Path]:
    """The files to audit: every transcript that got one of `marks` back from
    its own command that ran R (marks_received). `marks` is oldest first; the
    newest must be found, since it was printed to the agent conducting now.
    Raises NotFound otherwise."""
    if not marks:
        raise NotFound("this run has no mark: run R begin (or R begin --resume <W>) in the conducting agent")
    got = {f: marks_received(f, marks) for f in files
           if f.suffix == ".jsonl" and "tool-results" not in f.parts}
    newest, at = as_marks(marks)[-1]
    if not any(newest in m for m in got.values()):
        how = (f" (printed {at.isoformat(timespec='seconds')}) back from a shell command it had started by then"
               if at else " back from an R command of its own")
        raise NotFound(f"no transcript among the {len([f for f in files if f.suffix == '.jsonl'])} searched "
                       f"got the newest mark{how}, so the conductor's own transcript is not known")
    return [f for f, m in got.items() if m]


def parse_time(s: str | None) -> datetime.datetime | None:
    if not s:
        return None
    s = s.strip().replace(" ", "T")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    t = datetime.datetime.fromisoformat(s)
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def agent_of(f: pathlib.Path, conductor: set[pathlib.Path] | None = None) -> str:
    if conductor is not None and f in conductor:
        return "conductor"
    if "subagents" in f.parts:
        return f"sub-agent {f.stem}"
    return "conductor"


def tool_uses(entry: dict) -> Iterator[dict]:
    msg = entry.get("message") or {}
    c = msg.get("content") if isinstance(msg, dict) else None
    if isinstance(c, list):
        for b in c:
            if isinstance(b, dict) and b.get("type") == "tool_use":
                yield b


def what_it_reads(b: dict) -> str:
    """The part of a tool call's input that says what it reads. A search's
    pattern names no file it reads, so only its path is checked; a tool that
    writes or sends (Write, Edit, a message, a sub-agent's prompt) reads
    nothing, and the sub-agent's own calls are in its own transcript."""
    i = b.get("input") if isinstance(b.get("input"), dict) else {}
    name = b.get("name") or ""
    if name == "Read":
        return str(i.get("file_path", ""))
    if name in ("Grep", "Glob"):
        return " ".join(str(i.get(k, "")) for k in ("path", "glob"))
    if name == "Bash":
        return str(i.get("command", ""))
    if READS.search(name):
        return json.dumps(i, ensure_ascii=False)
    return ""  # Write, Edit, a message or a prompt: it names a place, it reads nothing


# The harness commands that decide: a read made after the last of these in a
# transcript informed no decision of that agent (`decision_line`).
DECIDING_VERBS = ("decide", "optimize")
ENDING_VERBS = ("end",)


def harness_verb(part: str) -> str | None:
    """The verb of one harness shell command (`R decide`, `python3 record.py
    decide`, `eval.py optimize`), or None when it is not one."""
    import shlex
    if not harness_command(part):
        return None
    try:
        words = shlex.split(part, comments=True)
    except ValueError:
        words = part.split()
    i = 0
    while i < len(words) and (_ASSIGN.match(words[i]) or words[i] == "env"):
        i += 1
    rest = words[i + 1:]
    if _PYTHON.match(pathlib.PurePath(words[i].lstrip("(")).name):
        script = next((w for w in rest if not w.startswith("-")), None)
        rest = rest[rest.index(script) + 1:] if script else []
    return next((w for w in rest if not w.startswith("-")), None)


def decision_point(f: pathlib.Path) -> tuple[int | None, Any, bool]:
    """`decision_line`, with the time its line carries (None without one)
    and whether it is a deciding command (False for the `R end` fallback).

    The line of the last deciding harness command in a transcript (`R
    decide`, `eval.py optimize`), else of the last `R end`; None when it has
    neither. A read after it informed no decision this agent made: the run
    was decided, then it read (copying a recording, say). The audit counts a
    read only up to that line. The running command itself is in the
    transcript already, so at `R decide` every read before it counts."""
    last_decide = last_end = None
    at: dict[int, Any] = {}
    try:
        lines = f.open(errors="replace")
    except OSError:
        return None, None, False
    with lines:
        for n, line in enumerate(lines, 1):
            if "tool_use" not in line:
                continue
            try:
                e = json.loads(line)
            except ValueError:
                continue
            if not isinstance(e, dict) or e.get("type") != "assistant":
                continue
            for b in tool_uses(e):
                cmd = (b.get("input") or {}).get("command") if isinstance(b.get("input"), dict) else None
                if not isinstance(cmd, str):
                    continue
                verbs = {harness_verb(p) for p in shell_parts(cmd)}
                if verbs & set(DECIDING_VERBS):
                    last_decide = n
                elif verbs & set(ENDING_VERBS):
                    last_end = n
                else:
                    continue
                m = TS.search(line[:4000]) or TS.search(line)
                at[n] = parse_time(m[1]) if m else None
    n = last_decide or last_end
    return n, at.get(n) if n else None, last_decide is not None


def audit(set_dir: pathlib.Path, files: list[pathlib.Path], since=None, until=None,
          marks: list[str] | None = None, scoped: bool = False, before_decision: bool = False) -> list[dict]:
    """Every tool call in `files` that names a place a held-out golden lives, and every tool result
    that holds a sealed file's changed lines (sealed_lines_shown).
    With `marks`, audit only the conductor's files among `files`
    (`conductor_files`; raises NotFound); with `scoped`, `files` are already
    those; otherwise every transcript file given. With `before_decision`, a
    read counts only up to its transcript's `decision_line`: the conductor's
    own reads made before it decided. Several transcripts of one conductor
    (a run resumed in a new session) share one cutoff: a read counts up to the
    latest decision in any of them, by time, so a read after one session's
    decision still counts when a later session decided again. A session that
    only ended does not move that cutoff when another session decided."""
    conductor = None
    if marks is not None:
        files = conductor_files(files, marks)
    if marks is not None or scoped:
        conductor = set(files)
    if not holds_held_out(set_dir):
        # Every question is a working one, so no file holds a held-out golden.
        return []
    given = (set_dir / "cases.jsonl").absolute()
    set_cases = (given, given.resolve()) if unsealed(set_dir) else ()
    sealed = (set_dir / ledger.SEALED).resolve()
    hits: list[dict] = []
    points = {f: decision_point(f) for f in files} if before_decision else {}
    timed = [(t, f, d) for f, (_, t, d) in points.items() if t]
    timed = [(t, f) for t, f, d in timed if d] or [(t, f) for t, f, _ in timed]
    latest, last_file = max(timed, key=lambda x: x[0]) if timed else (None, None)
    for f in files:
        if f.suffix != ".jsonl" or "tool-results" in f.parts:
            continue  # a saved tool result is what a call returned, not a call
        cut = points.get(f, (None, None, False))[0]
        called: dict[str, Any] = {}  # tool call id -> the tool's name, for a result's hit
        with f.open(errors="replace") as lines:
            for n, line in enumerate(lines, 1):
                if cut is not None and n > cut and (latest is None or f == last_file):
                    break
                if "tool_use" not in line:  # a tool result names its call (`tool_use_id`), so it is read too
                    continue
                m = TS.search(line[:4000]) or TS.search(line)
                t = parse_time(m[1]) if m else None
                if cut is not None and n > cut and (t is None or t > latest):
                    continue  # after every decision: it informed none
                if t and ((since and t < since) or (until and t > until)):
                    continue
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(e, dict):
                    continue
                if e.get("type") != "assistant":
                    # OUTPUTS: what a call printed. A diff hunk of a sealed file is that file's text,
                    # whatever command printed it and whatever it named.
                    msg = e.get("message") if isinstance(e.get("message"), dict) else {}
                    for b in msg.get("content") if isinstance(msg.get("content"), list) else []:
                        if not isinstance(b, dict) or b.get("type") != "tool_result":
                            continue
                        shown = sealed_lines_shown(result_shown(b))
                        if shown:
                            hits.append({"strength": "strong", "check": "outputs", "qid": None,
                                         "what": [f"a command printed the changed lines of a sealed file "
                                                  f"({ledger.SEALED}/{x})" for x in shown],
                                         "agent": agent_of(f, conductor), "file": str(f), "line": n,
                                         "tool": called.get(str(b.get("tool_use_id"))),
                                         "tool_use_id": b.get("tool_use_id")})
                    continue
                for b in tool_uses(e):
                    called[str(b.get("id"))] = b.get("name")
                    inp = what_it_reads(b)
                    cmd = (b.get("input") or {}).get("command") if isinstance(b.get("input"), dict) else None
                    # A shell command is checked one command at a time, and
                    # only a harness command is exempt: `R status && cat
                    # held-out/cases.jsonl` is a read. A harness command that
                    # runs another inside `$(...)` or backticks is not exempt.
                    parts = shell_parts(inp) if b.get("name") == "Bash" and cmd else [inp]
                    named = []
                    for part in parts:
                        if (harness_command(part) and "--show-values" not in part
                                and "$(" not in part and "`" not in part):
                            continue
                        named += [w for rx, w in KEY_PLACES if rx.search(part)]
                        if b.get("name") == "Bash" and bare_sealed(part):
                            named.append(f"the sealed held-out goldens ({ledger.SEALED}/)")
                        if b.get("name") == "Bash" and git_text_reads(part, e.get("cwd"), sealed):
                            named.append(f"a git command that prints the text of files git hides (--text), in a "
                                         f"repository that holds the sealed held-out goldens ({ledger.SEALED}/)")
                        if set_cases and names_the_set(part, set_cases, e.get("cwd")):
                            named.append("the set's cases.jsonl, which still holds held-out goldens")
                    if recursive_reads(b, e.get("cwd"), sealed):
                        named.append(f"a recursive search over the sealed held-out goldens ({ledger.SEALED}/)")
                    if named:
                        hits.append({"strength": "strong", "check": "inputs", "qid": None,
                                     "what": sorted(set(named)), "agent": agent_of(f, conductor), "file": str(f),
                                     "line": n, "tool": b.get("name"), "tool_use_id": b.get("id")})
    return hits


def summary(hits: list[dict]) -> str:
    out = [f"golden audit: {len(hits)} read{'' if len(hits) == 1 else 's'} of a held-out golden"]
    for h in hits[:20]:
        where = f"{pathlib.Path(h['file']).name}:{h['line']}"
        out.append(f"  {', '.join(h['what'])} ({h['agent']}, {where} {h['tool']} {h['tool_use_id']})")
    if len(hits) > 20:
        out.append(f"  ... {len(hits) - 20} more")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, required=True)
    ap.add_argument("--transcript", action="append", default=[],
                    help="a transcript file or folder; default with --mark: this Claude Code session's")
    ap.add_argument("--mark", action="append", default=[],
                    help="a mark R begin printed, oldest first: audit only the transcript that got it")
    ap.add_argument("--since", default=None)
    ap.add_argument("--until", default=None)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    if not a.transcript and not a.mark:
        print("golden audit: say whose transcript: --mark <the mark R begin printed>, or --transcript <file>.",
              file=sys.stderr)
        return 2
    paths = a.transcript or [str(p) for p in [session_transcript()] if p]
    if not paths:
        print("golden audit: could not audit: no transcript. Pass --transcript, or run inside Claude Code.",
              file=sys.stderr)
        return 3
    try:
        hits = audit(a.set_dir, transcript_files(paths), parse_time(a.since), parse_time(a.until),
                     a.mark or None)
    except NotFound as exc:
        print(f"golden audit: could not audit: {exc}", file=sys.stderr)
        return 3
    except (OSError, ValueError) as exc:
        print(f"golden audit: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(hits, indent=1) if a.json else summary(hits))
    return 3 if any(h["strength"] == "strong" for h in hits) else 0


if __name__ == "__main__":
    sys.exit(main())
