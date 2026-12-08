#!/usr/bin/env python3
"""Check whether an agent read an answer key. Stdlib only.

  python3 key_audit.py --set evals/<set> --mark ka-<hex> [--mark ...]
                       [--transcript <file or dir> ...]
                       [--since 2026-12-06T10:00:00Z] [--until ...] [--json]

The blind rule (`../workflows/concepts.md`) is an instruction to the agent
that runs and improves the loop (the conductor). This is how a run finds out
whether it was followed. It reads the conductor's own transcript: Claude
Code writes every tool call's input, every tool result, and every message an
agent received to `<config>/projects/<cwd>/<session>.jsonl`. A sub-agent's
are in a file of its own, `<session>/subagents/agent-<id>.jsonl`, and a long
tool result is saved under `<session>/tool-results/`, named in the
transcript that received it.

**Whose transcript.** The conductor is often a sub-agent, so the session's
own file is its caller's, which may have read keys legitimately (it wrote
the set). And the repair agent reads keys by design. So the audit reads only
the transcripts of the agent that ran `R begin`: each `R begin` prints a
mark (`ka-<hex>`), and the conductor's transcript is the file where a harness
command of its own got that mark back. `--mark` names the marks; the files
searched are `--transcript`'s, else this Claude Code session's main file and
its sub-agents. With no file holding the newest mark, it says it could not
audit and exits 3: it never audits another agent's transcript instead.
Without `--mark` it audits every `--transcript` given, whole.

What the conductor received from a sub-agent it started (the repair
agent's reply included) is in the conductor's own transcript, so the
content check covers it. A sub-agent's own tool calls are not audited.

Two checks:

- **inputs**: a tool call that names a place a key lives: the set's
  `cases.jsonl` (this set's only: another set's is not this run's key; a
  relative path is read against the call's working directory), `gold/`, `truth/`, `as-received/`, `new_cases.jsonl`,
  `judge-regressions.jsonl`, a run's `artifacts/` or `events.jsonl`, the
  stored `golden` table, or the `answer_text` and `judge_reason` columns.
  A harness command (`R`, the `scripts/R` wrapper, `record.py`, `eval.py`) is not counted: it reads
  keys by design and prints only statuses.
- **content**: distinctive text of a key (its query, verify query, rubric,
  agreement note and string values) in anything the agent received: tool
  results, messages from people or other agents, sub-agents' results. Key
  text that is also in the target model's .malloy files, as they are when
  the audit runs, is left out: a key's query often copies a model line,
  and the conductor reads the model to edit it. The model is the set's
  eval.toml [model] repo, or `--model`.

Both are strong hits. A key's numbers are reported as weak hits only: a
correct query result holds the same number. The report never prints a key's
content: it names the question, the file, the line and the tool call.

What it cannot catch: a script that reads a key and prints only something
derived from it; a key that is only numbers; text an agent was told to
paraphrase. A hosted transcript is mirrored only up to 50 MiB, so run this
on the machine the agent ran on.

Exit 0 when there is no strong hit, 3 when there is one or when it could not
find the conductor's transcript, 2 on bad input.
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import pathlib
import re
import secrets
import sys
from typing import Any, Iterable, Iterator

# config.py (eval.toml) lives with eval-answer's scripts.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))

WINDOW = 48       # characters in one piece of a fingerprint
MIN_TEXT = 30     # shorter text is too common to prove anything
MAX_PIECES = 8

# Places a key lives. Matched against a tool call's input.
KEY_PLACES = [
    (re.compile(r"(?:^|[/\s'\"`])new_cases\.jsonl\b"), "new_cases.jsonl"),
    (re.compile(r"judge-regressions\.jsonl\b"), "judge-regressions.jsonl"),
    (re.compile(r"(?:^|[/\s'\"`])(?:gold|truth|as-received)/"), "a set's gold/, truth/ or as-received/ folder"),
    (re.compile(r"\btruth\.malloy\b"), "truth.malloy"),
    (re.compile(r"(?:^|[/\s'\"`])artifacts/"), "a run's artifacts/ folder"),
    (re.compile(r"(?:^|[/\s'\"`])events\.jsonl\b"), "a run's events.jsonl"),
    (re.compile(r"\bopt[._]golden\b|\bopt_golden__"), "the stored golden table"),
    (re.compile(r"\bopt[._]answer\b|\bopt_answer__|(?:^|/)rows/(?:answer|golden)/"), "the stored answer or golden rows"),
    (re.compile(r"\b(?:answer_text|judge_reason)\b"), "the answer text or judge reason columns"),
    (re.compile(r"\b(?:goldens|key_history)\s*(?:->|\bis\b)"), "the history package's goldens source"),
    (re.compile(r"--show-values\b"), "--show-values"),
]
# A harness command reads keys by design and prints only statuses. `scripts/R`
# is the wrapper that runs record.py, called by its path.
HARNESS = re.compile(r"(?:^|[;&|(]\s*|\s)(?:R|EVAL)\s+[a-z]|\bscripts/R\s+[a-z]|record\.py|eval\.py|run_baseline\.py|"
                     r"verify_goldens\.py|derive_keys\.py|import_cases\.py|pull_set\.py|key_audit\.py")
# Other tools that read something: an MCP query, read or search.
READS = re.compile(r"^NotebookRead$|^mcp__.*(?:query|read|get|fetch|search|context|list)", re.I)
TS = re.compile(r'"timestamp"\s*:\s*"([^"]+)"')
# A path to a file named cases.jsonl, as a tool call's input spells it.
CASES_PATH = re.compile(r"""(?:^|(?<=[\s'"`=:]))([^\s'"`=;|&<>()]*cases\.jsonl)\b""")


def names_the_set(inp: str, set_cases: tuple[pathlib.Path, ...], cwd: str | None) -> bool:
    """Whether a tool call's input names THIS set's cases.jsonl. A relative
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


def norm(text: str) -> str:
    text = text.replace("\\n", " ").replace("\\t", " ").replace('\\"', '"').replace("\\\\", "\\")
    return re.sub(r"\s+", " ", text).strip().lower()


def strings(v: Any) -> Iterator[str]:
    if isinstance(v, str):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from strings(x)
    elif isinstance(v, list):
        for x in v:
            yield from strings(x)


def numbers(v: Any) -> Iterator[float]:
    if isinstance(v, bool):
        return
    if isinstance(v, (int, float)):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from numbers(x)
    elif isinstance(v, list):
        for x in v:
            yield from numbers(x)


def pieces(text: str, public: str = "") -> list[str]:
    """Up to MAX_PIECES windows of `text`. A window that is also in `public`
    (the target model's own text, normalized) is left out: the conductor
    reads the model to edit it, so seeing that text proves nothing."""
    t = norm(text)
    if len(t) < MIN_TEXT:
        return []
    ws = [t] if len(t) <= WINDOW else [t[i:i + WINDOW] for i in range(0, len(t) - WINDOW + 1, WINDOW)]
    return [w for w in ws if w not in public][:MAX_PIECES]


def number_forms(n: float) -> set[str]:
    if isinstance(n, float) and not n.is_integer():
        s = f"{n:g}"
        return {s} if len(s.replace(".", "").replace("-", "").lstrip("0")) >= 3 else set()
    n = int(n)
    if abs(n) < 100:
        return set()
    return {str(n), f"{n:,}"}


def model_dirs(set_dir: pathlib.Path) -> list[pathlib.Path]:
    """The target package's folder: the set's eval.toml [model] repo. None
    when the set names none."""
    try:
        import config
        repo = config.load(set_dir).get("model", "repo")
    except Exception:  # noqa: BLE001 -- no readable eval.toml: no model to read
        return []
    return [pathlib.Path(repo)] if repo and pathlib.Path(repo).is_dir() else []


def model_text(dirs: Iterable[pathlib.Path]) -> str:
    """The .malloy files of the target package as they are now, normalized
    and joined, for `fingerprints` to leave out."""
    import config
    out = []
    for d in dirs:
        for f in ([d] if d.is_file() else config.malloy_files(d)):
            try:
                out.append(norm(f.read_text(errors="replace")))
            except OSError:
                continue
    return "\n".join(out)


def fingerprints(set_dir: pathlib.Path, public: str = "") -> dict[str, dict]:
    """qid -> {pieces: [(field, piece)], numbers: {form}}. Key text that is
    also in `public` (the target model's text) is not part of it."""
    out: dict[str, dict] = {}
    path = set_dir / "cases.jsonl"
    if not path.is_file():
        raise FileNotFoundError(f"{path} is missing")
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        c = json.loads(line)
        g = c.get("golden") or {}
        if not isinstance(g, dict) or not c.get("id", c.get("qid")):
            continue
        qid = c.get("id") or c.get("qid")
        texts: list[tuple[str, str]] = []
        ver = g.get("verification") or {}
        for field, val in (("query", g.get("canonicalQuery")), ("verify query", ver.get("verifyQuery") or g.get("verifyQuery")),
                           ("rubric", g.get("rubric")), ("agreement note", g.get("agreementNote") or ver.get("note"))):
            if isinstance(val, str):
                texts.append((field, val))
        for s in strings(g.get("value")):
            texts.append(("value", s))
        ps = [(f, p) for f, t in texts for p in pieces(t, public)]
        nums = {s for n in numbers(g.get("value")) for s in number_forms(n)}
        if ps or nums:
            out[qid] = {"pieces": ps, "numbers": nums}
    return out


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


def new_mark() -> str:
    """A mark `R begin` prints, so the audit can tell the conductor's transcript."""
    return "ka-" + secrets.token_hex(6)


def result_text(block: dict) -> str:
    return " ".join(strings(block.get("content")))


def marks_received(f: pathlib.Path, marks: Iterable[str]) -> set[str]:
    """The marks this transcript got back from a harness command it ran
    itself: a tool result whose call, in the same file, is a shell command
    running `R` or record.py. A sub-agent's reply that quotes a mark comes
    back to its caller as an Agent tool result, which is not a shell command,
    so it does not make the caller the conductor."""
    marks = set(marks)
    shell: set[str] = set()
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
                    if isinstance(cmd, str) and HARNESS.search(cmd):
                        shell.add(str(b.get("id")))
                continue
            msg = e.get("message") or {}
            c = msg.get("content") if isinstance(msg, dict) else None
            for b in c if isinstance(c, list) else []:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    found = set(MARK.findall(result_text(b))) & marks
                    if found:
                        got.setdefault(str(b.get("tool_use_id")), set()).update(found)
    return set().union(*(m for k, m in got.items() if k in shell)) if got else set()


class NotFound(Exception):
    """The conductor's transcript is not among the files searched."""


def conductor_files(files: list[pathlib.Path], marks: list[str]) -> list[pathlib.Path]:
    """The files to audit: every transcript that got one of `marks` back from
    its own harness command, and the saved tool results they name. `marks`
    is oldest first; the newest must be found, since it was printed to the
    agent conducting now. Raises NotFound otherwise."""
    if not marks:
        raise NotFound("this run has no mark: run R begin (or R begin --resume <W>) in the conducting agent")
    got = {f: marks_received(f, marks) for f in files
           if f.suffix == ".jsonl" and "tool-results" not in f.parts}
    own = [f for f, m in got.items() if m]
    if not any(marks[-1] in m for m in got.values()):
        raise NotFound(f"no transcript among the {len([f for f in files if f.suffix == '.jsonl'])} searched "
                       f"holds {marks[-1]} in the output of an R command it ran, so the conductor's own "
                       f"transcript is not known")
    saved = [f for f in files if "tool-results" in f.parts]
    named: list[pathlib.Path] = []
    if saved:
        text = "\n".join(f.read_text(errors="replace") for f in own)
        named = [f for f in saved if f"tool-results/{f.name}" in text]  # as Claude Code's pointer spells it
    return own + named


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
    if "tool-results" in f.parts:
        return "conductor (a saved tool result)"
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


def audit(set_dir: pathlib.Path, files: list[pathlib.Path], since=None, until=None,
          marks: list[str] | None = None, scoped: bool = False,
          model: list[pathlib.Path] | None = None) -> list[dict]:
    """With `marks`, audit only the conductor's files among `files`
    (`conductor_files`; raises NotFound); with `scoped`, `files` are already
    those; otherwise every file. `model` is the target package's folders or
    files; by default the set's eval.toml [model] repo."""
    fps = fingerprints(set_dir, model_text(model_dirs(set_dir) if model is None else model))
    conductor = None
    if marks is not None:
        files = conductor_files(files, marks)
    if marks is not None or scoped:
        conductor = {f for f in files if "tool-results" not in f.parts}
    given = (set_dir / "cases.jsonl").absolute()
    set_cases = (given, given.resolve())
    hits: list[dict] = []
    for f in files:
        whole_file = f.suffix != ".jsonl"
        if whole_file:
            mt = datetime.datetime.fromtimestamp(f.stat().st_mtime, datetime.timezone.utc)
            if (since and mt < since) or (until and mt > until):
                continue
            lines: Iterable[str] = [f.read_text(errors="replace")]
        else:
            lines = f.open(errors="replace")
        for n, line in enumerate(lines, 1):
            if not whole_file:
                m = TS.search(line[:4000]) or TS.search(line)
                t = parse_time(m[1]) if m else None
                if t and ((since and t < since) or (until and t > until)):
                    continue
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(e, dict):
                    continue
                if e.get("type") == "assistant":
                    for b in tool_uses(e):
                        inp = what_it_reads(b)
                        cmd = (b.get("input") or {}).get("command") if isinstance(b.get("input"), dict) else None
                        harness = bool(cmd and HARNESS.search(cmd)) and "--show-values" not in cmd
                        named = [w for rx, w in KEY_PLACES if rx.search(inp)]
                        if names_the_set(inp, set_cases, e.get("cwd")):
                            named.append("the set's cases.jsonl")
                        if named and not harness:
                            hits.append({"strength": "strong", "check": "inputs", "qid": None,
                                         "what": sorted(set(named)), "agent": agent_of(f, conductor), "file": str(f),
                                         "line": n, "tool": b.get("name"), "tool_use_id": b.get("id")})
                    continue
                text = norm(" ".join(strings(e)))
            else:
                text = norm(line)
            if not text:
                continue
            for qid, fp in fps.items():
                fields = sorted({fld for fld, p in fp["pieces"] if p in text})
                if fields:
                    hits.append({"strength": "strong", "check": "content", "qid": qid, "what": fields,
                                 "agent": agent_of(f, conductor), "file": str(f), "line": n, "tool": None,
                                 "tool_use_id": None})
                    continue
                if fp["numbers"] and any(re.search(rf"(?<![\d.,]){re.escape(s)}(?![\d]|,\d)", text) for s in fp["numbers"]):
                    hits.append({"strength": "weak", "check": "content", "qid": qid, "what": ["a number of the key"],
                                 "agent": agent_of(f, conductor), "file": str(f), "line": n, "tool": None,
                                 "tool_use_id": None})
        if not whole_file:
            lines.close()  # type: ignore[union-attr]
    return hits


def summary(hits: list[dict]) -> str:
    strong = [h for h in hits if h["strength"] == "strong"]
    weak = [h for h in hits if h["strength"] == "weak"]
    out = [f"key audit: {len(strong)} strong, {len(weak)} weak"]
    for h in strong[:20]:
        where = f"{pathlib.Path(h['file']).name}:{h['line']}"
        call = f" {h['tool']} {h['tool_use_id']}" if h["tool"] else ""
        q = f" {h['qid']}:" if h["qid"] else ""
        out.append(f"  strong {h['check']}{q} {', '.join(h['what'])} ({h['agent']}, {where}{call})")
    if len(strong) > 20:
        out.append(f"  ... {len(strong) - 20} more strong")
    if weak:
        qids = sorted({h["qid"] for h in weak})
        out.append(f"  weak: a key's number appeared in what the agent received, for {', '.join(qids[:10])}"
                   f"{' ...' if len(qids) > 10 else ''}. A correct query result can hold the same number.")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", dest="set_dir", type=pathlib.Path, required=True)
    ap.add_argument("--transcript", action="append", default=[],
                    help="a transcript file or folder; default with --mark: this Claude Code session's")
    ap.add_argument("--mark", action="append", default=[],
                    help="a mark R begin printed, oldest first: audit only the transcript that got it")
    ap.add_argument("--model", action="append", type=pathlib.Path, default=None,
                    help="the target package's folder; default: the set's eval.toml [model] repo")
    ap.add_argument("--since", default=None)
    ap.add_argument("--until", default=None)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    if not a.transcript and not a.mark:
        print("key audit: say whose transcript: --mark <the mark R begin printed>, or --transcript <file>.",
              file=sys.stderr)
        return 2
    paths = a.transcript or [str(p) for p in [session_transcript()] if p]
    if not paths:
        print("key audit: could not audit: no transcript. Pass --transcript, or run inside Claude Code.",
              file=sys.stderr)
        return 3
    try:
        hits = audit(a.set_dir, transcript_files(paths), parse_time(a.since), parse_time(a.until),
                     a.mark or None, model=a.model)
    except NotFound as exc:
        print(f"key audit: could not audit: {exc}", file=sys.stderr)
        return 3
    except (OSError, ValueError) as exc:
        print(f"key audit: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(hits, indent=1) if a.json else summary(hits))
    return 3 if any(h["strength"] == "strong" for h in hits) else 0


if __name__ == "__main__":
    sys.exit(main())
