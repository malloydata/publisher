#!/usr/bin/env python3
"""Read pages of the history app as text, with no browser of your own. Stdlib only; it runs node.

  python3 read_pages.py --app "<the app's address>" --page run/<workflow run id> [--page candidate/<id>] [--out <folder>]
  python3 read_pages.py --app "<the app's address>" --all [--out <folder>]

The app draws its pages in the browser from queries, so fetching its address
returns no words. This command opens each page in a headless browser, waits
until the app's own check says the page is drawn, opens every folded section
and prints the page's text. `--out` keeps one text file a page instead.

`--app` is the app's address as a workflow's reply gives it
(`.../index.html?target=<target>`). `--page` is a page by its name in the
address after `#/`: `run/<workflow run id>`, `candidate/<candidate id>`,
`measurement/<run id>`, or a page with no id (`quality`, `quality-search`,
`runs`, `candidates`, `latency`). `--all` reads every page with no id.

A question's page and an answer's are refused. They show a held-out
question's text, its golden and the query of its right answer, and the agent
that runs a loop never opens them (workflows/concepts.md, "Who reads which
golden"). A person reads those in a browser.

It needs node, Playwright (this repository's `node_modules`, or
HISTORY_PLAYWRIGHT) and a headless browser (Playwright's cache, or
HISTORY_BROWSER). The page tests (history_malloy_test.EveryPage) draw their
pages with the same browser script.

Exit codes: 0 every page read; 1 a page did not draw, a part of one failed to load, or one had not
finished loading; 2 refused, or usage.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Callable

sys.dont_write_bytecode = True

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[2]
# The app's own words: its list of pages (DETAIL_PAGES) is read from here, so `--all` cannot drift from it.
WORDS = HERE.parent / "templates" / "history-package" / "public" / "words.js"

# In a list of pages: every page that needs no id.
EVERY_PAGE = "*"
# The pages a reader names with an id. A question's page and an answer's are never read by this command.
ID_PAGES = ("run", "candidate", "measurement")
REFUSED_PAGES = ("question", "answer")
BROWSER_FIX = ("bun install, then `bunx playwright install chromium-headless-shell`, or set HISTORY_PLAYWRIGHT "
               "(the Playwright module) and HISTORY_BROWSER (the browser to run)")

# What the browser runs. argv: the Playwright module, the browser to run ("" for Playwright's own), the
# app's address, the app's words.js, and the pages to read as JSON (EVERY_PAGE stands for every page with
# no id). Each page is read with every folded section opened, once the app's own check has finished (the page
# is drawn) and its words have settled: no query on its way, and the same text three looks running. A part
# drawn from a query of its own comes after the check, and so does the glossary's marking of a term, which
# moves line breaks. It prints {page: {text, errors, queries, ready}} as JSON: `queries` is the text of each
# query the page sent, in the order sent, and `ready` is false for a page still loading when the check gave
# up on it, or one whose words never settled. `errors` holds what kept the page from drawing whole: a script
# error, each part whose query failed (the app draws it as "Could not load" and is ready all the same), and
# what the app's own check found wrong with the page's words. A part the viewer may not see is not an error.
READ_PAGES = r"""
const [playwright, exe, base, words, names] = process.argv.slice(2)
const { chromium } = await import(playwright)
const { DETAIL_PAGES } = await import(words)
const every = ['', 'overview', 'quality', 'quality-search', 'latency', 'runs', 'candidates', 'candidates-quality', 'candidates-latency', 'glossary',
  'life-of-a-question', 'life-of-a-stored-table', ...DETAIL_PAGES.map((d) => d.id)]
const pages = [...new Set(JSON.parse(names).flatMap((n) => (n === '*' ? every : [n])))]
const browser = await chromium.launch(exe ? { executablePath: exe } : {})
const out = {}
async function read(hash) {
  // Reduced motion: the kit then draws a loading block still. Its shimmer, repainted every frame with no GPU, kept a
  // waiting page at more than a whole processor, and four such pages starved the server they were waiting for.
  const page = await browser.newPage({ viewport: { width: 1400, height: 2000 }, reducedMotion: 'reduce' })
  const errors = []
  const queries = []
  page.on('pageerror', (e) => errors.push(`page error: ${e.message}`))
  const isQuery = (r) => r.method() === 'POST' && new URL(r.url()).pathname.endsWith('/query')
  let asking = 0
  page.on('request', (r) => { if (isQuery(r)) { asking += 1; try { queries.push(JSON.parse(r.postData()).query) } catch (e) { queries.push(null) } } })
  for (const over of ['requestfinished', 'requestfailed']) page.on(over, (r) => { if (isQuery(r)) asking -= 1 })
  try {
    await page.goto(`${base}#/${hash}`, { waitUntil: 'load', timeout: 60000 })
    await page.waitForFunction(() => document.body.dataset.check, null, { timeout: 120000 })
    await page.evaluate(() => document.querySelectorAll('details').forEach((d) => { d.open = true }))
    let text = null, same = 0
    for (const until = Date.now() + 30000; same < 3 && Date.now() < until;) {
      await page.waitForTimeout(200)
      const now = asking > 0 ? null : await page.evaluate(() => document.querySelector('#main').innerText)
      same = now !== null && now === text ? same + 1 : 0
      text = now
    }
    text = text ?? await page.evaluate(() => document.querySelector('#main').innerText)
    const failed = await page.evaluate(() => {
      const parts = [...document.querySelectorAll('#main .state--error')].map((e) => `a part did not load: ${e.closest('.block')?.querySelector('.kicker')?.textContent ?? ''} ${e.textContent}`.replace(/\s+/g, ' '))
      // The check's own lines, less the ones said another way: a part that failed (above), a part this viewer may
      // not see (no failure), and a page that had not finished loading (`ready`).
      const said = document.body.dataset.check === 'fail' ? (document.querySelector('pre.self-check')?.textContent ?? '').split('\n').slice(1) : []
      return [...parts, ...said.filter((l) => l && !/” failed: |is not available to this viewer$|did not finish loading/.test(l)).map((l) => `the app’s own check: ${l}`)]
    })
    errors.push(...failed)
    out[hash || '(how it works)'] = { text, errors, queries, ready: same >= 3 && await page.evaluate(() => document.body.dataset.ready === 'true') }
  } catch (e) {
    out[hash || '(how it works)'] = { text: '', errors: [...errors, `not read: ${String(e.message).split('\n')[0]}`], queries, ready: false }
  }
  await page.close()
}
const todo = [...pages]
await Promise.all([0, 1, 2, 3].map(async () => { while (todo.length) await read(todo.shift()) }))
await browser.close()
console.log(JSON.stringify(out))
"""


class Refused(Exception):
    def __init__(self, why: str, fix: str = ""):
        super().__init__(why)
        self.fix = fix


def refusal(page: str) -> str | None:
    """Why this command does not read a page, or None when it does."""
    kind = page.split("/", 1)[0]
    if kind in REFUSED_PAGES:
        return (f"{page}: a {kind}'s page shows a held-out question's text and the query of its right answer, "
                f"and the agent that runs a loop never opens it. Fix: read a run's page or a change's "
                f"(--page run/<id>, --page candidate/<id>); a person reads a {kind}'s page in a browser")
    if "/" in page and kind not in ID_PAGES or not re.fullmatch(r"[A-Za-z0-9_.:|/-]*", page) or ".." in page:
        return (f"Invalid --page {page!r}: expected a page of the app by its name after `#/`. Fix: "
                f"{', '.join(f'{k}/<id>' for k in ID_PAGES)}, or a page with no id such as quality or runs")
    return None


def unnamed(text: str) -> str:
    """A page's text with no held-out question named. The app names one "Held-out question <qid>", for a person;
    the agent that runs a loop reads this text, and sees that there is one and not which."""
    return re.sub(r"(Held-out question) \S+", r"\1", text)


def base_of(app: str) -> str:
    """The app's address with its own check turned on, which is how a reader knows a page is drawn, and
    with no page named."""
    base = app.split("#", 1)[0]
    if "index.html" not in base or "target=" not in base:
        raise Refused(f"Invalid --app {app!r}: expected the history app's address",
                      "pass the address a workflow's reply gives: .../index.html?target=<target>")
    return base if re.search(r"[?&]check=1(&|$)", base) else base + "&check=1"


def find_browser() -> tuple[str, str]:
    """(the Playwright module, the browser to run). HISTORY_PLAYWRIGHT names the module (default: this
    repository's node_modules); HISTORY_BROWSER names the browser, else the newest headless shell in
    Playwright's own cache is run. Raises Refused with what is missing."""
    if not shutil.which("node"):
        raise Refused("no node to drive a browser with", "install Node.js 24 or newer and put it on PATH")
    module = pathlib.Path(os.environ.get("HISTORY_PLAYWRIGHT") or REPO / "node_modules" / "playwright" / "index.mjs")
    if not module.is_file():
        raise Refused(f"Playwright is not at {module}", BROWSER_FIX)
    exe = os.environ.get("HISTORY_BROWSER") or ""
    if not exe:
        homes = [os.environ.get("PLAYWRIGHT_BROWSERS_PATH"), pathlib.Path.home() / "Library/Caches/ms-playwright",
                 pathlib.Path.home() / ".cache/ms-playwright"]
        found = sorted((f for h in homes if h for name in ("chrome-headless-shell", "headless_shell")
                        for f in pathlib.Path(h).glob(f"chromium_headless_shell-*/*/{name}")),
                       key=lambda f: int(re.sub(r"\D", "", f.parent.parent.name) or 0))
        if not found:
            raise Refused("no headless browser in Playwright's cache", BROWSER_FIX)
        exe = str(found[-1])
    return str(module), exe


def draw(module: str, exe: str, base: str, names: list[str], run: Callable[..., Any] = subprocess.run,
         timeout: int = 900) -> dict[str, dict[str, Any]]:
    """Each named page as the browser drew it: {page: {"text", "errors", "queries", "ready"}} (READ_PAGES
    says each). The page with no name is keyed "(how it works)"."""
    with tempfile.TemporaryDirectory() as t:
        js = pathlib.Path(t) / "read_pages.mjs"
        js.write_text(READ_PAGES)
        got = run(["node", str(js), module, exe, base, str(WORDS), json.dumps(list(names))],
                  capture_output=True, text=True, timeout=timeout)
    if got.returncode != 0:
        raise Refused(f"the browser did not run: {(got.stderr or '').strip()[-600:] or 'no error text'}", BROWSER_FIX)
    return json.loads(got.stdout)


def main(argv: list[str] | None = None, draw: Callable[..., dict] = draw,
         find: Callable[[], tuple[str, str]] = find_browser) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--app", required=True, help="the app's address: .../index.html?target=<target>")
    ap.add_argument("--page", action="append", default=[], metavar="PAGE",
                    help="a page by its name after #/: run/<id>, candidate/<id>, measurement/<id>, quality, ...")
    ap.add_argument("--all", action="store_true", help="every page that needs no id")
    ap.add_argument("--out", type=pathlib.Path, help="keep one text file a page in this folder")
    a = ap.parse_args(argv)
    names = ([EVERY_PAGE] if a.all else []) + a.page
    try:
        if not names:
            raise Refused("no page to read", "name a page (--page run/<workflow run id>) or pass --all")
        for page in a.page:
            why = refusal(page)
            if why:
                why, _, fix = why.partition(". Fix: ")
                raise Refused(why, fix)
        base = base_of(a.app)
        module, exe = find()
        pages = draw(module, exe, base, names)
    except Refused as e:
        print(f"Refused: {e}." + (f" Fix: {e.fix}." if e.fix else ""), file=sys.stderr)
        return 2
    failed = 0
    if a.out:
        a.out.mkdir(parents=True, exist_ok=True)
    for name, p in pages.items():
        if p.get("errors"):
            failed += 1
            # With no text nothing was read. With some, the page drew and a part of it failed: its text is
            # still printed, and the reader is told what is wrong with it.
            print(f"{name} did not draw{' whole' if p.get('text') else ''}: {'; '.join(p['errors'])}", file=sys.stderr)
            if not p.get("text"):
                continue
        elif p.get("ready") is False:
            # Its text is printed, and the reader is told it may be short: the page was still loading.
            failed += 1
            print(f"{name} had not finished loading when it was read: a part of it may be missing. Fix: read "
                  f"it again", file=sys.stderr)
        p["text"] = unnamed(p.get("text") or "")
        if a.out:
            f = a.out / (re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_") + ".txt")
            f.write_text(p["text"] + "\n")
            print(f"{name} -> {f}")
        else:
            print(f"==== {name}\n{p['text']}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
